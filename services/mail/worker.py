import logging
import os
import threading
import uuid
from .core import MailError
from .service import deliver

log = logging.getLogger(__name__)
LEASE = 10
HEARTBEAT = 3
MAX_ATTEMPTS = 5
OWNED = "user_id=%s AND id=%s AND status='in_progress' AND locked_by=%s AND lease_until>clock_timestamp()"

class LostLease(Exception):
    pass

class Worker:
    def __init__(self, mail, owner=None):
        self.mail = mail
        self.router = mail.router
        self.owner = owner or f'{os.getenv("MAIL_INSTANCE", "Mail-1")}:{uuid.uuid4()}'

    def claim(self, user, limit=50):
        with self.router.tx(self.router.route(user,True),(user,)) as cur:
            cur.execute('''UPDATE delivery_job SET status='in_progress',locked_by=%s,
                lease_until=clock_timestamp()+interval '10 seconds',attempts=attempts+1
                WHERE user_id=%s AND id IN (SELECT id FROM delivery_job WHERE user_id=%s AND
                ((status='pending' AND next_attempt_at<=clock_timestamp()) OR
                 (status='in_progress' AND lease_until<=clock_timestamp()))
                ORDER BY created_at,id LIMIT %s FOR UPDATE SKIP LOCKED) RETURNING *''',
                (self.owner,user,user,limit))
            return cur.fetchall()

    def heartbeat(self,user,ids):
        if not ids:
            return set()
        with self.router.tx(self.router.route(user,True),(user,)) as cur:
            cur.execute('''UPDATE delivery_job SET lease_until=clock_timestamp()+interval '10 seconds'
                WHERE user_id=%s AND id=ANY(%s) AND status='in_progress' AND locked_by=%s
                  AND lease_until>clock_timestamp() RETURNING id''',(user,list(ids),self.owner))
            return {r['id'] for r in cur.fetchall()}

    def _args(self,job):
        return (job['user_id'],job['id'],self.owner)

    def assert_owned(self,cur,job,lock=False):
        cur.execute('SELECT id FROM delivery_job WHERE '+OWNED+(' FOR UPDATE' if lock else ''),self._args(job))
        if cur.fetchone() is None:
            raise LostLease()

    def finish(self,cur,job):
        cur.execute("UPDATE delivery_job SET status='done',locked_by=NULL,lease_until=NULL,last_error=NULL WHERE "+OWNED,self._args(job))
        if cur.rowcount != 1:
            raise LostLease()

    def failure(self,job,exc):
        user = job['user_id']
        migrating = isinstance(exc,MailError) and exc.code=='MIGRATING'
        with self.router.tx(self.router.route(user,True),(user,)) as cur:
            cur.execute('''UPDATE delivery_job SET
                status=CASE WHEN NOT %s AND attempts>=%s THEN 'failed' ELSE 'pending' END,
                attempts=CASE WHEN %s THEN greatest(attempts-1,0) ELSE attempts END,
                next_attempt_at=clock_timestamp()+%s*interval '1 second',locked_by=NULL,lease_until=NULL,last_error=%s
                WHERE '''+OWNED+ ' RETURNING status',
                (migrating,MAX_ATTEMPTS,migrating,2 if migrating else min(2**job['attempts'],30),
                 getattr(exc,'code',type(exc).__name__),*self._args(job)))
            row=cur.fetchone()
            if row and row['status']=='failed':
                log.error('delivery failed: user=%s job=%s',user,job['id'])

    def process(self,job,still_owned=lambda: True):
        user,recipient=job['user_id'],job['recipient_user_id']
        source=self.router.route(user,True)
        target=self.router.route(recipient,True)
        if not still_owned():
            raise LostLease()
        if source.name==target.name:
            with self.router.tx(source,(user,recipient)) as cur:
                self.assert_owned(cur,job,lock=True)
                deliver(cur,job,user,recipient)
                if not still_owned():
                    raise LostLease()
                self.finish(cur,job)
        else:
            with self.router.tx(source,(user,),write=False) as cur:
                self.assert_owned(cur,job)
            if not still_owned():
                raise LostLease()
            with self.router.tx(target,(recipient,)) as cur:
                deliver(cur,job,user,recipient)
                if not still_owned():
                    raise LostLease()
            if not still_owned():
                raise LostLease()
            with self.router.tx(self.router.route(user,True),(user,)) as cur:
                self.finish(cur,job)

    def batch(self,user,jobs,stop):
        active={j['id'] for j in jobs}; mutex=threading.Lock(); finished=threading.Event()
        def renew():
            while not finished.wait(HEARTBEAT):
                with mutex:
                    ids=set(active)
                if not ids:
                    return
                try:
                    kept=self.heartbeat(user,ids)
                except Exception:
                    log.warning('heartbeat unavailable: %s',user)
                    kept=set()
                with mutex:
                    active.difference_update(ids-kept)
        thread=threading.Thread(target=renew,daemon=True); thread.start()
        try:
            for job in jobs:
                def owned():
                    with mutex:
                        return job['id'] in active and not stop.is_set()
                try:
                    if owned():
                        self.process(job,owned)
                except LostLease:
                    log.info('lost lease: user=%s job=%s',user,job['id'])
                except Exception as exc:
                    if owned():
                        try:
                            self.failure(job,exc)
                        except Exception:
                            log.warning('cannot release job; lease will expire: user=%s job=%s',user,job['id'])
                finally:
                    with mutex:
                        active.discard(job['id'])
        finally:
            finished.set(); thread.join(timeout=5)

    def run(self,stop):
        while not stop.is_set():
            for user in self.mail.users:
                if stop.is_set():
                    break
                try:
                    jobs=self.claim(user)
                    if jobs:
                        self.batch(user,jobs,stop)
                except Exception as exc:
                    log.debug('claim unavailable user=%s: %s',user,exc)
            stop.wait(0.5)
