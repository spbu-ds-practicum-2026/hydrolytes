import json
import os
from pathlib import Path
from psycopg.types.json import Jsonb
from .core import MailError, address, validate_text, inbound_id, new_id, utc, MAX_RAW
from .routing import Router

META = 'id,message_id,sender AS "from",recipient AS "to",subject,is_read,received_at'


def serial(row):
    row = dict(row)
    for key in ('received_at', 'deleted_at'):
        if row.get(key) is not None:
            row[key] = utc(row[key])
    return row


def lock_user(cur, user):
    cur.execute('SELECT pg_advisory_xact_lock(%s)', (user,))


def insert_message(cur, user, folder, msg, read=False):
    lock_user(cur, user)
    cur.execute('''INSERT INTO message(id,user_id,folder,message_id,sender,recipient,subject,body,is_read,received_at)
        SELECT coalesce(max(id),0)+1,%s,%s,%s,%s,%s,%s,%s,%s,
               greatest(clock_timestamp(), coalesce(max(received_at)+interval '1 microsecond', '-infinity'::timestamptz))
        FROM message WHERE user_id=%s
        ON CONFLICT(user_id,folder,message_id) DO NOTHING RETURNING id''',
        (user, folder, msg['message_id'], msg['sender'], msg['recipient'], msg['subject'], msg['body'], read, user))
    inserted = cur.fetchone() is not None
    if not inserted:
        cur.execute('UPDATE message SET is_read=is_read WHERE user_id=%s AND folder=%s AND message_id=%s', (user,folder,msg['message_id']))
    return inserted


def event(cur, kind, user, msg, sender_user, recipient_user, at=None):
    mid = msg['message_id']
    eid = f'accepted:{mid}' if kind == 'accepted' else f'delivered:{mid}:{recipient_user}'
    payload = {'eventId': eid, 'type': f'message.{kind}', 'message_id': mid,
               'sender_user_id': sender_user, 'recipient_user_id': recipient_user,
               'from': msg['sender'], 'to': msg['recipient'], 'subject': msg['subject'], 'at': at or utc()}
    cur.execute('INSERT INTO outbox(event_id,user_id,payload) VALUES (%s,%s,%s) ON CONFLICT(event_id) DO NOTHING',
                (eid, user, Jsonb(payload)))


def deliver(cur, msg, sender_user, recipient_user):
    inserted = insert_message(cur, recipient_user, 'inbox', msg)
    if inserted:
        event(cur, 'delivered', recipient_user, msg, sender_user, recipient_user)
    return inserted


class Mail:
    def __init__(self, router=None, users=None):
        self.router = router or Router()
        self.users = users if users is not None else {int(k): v for k,v in json.loads(Path(os.getenv('USERS_FILE','config/users.json')).read_text(encoding='utf-8')).items()}
        self.by_address = {v.lower(): k for k,v in self.users.items()}

    def user(self, value):
        try:
            user = int(value)
        except (ValueError, TypeError):
            raise MailError('UNAUTHORIZED') from None
        if user not in self.users:
            raise MailError('UNAUTHORIZED')
        return user

    def recipient(self, value):
        value = address(value, local=True)
        if value not in self.by_address:
            raise MailError('VALIDATION', 'Получатель не существует')
        return value, self.by_address[value]

    def send(self, user, key, data):
        if not key or not key.strip() or len(key) > 512 or '\x00' in key:
            raise MailError('VALIDATION', 'Нужен Idempotency-Key (до 512 символов)')
        route = self.router.route(user, True)
        with self.router.tx(route, (user,), write=False) as cur:
            cur.execute('SELECT result FROM operation_key WHERE user_id=%s AND key=%s', (user,key))
            previous = cur.fetchone()
        if previous:
            with self.router.tx(route, (user,)) as cur:
                cur.execute('UPDATE operation_key SET result=result WHERE user_id=%s AND key=%s RETURNING result', (user,key))
                row = cur.fetchone()
                if not row:
                    raise MailError('UNAVAILABLE')
                return 200, row['result']
        if not isinstance(data, dict):
            raise MailError('VALIDATION')
        to, recipient = self.recipient(data.get('to'))
        subject, body = data.get('subject', ''), data.get('body')
        validate_text(subject, body)
        try:
            target = self.router.route(recipient)
            immediate = target.name == route.name and not target.migrating
        except MailError as exc:
            if exc.code != "UNAVAILABLE":
                raise
            immediate = False
        participants = (user, recipient) if immediate else (user,)
        with self.router.tx(route, participants) as cur:
            for u in sorted(set(participants)):
                lock_user(cur, u)
            cur.execute('SELECT result FROM operation_key WHERE user_id=%s AND key=%s', (user,key))
            saved = cur.fetchone()
            if saved:
                cur.execute('UPDATE operation_key SET result=result WHERE user_id=%s AND key=%s', (user,key))
                return 200, saved['result']
            msg = dict(message_id=new_id(), sender=self.users[user], recipient=to, subject=subject, body=body)
            result = dict(message_id=msg['message_id'], status='accepted', operation_key=key, accepted_at=utc())
            insert_message(cur, user, 'sent', msg, True)
            cur.execute('''INSERT INTO delivery_job(id,user_id,recipient_user_id,message_id,sender,recipient,subject,body,status)
                SELECT coalesce(max(id),0)+1,%s,%s,%s,%s,%s,%s,%s,%s FROM delivery_job WHERE user_id=%s''',
                (user,recipient,msg['message_id'],msg['sender'],to,subject,body,'done' if immediate else 'pending',user))
            event(cur,'accepted',user,msg,user,recipient,result['accepted_at'])
            if immediate:
                deliver(cur,msg,user,recipient)
            cur.execute('INSERT INTO operation_key(user_id,key,result) VALUES (%s,%s,%s)', (user,key,Jsonb(result)))
        return 202,result

    def inbound(self, data):
        if not isinstance(data, dict):
            raise MailError('VALIDATION')
        sender = address(data.get('from'))
        to, user = self.recipient(data.get('to'))
        subject, body = data.get('subject',''), data.get('body')
        validate_text(subject,body)
        size = data.get('raw_size')
        if type(size) is not int or not 0 < size <= MAX_RAW:
            raise MailError('VALIDATION', 'Некорректный размер SMTP-сообщения')
        mid = inbound_id(data.get('message_id'),sender,to,subject,body)
        msg = dict(message_id=mid,sender=sender,recipient=to,subject=subject,body=body)
        with self.router.tx(self.router.route(user, True), (user,)) as cur:
            inserted = deliver(cur,msg,self.by_address.get(sender),user)
        return (200 if inserted else 409), {'message_id':mid,'status':'stored' if inserted else 'duplicate'}

    def folder(self,user,folder,limit,before):
        if folder not in ('inbox','sent') or not 1 <= limit <= 200:
            raise MailError('VALIDATION')
        with self.router.tx(self.router.route(user), (user,), write=False) as cur:
            cur.execute('SELECT count(*) AS n FROM message WHERE user_id=%s AND folder=%s AND deleted_at IS NULL',(user,folder))
            count = cur.fetchone()['n']
            cur.execute(f'''SELECT {META} FROM message WHERE user_id=%s AND folder=%s AND deleted_at IS NULL
                AND (%s::timestamptz IS NULL OR received_at < %s) ORDER BY received_at DESC LIMIT %s''',
                (user,folder,before,before,limit+1))
            rows = [serial(r) for r in cur.fetchall()]
        return {'folder':folder,'count':count,'messages':rows[:limit], 'next_before':rows[limit-1]['received_at'] if len(rows)>limit else None}

    def open(self,user,id):
        with self.router.tx(self.router.route(user, True), (user,)) as cur:
            cur.execute(f'UPDATE message SET is_read=true WHERE user_id=%s AND id=%s AND deleted_at IS NULL RETURNING {META},body',(user,id))
            row = cur.fetchone()
            if not row:
                raise MailError('NOT_FOUND')
            return serial(row)

    def delete(self,user,id):
        with self.router.tx(self.router.route(user, True), (user,)) as cur:
            cur.execute('UPDATE message SET deleted_at=coalesce(deleted_at,clock_timestamp()) WHERE user_id=%s AND id=%s RETURNING deleted_at',(user,id))
            row = cur.fetchone()
            if not row:
                raise MailError('NOT_FOUND')
            return {'id':id,'status':'deleted','deleted_at':utc(row['deleted_at'])}
