import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from dataclasses import dataclass
import httpx
import psycopg
from psycopg.rows import dict_row
from .core import MailError, hash64, in_range, shard_for

log = logging.getLogger(__name__)

@dataclass(frozen=True)
class Route:
    name: str
    master: str
    epoch: int
    degraded: bool
    timeline: int | None
    migrating: bool = False

class Router:
    def __init__(self, source=None):
        self.source = source or os.getenv('ROUTE_SOURCE', 'config/routes.json')
        self.lock = threading.RLock()
        self.data = None
        self.loaded = 0

    def snapshot(self, force=False):
        with self.lock:
            if not force and self.data is not None and time.monotonic() - self.loaded < 1:
                return self.data
            try:
                if self.source.startswith(('http://', 'https://')):
                    r = httpx.get(self.source, timeout=2); r.raise_for_status(); data = r.json()
                else:
                    data = json.loads(Path(self.source).read_text(encoding='utf-8'))
                if not data['shards']:
                    raise ValueError('empty route map')
                self.data, self.loaded = data, time.monotonic()
                return data
            except Exception as exc:
                raise MailError('UNAVAILABLE') from exc

    def route(self, user_id, write=False, data=None):
        data = data if data is not None else self.snapshot()
        names = [s['name'] for s in data['shards'] if s.get('active', True)]
        key = hash64(user_id)
        name = shard_for(user_id, names)
        migrating = False
        for r in data.get('ranges', []):
            if in_range(key, int(r['start']), int(r['end'])):
                name = r['shard']; migrating = bool(r.get('migrating')); break
        s = next(x for x in data['shards'] if x['name'] == name)
        m = s.get('migrating')
        if m is True:
            migrating = True
        elif isinstance(m, list):
            migrating |= any(in_range(key, int(x['start']), int(x['end'])) for x in m)
        if write and migrating:
            raise MailError('MIGRATING')
        return self.shard(name, data, migrating)

    def shard(self, name, data=None, migrating=False):
        data = data if data is not None else self.snapshot()
        s = next((x for x in data['shards'] if x['name'] == name), None)
        if not s or not s.get('master') or s.get('available') is False:
            raise MailError('UNAVAILABLE')
        master = s['master']
        if '://' not in master and '=' not in master:
            host, port = master.rsplit(':', 1)
            master = psycopg.conninfo.make_conninfo(os.getenv('DB_DSN_BASE', 'dbname=mail user=mail password=mail'), host=host, port=port)
        return Route(name, master, int(s['epoch']), bool(s.get('degraded')), s.get('timeline'), migrating)

    def check(self, route, users=(), write=True):
        data = self.snapshot(force=True)
        current = self.shard(route.name, data)
        if (current.master, current.epoch, current.timeline, current.degraded) != (route.master, route.epoch, route.timeline, route.degraded):
            raise MailError('UNAVAILABLE', 'Маршрут изменился, повторите операцию')
        for u in users:
            r = self.route(u, write, data)
            if r.name != route.name or r.epoch != route.epoch:
                raise MailError('UNAVAILABLE', 'Маршрут изменился, повторите операцию')

    @contextmanager
    def tx(self, route, users=(), write=True):
        conn = None
        try:
            self.check(route, users, write)
            conn = psycopg.connect(route.master, connect_timeout=2, row_factory=dict_row,
                                   options='-c statement_timeout=2000 -c lock_timeout=1800')
            notices = []
            conn.add_notice_handler(lambda n: notices.append((n.sqlstate, n.message_primary)))
            with conn.cursor() as cur:
                if not write:
                    cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                cur.execute('SELECT pg_is_in_recovery() AS recovery')
                if cur.fetchone()['recovery']:
                    raise MailError('UNAVAILABLE')
                if write:
                    if not route.degraded:
                        cur.execute('SHOW synchronous_standby_names')
                        if not cur.fetchone()['synchronous_standby_names'].strip():
                            raise MailError('UNAVAILABLE', 'Синхронная реплика не настроена')
                    cur.execute('SET LOCAL synchronous_commit = ' + ('local' if route.degraded else 'remote_apply'))
                yield cur
                self.check(route, users, write)
            conn.commit()
            if any(code == '57014' or 'synchronous replication' in (msg or '').lower() for code, msg in notices):
                raise MailError('UNAVAILABLE')
            self.check(route, users, write)
        except (psycopg.OperationalError, psycopg.InterfaceError, psycopg.errors.QueryCanceled, psycopg.errors.LockNotAvailable, psycopg.errors.ReadOnlySqlTransaction) as exc:
            self.loaded = 0
            raise MailError('UNAVAILABLE') from exc
        finally:
            if conn is not None:
                conn.close()
