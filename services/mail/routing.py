from __future__ import annotations

import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import httpx
import psycopg
from psycopg.rows import dict_row

from .core import MailError, PROJECT_ROOT
from .hashring import HashRing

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
    """Resolve user_id with the shared MD5/64-vnode ring and coordinator map."""

    def __init__(self, source: str | None = None):
        self.source = source or os.getenv(
            "ROUTE_SOURCE", "http://127.0.0.1:8090/v1/stand/status"
        )
        self.lock = threading.RLock()
        self.data: dict | None = None
        self.loaded = 0.0
        self._ring_nodes: tuple[str, ...] | None = None
        self._ring: HashRing | None = None

    def snapshot(self, force: bool = False) -> dict:
        with self.lock:
            if (
                not force
                and self.data is not None
                and time.monotonic() - self.loaded < 1
            ):
                return self.data
            try:
                if self.source.startswith(("http://", "https://")):
                    response = httpx.get(self.source, timeout=2)
                    response.raise_for_status()
                    data = response.json()
                else:
                    path = Path(self.source).expanduser()
                    if not path.is_absolute():
                        path = PROJECT_ROOT / path
                    data = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(data, dict) or not data.get("shards"):
                    raise ValueError("empty or invalid route map")
                self.data = data
                self.loaded = time.monotonic()
                return data
            except Exception as exc:
                log.warning("cannot load coordinator map from %s: %s", self.source, exc)
                raise MailError("UNAVAILABLE") from exc

    def _ring_for(self, names: Iterable[str]) -> HashRing:
        names_tuple = tuple(str(name) for name in names)
        if not names_tuple:
            raise MailError("UNAVAILABLE", "В карте координатора нет активных шардов")
        with self.lock:
            if self._ring is None or self._ring_nodes != names_tuple:
                # This is the same HashRing implementation used by api-gateway
                # and migrate.py: MD5(f"{node}#{i}"), 64 virtual nodes.
                self._ring = HashRing(list(names_tuple), vnodes=64)
                self._ring_nodes = names_tuple
            return self._ring

    def route(self, user_id: int | str, write: bool = False, data: dict | None = None) -> Route:
        data = data if data is not None else self.snapshot()

        # After migration the coordinator adds shard3 to `nodes`; before that
        # it remains outside the active ring. Do not infer the ring from ports.
        names = data.get("nodes") or [shard["name"] for shard in data["shards"]]
        ring = self._ring_for(names)
        name = ring.get(str(user_id))

        shard = next((item for item in data["shards"] if item["name"] == name), None)
        if shard is None:
            raise MailError("UNAVAILABLE", f"Шард {name} отсутствует в карте координатора")

        migrating = False
        migration = shard.get("migrating")
        if migration is True:
            migrating = True
        elif isinstance(migration, dict):
            moving_ids = {int(value) for value in migration.get("user_ids", [])}
            migrating = int(user_id) in moving_ids

        if write and migrating:
            raise MailError("MIGRATING")
        return self.shard(name, data, migrating=migrating)

    def shard(self, name: str, data: dict | None = None, migrating: bool = False) -> Route:
        data = data if data is not None else self.snapshot()
        shard = next((item for item in data["shards"] if item["name"] == name), None)
        if not shard or not shard.get("master") or shard.get("available") is False:
            raise MailError("UNAVAILABLE", f"Мастер шарда {name} недоступен")

        master = shard["master"]
        if "://" not in master and "=" not in master:
            host, port = master.rsplit(":", 1)
            dsn = os.getenv("DB_DSN_BASE", "dbname=postgres user=postgres")
            master = psycopg.conninfo.make_conninfo(dsn, host=host, port=port)

        return Route(
            name=name,
            master=master,
            epoch=int(shard["epoch"]),
            degraded=bool(shard.get("degraded", False)),
            timeline=shard.get("timeline"),
            migrating=migrating,
        )

    def check(self, route: Route, users: Iterable[int] = (), write: bool = True) -> None:
        data = self.snapshot(force=True)
        current = self.shard(route.name, data)
        if (
            current.master,
            current.epoch,
            current.timeline,
            current.degraded,
        ) != (route.master, route.epoch, route.timeline, route.degraded):
            raise MailError("UNAVAILABLE", "Маршрут изменился, повторите операцию")

        for user_id in users:
            current_user_route = self.route(user_id, write=write, data=data)
            if (
                current_user_route.name != route.name
                or current_user_route.epoch != route.epoch
            ):
                raise MailError("UNAVAILABLE", "Маршрут изменился, повторите операцию")

    @contextmanager
    def tx(self, route: Route, users: Iterable[int] = (), write: bool = True):
        conn = None
        try:
            self.check(route, users, write)
            conn = psycopg.connect(
                route.master,
                connect_timeout=2,
                row_factory=dict_row,
                options="-c statement_timeout=2000 -c lock_timeout=1800",
            )
            notices = []
            conn.add_notice_handler(
                lambda notice: notices.append((notice.sqlstate, notice.message_primary))
            )
            with conn.cursor() as cur:
                if not write:
                    cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                cur.execute("SELECT pg_is_in_recovery() AS recovery")
                if cur.fetchone()["recovery"]:
                    raise MailError("UNAVAILABLE")
                if write:
                    if not route.degraded:
                        cur.execute("SHOW synchronous_standby_names")
                        if not cur.fetchone()["synchronous_standby_names"].strip():
                            raise MailError("UNAVAILABLE", "Синхронная реплика не настроена")
                    cur.execute(
                        "SET LOCAL synchronous_commit = "
                        + ("local" if route.degraded else "remote_apply")
                    )
                yield cur
                self.check(route, users, write)
            conn.commit()
            if any(
                code == "57014" or "synchronous replication" in (message or "").lower()
                for code, message in notices
            ):
                raise MailError("UNAVAILABLE")
            self.check(route, users, write)
        except (
            psycopg.OperationalError,
            psycopg.InterfaceError,
            psycopg.errors.QueryCanceled,
            psycopg.errors.LockNotAvailable,
            psycopg.errors.ReadOnlySqlTransaction,
        ) as exc:
            self.loaded = 0
            raise MailError("UNAVAILABLE") from exc
        finally:
            if conn is not None:
                conn.close()
