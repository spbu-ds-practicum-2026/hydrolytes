from __future__ import annotations

import logging
import os
import threading
import uuid

from .core import MailError
from .service import deliver

log = logging.getLogger(__name__)
HEARTBEAT_SECONDS = 3
OWNED = (
    "sender_user_id=%s AND id=%s AND status='in_progress' "
    "AND locked_by=%s AND lease_until>clock_timestamp()"
)


class LostLease(Exception):
    """The job lease expired or another worker took ownership."""


class Worker:
    def __init__(self, mail, owner: str | None = None):
        self.mail = mail
        self.router = mail.router
        self.owner = owner or f'{os.getenv("MAIL_INSTANCE", "Mail-1")}:{uuid.uuid4()}'

    def claim(self, sender_user_id: int, limit: int = 50) -> list[dict]:
        route = self.router.route(sender_user_id, write=True)
        with self.router.tx(route, (sender_user_id,), write=True) as cur:
            cur.execute(
                "SELECT * FROM take_jobs(%s::text, %s::int, %s::bigint)",
                (self.owner, limit, sender_user_id),
            )
            return cur.fetchall()

    def heartbeat(self, sender_user_id: int, ids: set[int]) -> set[int]:
        if not ids:
            return set()
        # Lease housekeeping must work on the source shard during MIGRATING.
        # New claims and message delivery still use the normal write gate.
        route = self.router.route(sender_user_id, write=False)
        with self.router.tx(route, users=(), write=True) as cur:
            cur.execute(
                "SELECT id FROM heartbeat_jobs(%s::text, %s::bigint[]) AS renewed(id)",
                (self.owner, sorted(ids)),
            )
            return {row["id"] for row in cur.fetchall()}

    def _args(self, job: dict) -> tuple:
        return (job["sender_user_id"], job["id"], self.owner)

    def assert_owned(self, cur, job: dict, lock: bool = False) -> None:
        cur.execute(
            "SELECT id FROM delivery_job WHERE "
            + OWNED
            + (" FOR UPDATE" if lock else ""),
            self._args(job),
        )
        if cur.fetchone() is None:
            raise LostLease()

    def load_message(self, cur, job: dict) -> dict:
        """The delivery job intentionally stores no sender/recipient/body fields.

        The authoritative message is read from the sender's shard and sent folder,
        exactly as required by the database contract.
        """
        cur.execute(
            """SELECT message_id, from_addr, to_addr, subject, body
                 FROM message
                WHERE owner_id=%s AND message_id=%s AND folder='sent'""",
            (job["sender_user_id"], job["message_id"]),
        )
        row = cur.fetchone()
        if row is None:
            raise MailError("NOT_FOUND", "Исходное письмо не найдено в папке sent")
        return {
            "message_id": row["message_id"],
            "sender": row["from_addr"],
            "recipient": row["to_addr"],
            "subject": row["subject"],
            "body": row["body"],
        }

    def finish(self, cur, job: dict) -> None:
        cur.execute(
            "SELECT complete_job(%s::text, %s::bigint) AS completed",
            (self.owner, job["id"]),
        )
        if not cur.fetchone()["completed"]:
            raise LostLease()

    def failure(self, job: dict, exc: Exception) -> None:
        sender_user_id = job["sender_user_id"]
        migrating = isinstance(exc, MailError) and exc.code == "MIGRATING"
        # Lease release is housekeeping, allowed on the source during freeze.
        route = self.router.route(sender_user_id, write=False)
        error_code = str(getattr(exc, "code", type(exc).__name__))
        with self.router.tx(route, users=(), write=True) as cur:
            if migrating:
                cur.execute(
                    "SELECT release_job(%s::text, %s::bigint) AS released",
                    (self.owner, job["id"]),
                )
                if not cur.fetchone()["released"]:
                    log.info("lease already lost: sender_user_id=%s job=%s", sender_user_id, job["id"])
                return

            cur.execute(
                "SELECT fail_job(%s::text, %s::bigint, %s::text) AS status",
                (self.owner, job["id"], error_code),
            )
            status = cur.fetchone()["status"]
            if status is None:
                log.info("lease already lost: sender_user_id=%s job=%s", sender_user_id, job["id"])
            elif status == "failed":
                log.error(
                    "delivery permanently failed: sender_user_id=%s job=%s error=%s",
                    sender_user_id,
                    job["id"],
                    error_code,
                )

    def process(self, job: dict, still_owned=lambda: True) -> None:
        sender_user_id = job["sender_user_id"]
        recipient_user_id = job["recipient_user_id"]
        source = self.router.route(sender_user_id, write=True)
        target = self.router.route(recipient_user_id, write=True)

        if not still_owned():
            raise LostLease()

        if source.name == target.name:
            with self.router.tx(
                source, (sender_user_id, recipient_user_id), write=True
            ) as cur:
                self.assert_owned(cur, job, lock=False)
                msg = self.load_message(cur, job)
                deliver(cur, msg, sender_user_id, recipient_user_id)
                if not still_owned():
                    raise LostLease()
                self.finish(cur, job)
            return

        # Read the original message from the sender's shard, not from delivery_job.
        with self.router.tx(source, (sender_user_id,), write=False) as cur:
            self.assert_owned(cur, job)
            msg = self.load_message(cur, job)

        if not still_owned():
            raise LostLease()

        # Delivery to the recipient is idempotent by (owner_id, message_id, folder).
        with self.router.tx(target, (recipient_user_id,), write=True) as cur:
            deliver(cur, msg, sender_user_id, recipient_user_id)
            if not still_owned():
                raise LostLease()

        if not still_owned():
            raise LostLease()

        # Mark the source job complete only after the recipient transaction commits.
        current_source = self.router.route(sender_user_id, write=True)
        with self.router.tx(current_source, (sender_user_id,), write=True) as cur:
            self.finish(cur, job)

    def batch(self, sender_user_id: int, jobs: list[dict], stop: threading.Event) -> None:
        active = {job["id"] for job in jobs}
        mutex = threading.Lock()
        finished = threading.Event()

        def renew() -> None:
            while not finished.wait(HEARTBEAT_SECONDS):
                with mutex:
                    ids = set(active)
                if not ids:
                    return
                try:
                    kept = self.heartbeat(sender_user_id, ids)
                except Exception:
                    log.warning("heartbeat unavailable: sender_user_id=%s", sender_user_id)
                    kept = set()
                with mutex:
                    active.difference_update(ids - kept)

        heartbeat_thread = threading.Thread(target=renew, daemon=True)
        heartbeat_thread.start()
        try:
            for job in jobs:
                def owned() -> bool:
                    with mutex:
                        return job["id"] in active and not stop.is_set()

                try:
                    if owned():
                        self.process(job, owned)
                except LostLease:
                    log.info(
                        "lost lease: sender_user_id=%s job=%s",
                        sender_user_id,
                        job["id"],
                    )
                    # Best-effort release during a migration boundary. The SQL
                    # function checks the owner, status and unexpired lease,
                    # so it cannot release a lease already taken by another worker.
                    if not stop.is_set():
                        try:
                            self.failure(job, MailError("MIGRATING"))
                        except Exception:
                            log.debug("lost lease could not be released", exc_info=True)
                except Exception as exc:
                    if owned():
                        try:
                            self.failure(job, exc)
                        except Exception:
                            log.warning(
                                "cannot release job; lease will expire: sender_user_id=%s job=%s",
                                sender_user_id,
                                job["id"],
                                exc_info=True,
                            )
                finally:
                    with mutex:
                        active.discard(job["id"])
        finally:
            finished.set()
            heartbeat_thread.join(timeout=5)

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            for sender_user_id in self.mail.users:
                if stop.is_set():
                    break
                try:
                    jobs = self.claim(sender_user_id)
                    if jobs:
                        self.batch(sender_user_id, jobs, stop)
                except MailError as exc:
                    if exc.code not in ("MIGRATING", "UNAVAILABLE"):
                        log.warning("worker claim failed for user %s: %s", sender_user_id, exc)
                except Exception:
                    log.exception("worker claim failed for user %s", sender_user_id)
            stop.wait(0.5)
