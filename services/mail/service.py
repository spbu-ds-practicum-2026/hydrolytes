from __future__ import annotations

import os
from typing import Any

from psycopg.types.json import Jsonb

from .core import (
    MAX_RAW,
    MailError,
    address,
    inbound_id,
    load_users,
    new_id,
    utc,
    validate_text,
)
from .routing import Router

# Column names are the names from services/database/schema.sql.
META = 'id,message_id,from_addr AS "from",to_addr AS "to",subject,is_read,received_at'


def serial(row: dict[str, Any]) -> dict[str, Any]:
    result = dict(row)
    for key in ("received_at", "deleted_at"):
        if result.get(key) is not None:
            result[key] = utc(result[key])
    return result


def lock_user(cur, user_id: int) -> None:
    cur.execute("SELECT pg_advisory_xact_lock(%s)", (user_id,))


def insert_message(cur, owner_id: int, folder: str, msg: dict, read: bool = False) -> bool:
    """Insert a mailbox row; PostgreSQL generates the identity id."""
    cur.execute(
        """INSERT INTO message
               (message_id, owner_id, folder, from_addr, to_addr,
                subject, body, is_read, received_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp())
           ON CONFLICT (owner_id, message_id, folder) DO NOTHING
           RETURNING id""",
        (
            msg["message_id"],
            owner_id,
            folder,
            msg["sender"],
            msg["recipient"],
            msg["subject"],
            msg["body"],
            read,
        ),
    )
    return cur.fetchone() is not None


def event(
    cur,
    kind: str,
    msg: dict,
    sender_user_id: int | None,
    recipient_user_id: int,
    at: str | None = None,
) -> None:
    message_id = msg["message_id"]
    event_id = (
        f"accepted:{message_id}"
        if kind == "accepted"
        else f"delivered:{message_id}:{recipient_user_id}"
    )
    payload = {
        "eventId": event_id,
        "type": f"message.{kind}",
        "message_id": message_id,
        "sender_user_id": sender_user_id,
        "recipient_user_id": recipient_user_id,
        "from": msg["sender"],
        "to": msg["recipient"],
        "subject": msg["subject"],
        "at": at or utc(),
    }
    cur.execute(
        """INSERT INTO outbox (event_id, event_type, payload)
           VALUES (%s, %s, %s)
           ON CONFLICT (event_id) DO NOTHING""",
        (event_id, f"message.{kind}", Jsonb(payload)),
    )


def deliver(cur, msg: dict, sender_user_id: int | None, recipient_user_id: int) -> bool:
    inserted = insert_message(cur, recipient_user_id, "inbox", msg)
    if inserted:
        event(cur, "delivered", msg, sender_user_id, recipient_user_id)
    return inserted


class Mail:
    def __init__(self, router: Router | None = None, users: dict[int, str] | None = None):
        self.router = router or Router()
        self.users = users if users is not None else load_users()
        self.by_address = {email.lower(): user_id for user_id, email in self.users.items()}

    def user(self, value: Any) -> int:
        try:
            user_id = int(value)
        except (ValueError, TypeError):
            raise MailError("UNAUTHORIZED") from None
        if user_id not in self.users:
            raise MailError("UNAUTHORIZED")
        return user_id

    def recipient(self, value: Any) -> tuple[str, int]:
        email = address(value, local=True)
        if email not in self.by_address:
            raise MailError("VALIDATION", "Получатель не существует")
        return email, self.by_address[email]

    def send(self, user_id: int, key: str | None, data: Any) -> tuple[int, dict]:
        if (
            not isinstance(key, str)
            or not key.strip()
            or len(key) > 512
            or "\x00" in key
        ):
            raise MailError("VALIDATION", "Нужен Idempotency-Key (до 512 символов)")
        if not isinstance(data, dict):
            raise MailError("VALIDATION")

        route = self.router.route(user_id, write=True)

        # Fast idempotency lookup. The advisory lock and second lookup below
        # close the race between two concurrent requests with the same key.
        with self.router.tx(route, (user_id,), write=False) as cur:
            cur.execute(
                "SELECT result FROM operation_key WHERE user_id=%s AND key=%s",
                (user_id, key),
            )
            previous = cur.fetchone()
        if previous:
            with self.router.tx(route, (user_id,), write=True) as cur:
                cur.execute(
                    """UPDATE operation_key SET result=result
                       WHERE user_id=%s AND key=%s RETURNING result""",
                    (user_id, key),
                )
                row = cur.fetchone()
                if row is None:
                    raise MailError("UNAVAILABLE")
                return 200, row["result"]

        to_addr, recipient_user_id = self.recipient(data.get("to"))
        subject = data.get("subject", "")
        body = data.get("body")
        validate_text(subject, body)

        try:
            target = self.router.route(recipient_user_id, write=False)
            immediate = target.name == route.name and not target.migrating
        except MailError as exc:
            if exc.code != "UNAVAILABLE":
                raise
            immediate = False

        participants = (user_id, recipient_user_id) if immediate else (user_id,)
        with self.router.tx(route, participants, write=True) as cur:
            for participant in sorted(set(participants)):
                lock_user(cur, participant)

            cur.execute(
                "SELECT result FROM operation_key WHERE user_id=%s AND key=%s",
                (user_id, key),
            )
            saved = cur.fetchone()
            if saved:
                cur.execute(
                    "UPDATE operation_key SET result=result WHERE user_id=%s AND key=%s",
                    (user_id, key),
                )
                return 200, saved["result"]

            msg = {
                "message_id": new_id(),
                "sender": self.users[user_id],
                "recipient": to_addr,
                "subject": subject,
                "body": body,
            }
            result = {
                "message_id": msg["message_id"],
                "status": "accepted",
                "operation_key": key,
                "accepted_at": utc(),
            }

            insert_message(cur, user_id, "sent", msg, read=True)
            cur.execute(
                """INSERT INTO delivery_job
                       (message_id, sender_user_id, recipient_user_id, status)
                   VALUES (%s, %s, %s, %s)""",
                (
                    msg["message_id"],
                    user_id,
                    recipient_user_id,
                    "done" if immediate else "pending",
                ),
            )
            event(cur, "accepted", msg, user_id, recipient_user_id, result["accepted_at"])

            if immediate:
                deliver(cur, msg, user_id, recipient_user_id)

            cur.execute(
                "INSERT INTO operation_key (user_id, key, result) VALUES (%s, %s, %s)",
                (user_id, key, Jsonb(result)),
            )

        return 202, result

    def inbound(self, data: Any) -> tuple[int, dict]:
        if not isinstance(data, dict):
            raise MailError("VALIDATION")
        sender = address(data.get("from"))
        to_addr, recipient_user_id = self.recipient(data.get("to"))
        subject = data.get("subject", "")
        body = data.get("body")
        validate_text(subject, body)

        raw_size = data.get("raw_size")
        if type(raw_size) is not int or not 0 < raw_size <= MAX_RAW:
            raise MailError("VALIDATION", "Некорректный размер SMTP-сообщения")

        message_id = inbound_id(data.get("message_id"), sender, to_addr, subject, body)
        msg = {
            "message_id": message_id,
            "sender": sender,
            "recipient": to_addr,
            "subject": subject,
            "body": body,
        }
        route = self.router.route(recipient_user_id, write=True)
        with self.router.tx(route, (recipient_user_id,), write=True) as cur:
            inserted = deliver(cur, msg, self.by_address.get(sender), recipient_user_id)

        return (
            (200 if inserted else 409),
            {
                "message_id": message_id,
                "status": "stored" if inserted else "duplicate",
            },
        )

    def folder(self, user_id: int, folder: str, limit: int, before):
        if folder not in ("inbox", "sent") or not 1 <= limit <= 200:
            raise MailError("VALIDATION")
        route = self.router.route(user_id, write=False)
        with self.router.tx(route, (user_id,), write=False) as cur:
            cur.execute(
                """SELECT count(*) AS n FROM message
                   WHERE owner_id=%s AND folder=%s AND deleted_at IS NULL""",
                (user_id, folder),
            )
            count = cur.fetchone()["n"]
            cur.execute(
                f"""SELECT {META} FROM message
                    WHERE owner_id=%s AND folder=%s AND deleted_at IS NULL
                      AND (%s::timestamptz IS NULL OR received_at < %s)
                    ORDER BY received_at DESC LIMIT %s""",
                (user_id, folder, before, before, limit + 1),
            )
            rows = [serial(row) for row in cur.fetchall()]

        return {
            "folder": folder,
            "count": count,
            "messages": rows[:limit],
            "next_before": rows[limit - 1]["received_at"] if len(rows) > limit else None,
        }

    def open(self, user_id: int, message_row_id: int) -> dict:
        route = self.router.route(user_id, write=True)
        with self.router.tx(route, (user_id,), write=True) as cur:
            cur.execute(
                f"""UPDATE message SET is_read=true
                    WHERE owner_id=%s AND id=%s AND deleted_at IS NULL
                    RETURNING {META}, body""",
                (user_id, message_row_id),
            )
            row = cur.fetchone()
            if row is None:
                raise MailError("NOT_FOUND")
            return serial(row)

    def delete(self, user_id: int, message_row_id: int) -> dict:
        route = self.router.route(user_id, write=True)
        with self.router.tx(route, (user_id,), write=True) as cur:
            cur.execute(
                """UPDATE message
                   SET deleted_at=coalesce(deleted_at, clock_timestamp())
                   WHERE owner_id=%s AND id=%s
                   RETURNING deleted_at""",
                (user_id, message_row_id),
            )
            row = cur.fetchone()
            if row is None:
                raise MailError("NOT_FOUND")
            return {
                "id": message_row_id,
                "status": "deleted",
                "deleted_at": utc(row["deleted_at"]),
            }
