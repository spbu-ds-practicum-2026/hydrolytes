from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timezone
from email.utils import make_msgid
from pathlib import Path
from typing import Any

DOMAIN = "mail.example"
MAX_BODY = 1024 * 1024
MAX_RAW = 5 * 1024 * 1024
PROJECT_ROOT = Path(__file__).resolve().parents[2]


class MailError(Exception):
    """An expected API/domain error with an HTTP status and retry hint."""

    ERRORS = {
        "VALIDATION": (400, "Некорректный запрос", None),
        "UNAUTHORIZED": (401, "Неизвестный пользователь", None),
        "NOT_FOUND": (404, "Письмо не найдено", None),
        "MIGRATING": (503, "Раздел обновляется, повторите через несколько секунд", 2000),
        "UNAVAILABLE": (503, "Временно недоступно", 5000),
        "INTERNAL": (500, "Внутренняя ошибка", None),
    }

    def __init__(self, code: str, message: str | None = None):
        if code not in self.ERRORS:
            code = "INTERNAL"
        self.code = code
        self.status, default, self.retry = self.ERRORS[code]
        self.message = message or default
        super().__init__(self.message)

    def payload(self) -> dict[str, Any]:
        error: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.retry is not None:
            error["retry_after_ms"] = self.retry
        return {"error": error}


def utc(value: datetime | None = None) -> str:
    value = value or datetime.now(timezone.utc)
    return (
        value.astimezone(timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def address(value: Any, local: bool = False) -> str:
    pattern = (
        r"[A-Za-z0-9.!#$%&\x27*+/=?^_`{|}~-]+@"
        r"[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?"
    )
    if not isinstance(value, str) or len(value) > 254 or not re.fullmatch(pattern, value):
        raise MailError("VALIDATION", "Некорректный адрес")
    value = value.lower()
    if local and value.rsplit("@", 1)[1] != DOMAIN:
        raise MailError("VALIDATION", f"Допустим только домен {DOMAIN}")
    return value


def validate_text(subject: Any, body: Any) -> None:
    if (
        not isinstance(subject, str)
        or any(char in subject for char in ("\r", "\n", "\x00"))
        or len(subject.encode("utf-8")) > 8192
    ):
        raise MailError("VALIDATION", "Некорректная тема")
    if (
        not isinstance(body, str)
        or not body.strip()
        or "\x00" in body
        or len(body.encode("utf-8")) > MAX_BODY
    ):
        raise MailError("VALIDATION", "Тело должно быть непустым и не больше 1 МБ")


def inbound_id(message_id: Any, sender: str, recipient: str, subject: str, body: str) -> str:
    if message_id is not None and message_id != "":
        if (
            not isinstance(message_id, str)
            or len(message_id) > 998
            or not re.fullmatch(r"<[^<>\s\x00]+>", message_id)
        ):
            raise MailError("VALIDATION", "Некорректный Message-ID")
        return message_id
    data = json.dumps(
        [sender, recipient, subject, body],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(data.encode("utf-8")).hexdigest()
    return f"<fallback-{digest}@{DOMAIN}>"


def new_id() -> str:
    return make_msgid(domain=DOMAIN)


def resolve_project_path(value: str | Path) -> Path:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def load_users(path: str | Path | None = None) -> dict[int, str]:
    """Load {user_id: local email}; missing file means an empty demo registry.

    The registry is required by the stand contract: it must be exported from
    mail_user on all active shard masters before starting Mail or SMTP Gateway.
    """
    configured = path if path is not None else os.getenv("USERS_FILE", "config/users.json")
    users_path = resolve_project_path(configured)
    if not users_path.exists():
        raise RuntimeError(
            f"USERS_FILE не найден: {users_path}. "
            "Сначала выполните scripts/export-users.ps1."
        )
    try:
        raw = json.loads(users_path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Не удалось прочитать USERS_FILE: {users_path}") from exc
    if not isinstance(raw, dict):
        raise RuntimeError(f"USERS_FILE должен содержать JSON-объект: {users_path}")

    users: dict[int, str] = {}
    for key, value in raw.items():
        try:
            user_id = int(key)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(f"Некорректный user_id в {users_path}: {key!r}") from exc
        if user_id <= 0:
            raise RuntimeError(f"user_id должен быть положительным: {key!r}")
        if user_id in users:
            raise RuntimeError(f"Повторяющийся user_id в {users_path}: {user_id}")
        email = address(value, local=True)
        if email in users.values():
            raise RuntimeError(f"Повторяющийся email в {users_path}: {email}")
        users[user_id] = email
    return users
