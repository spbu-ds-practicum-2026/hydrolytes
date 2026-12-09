from __future__ import annotations

import logging
import os
import signal
import sys
import threading
from email import policy
from email.parser import BytesParser
from pathlib import Path

import httpx

# This service lives in a hyphenated directory (services/smtp-gateway), so it
# is launched as a script. Add the repository root for imports from services.mail.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from services.mail.core import (  # noqa: E402
    MAX_RAW,
    MailError,
    address,
    inbound_id,
    load_users,
    validate_text,
)

log = logging.getLogger(__name__)


def parse_message(raw: bytes, sender: str, recipient: str) -> dict:
    if len(raw) > MAX_RAW:
        raise MailError("VALIDATION", "Слишком большое SMTP-сообщение")
    try:
        message = BytesParser(policy=policy.default).parsebytes(raw)
        if (
            message.defects
            or message.is_multipart()
            or message.get_content_type() != "text/plain"
            or message.get_content_disposition() == "attachment"
        ):
            raise ValueError("Only text/plain messages without attachments are supported")
        if len(message.get_all("Message-ID", [])) > 1:
            raise ValueError("multiple Message-ID headers")

        body = message.get_content()
        subject = str(message.get("Subject", ""))
        message_id = str(message["Message-ID"]).strip() if message["Message-ID"] else None
        sender = address(sender)
        recipient = address(recipient, local=True)
        validate_text(subject, body)
        if message_id:
            inbound_id(message_id, sender, recipient, subject, body)

        return {
            "from": sender,
            "to": recipient,
            "subject": subject,
            "body": body,
            "message_id": message_id,
            "raw_size": len(raw),
        }
    except MailError:
        raise
    except Exception as exc:
        raise MailError(
            "VALIDATION", "Поддерживаются только корректные текстовые письма"
        ) from exc


class Gateway:
    def __init__(self, urls=None, recipients=None, client=None):
        configured_urls = urls if urls is not None else os.getenv(
            "MAIL_URLS", "http://127.0.0.1:8081"
        ).split(",")
        self.urls = [url.strip().rstrip("/") for url in configured_urls if url.strip()]
        if not self.urls:
            raise RuntimeError("MAIL_URLS должен содержать хотя бы один URL Mail API")
        self.recipients = (
            set(recipients)
            if recipients is not None
            else set(load_users().values())
        )
        self.client = client

    async def handle_RCPT(self, server, session, envelope, address_value, rcpt_options):
        try:
            recipient = address(address_value, local=True)
        except MailError:
            return "550 5.1.3 Invalid recipient"
        if recipient not in self.recipients:
            return "550 5.1.1 Unknown recipient"
        envelope.rcpt_tos.append(recipient)
        return "250 2.1.5 OK"

    async def forward(self, client: httpx.AsyncClient, payload: dict) -> str:
        for url in self.urls:
            try:
                response = await client.post(
                    url + "/internal/v1/inbound",
                    json=payload,
                    timeout=2.0,
                )
                # 409 means the same Message-ID was already stored. SMTP must
                # acknowledge it to stop the sender retrying the same message.
                if response.status_code in (200, 409):
                    return "250 2.0.0 OK"
                if response.status_code == 400:
                    return "550 5.6.0 Invalid message"
                log.warning("Mail API %s returned HTTP %s", url, response.status_code)
            except httpx.RequestError as exc:
                log.warning("Mail API %s unavailable: %s", url, type(exc).__name__)
        return "451 4.3.0 Try again later"

    async def handle_DATA(self, server, session, envelope):
        try:
            payloads = [
                parse_message(envelope.original_content, envelope.mail_from, recipient)
                for recipient in dict.fromkeys(envelope.rcpt_tos)
            ]
        except MailError:
            return "550 5.6.0 Invalid message"
        if not payloads:
            return "554 5.5.1 No recipients"

        async def send_all(client: httpx.AsyncClient) -> str:
            results = [await self.forward(client, payload) for payload in payloads]
            if any(result.startswith("451") for result in results):
                return "451 4.3.0 Try again later"
            if any(result.startswith("550") for result in results):
                return "550 5.6.0 Invalid message"
            return "250 2.0.0 OK"

        if self.client is not None:
            return await send_all(self.client)
        async with httpx.AsyncClient() as client:
            return await send_all(client)


def serve(handler, host: str, port: int) -> None:
    from aiosmtpd.controller import Controller

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    controller = Controller(
        handler,
        hostname=host,
        port=port,
        data_size_limit=MAX_RAW,
        enable_SMTPUTF8=False,
    )
    controller.start()
    print(f"SMTP Gateway listening on {host}:{port}", flush=True)
    try:
        stop.wait()
    finally:
        controller.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    serve(
        Gateway(),
        os.getenv("SMTP_HOST", "127.0.0.1"),
        int(os.getenv("SMTP_PORT", "2525")),
    )
