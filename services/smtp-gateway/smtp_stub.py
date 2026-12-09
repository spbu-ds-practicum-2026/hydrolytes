from __future__ import annotations

import argparse
import json
import smtplib
import sys
from email.message import EmailMessage
from email.utils import make_msgid

from smtp_gateway import serve


class Sink:
    """A local SMTP sink. It accepts a message but does not deliver externally."""

    async def handle_DATA(self, server, session, envelope):
        print(
            json.dumps(
                {
                    "simulated": True,
                    "from": envelope.mail_from,
                    "to": envelope.rcpt_tos,
                    "raw_size": len(envelope.original_content),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
        return "250 2.0.0 OK (local stub, not external delivery)"


def main() -> int:
    parser = argparse.ArgumentParser(description="SMTP stub/test client for Mail")
    subparsers = parser.add_subparsers(dest="mode", required=True)

    sender = subparsers.add_parser("send", help="send a test message to SMTP Gateway")
    sender.add_argument("--host", default="127.0.0.1")
    sender.add_argument("--port", type=int, default=2525)
    sender.add_argument("--from", dest="sender", default="outside@external.test")
    sender.add_argument("--to", default="bob@mail.example")
    sender.add_argument("--subject", default="SMTP test")
    sender.add_argument("--body", default="Hello from local SMTP stub")
    message_id_group = sender.add_mutually_exclusive_group()
    message_id_group.add_argument("--message-id")
    message_id_group.add_argument("--no-message-id", action="store_true")
    sender.add_argument("--repeat", type=int, default=1)

    sink = subparsers.add_parser("sink", help="start a local sink on port 2526")
    sink.add_argument("--host", default="127.0.0.1")
    sink.add_argument("--port", type=int, default=2526)

    args = parser.parse_args()
    if args.mode == "sink":
        serve(Sink(), args.host, args.port)
        return 0

    if args.repeat < 1:
        parser.error("--repeat должен быть не меньше 1")

    message = EmailMessage()
    message["From"] = args.sender
    message["To"] = args.to
    message["Subject"] = args.subject
    if not args.no_message_id:
        message["Message-ID"] = args.message_id or make_msgid(domain="external.test")
    message.set_content(args.body)

    print("Message-ID:", message.get("Message-ID", "(absent)"), flush=True)
    raw = message.as_bytes()
    for attempt in range(args.repeat):
        try:
            with smtplib.SMTP(args.host, args.port, timeout=15) as smtp:
                rejected = smtp.sendmail(args.sender, [args.to], raw)
                if rejected:
                    print(rejected, file=sys.stderr)
                    return 1
            print(f"Attempt {attempt + 1}: accepted by SMTP server")
        except smtplib.SMTPResponseException as exc:
            print(f"{exc.smtp_code}: {exc.smtp_error!r}", file=sys.stderr)
            return 1
        except smtplib.SMTPException as exc:
            print(f"SMTP error: {exc}", file=sys.stderr)
            return 1
        except OSError as exc:
            print(f"SMTP connection failed: {exc}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
