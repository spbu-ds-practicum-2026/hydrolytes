import asyncio
import os
import email
from email import policy
from email.parser import BytesParser

import httpx
from aiosmtpd.controller import Controller

MAIL_URLS = [u.strip() for u in os.environ.get("MAIL_URLS", "http://mail-1:8000,http://mail-2:8000").split(",") if u.strip()]
LISTEN_HOST = os.environ.get("SMTP_HOST", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("SMTP_PORT", "2525"))

class Handler:
    async def handle_DATA(self, server, session, envelope):
        try:
            msg = BytesParser(policy=policy.default).parsebytes(envelope.content)
        except Exception:
            return "550 Invalid message"

        from_addr = (envelope.mail_from or msg.get("From") or "").strip()
        
        rcpts = list(envelope.rcpt_tos or [])
        if not rcpts:
            to_hdr = msg.get("To")
            if to_hdr:
                rcpts = [to_hdr]
        subject = msg.get("Subject", "") or ""
        message_id = (msg.get("Message-ID") or "").strip()
        
        body = ""
        if msg.is_multipart():
            for part in msg.walk():
                if part.get_content_type() == "text/plain":
                    try:
                        body = part.get_content()
                    except Exception:
                        body = part.get_payload(decode=True).decode(errors="replace")
                    break
            if not body:
                
                try:
                    body = msg.get_body(preferencelist=("plain",)).get_content()
                except Exception:
                    body = ""
        else:
            try:
                body = msg.get_content()
            except Exception:
                payload = msg.get_payload(decode=True)
                body = payload.decode(errors="replace") if payload else ""

        raw_size = len(envelope.content or b"")
        
        async with httpx.AsyncClient(timeout=10.0) as client:
            for rcpt in rcpts:
                payload = {
                    "from": from_addr,
                    "to": rcpt.strip(),
                    "subject": subject,
                    "body": body,
                    "message_id": message_id,
                    "raw_size": raw_size,
                }
                ok = False
                last_status = None
                for base in MAIL_URLS:
                    url = base.rstrip("/") + "/internal/v1/inbound"
                    try:
                        r = await client.post(url, json=payload)
                        last_status = r.status_code
                        if r.status_code in (200, 409):
                            ok = True
                            break
                        if r.status_code == 400:
                            return "550 Invalid message data"
                        
                    except Exception:
                        last_status = None
                        continue
                if not ok:
                    return "451 Try again later"

        return "250 OK"

def main():
    controller = Controller(Handler(), hostname=LISTEN_HOST, port=LISTEN_PORT)
    controller.start()
    print(f"SMTP Gateway listening on {LISTEN_HOST}:{LISTEN_PORT}, forwarding to {MAIL_URLS}")
    try:
        asyncio.get_event_loop().run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        controller.stop()

if __name__ == "__main__":
    main()
