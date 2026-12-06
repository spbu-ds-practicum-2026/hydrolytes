import asyncio
import json
import logging
import os
import signal
import threading
from email import policy
from email.parser import BytesParser
from pathlib import Path
import httpx
from .core import MailError, address, validate_text, inbound_id, MAX_RAW

log=logging.getLogger(__name__)


def parse_message(raw, sender, recipient):
    if len(raw)>MAX_RAW:
        raise MailError('VALIDATION','Слишком большое SMTP-сообщение')
    try:
        msg=BytesParser(policy=policy.default).parsebytes(raw)
        if msg.defects or msg.is_multipart() or msg.get_content_type()!='text/plain' or msg.get_content_disposition()=='attachment':
            raise ValueError('Only text/plain without attachments is supported')
        if len(msg.get_all('Message-ID',[]))>1:
            raise ValueError('multiple Message-ID headers')
        body=msg.get_content()
        subject=str(msg.get('Subject',''))
        mid=str(msg['Message-ID']).strip() if msg['Message-ID'] is not None else None
        sender=address(sender); recipient=address(recipient,local=True)
        validate_text(subject,body)

        if mid:
            inbound_id(mid,sender,recipient,subject,body)
        return {'from':sender,'to':recipient,'subject':subject,'body':body,'message_id':mid,'raw_size':len(raw)}
    except MailError:
        raise
    except Exception as exc:
        raise MailError('VALIDATION','Поддерживаются только корректные текстовые письма') from exc

class Gateway:
    def __init__(self, urls=None, recipients=None, client=None):
        self.urls=urls or os.getenv('MAIL_URLS','http://127.0.0.1:8081,http://127.0.0.1:8082').split(',')
        self.recipients=recipients if recipients is not None else set(json.loads(Path(os.getenv('USERS_FILE','config/users.json')).read_text(encoding='utf-8')).values())
        self.client=client

    async def handle_RCPT(self,server,session,envelope,address,rcpt_options):
        if address.lower() not in self.recipients:
            return '550 5.1.1 Unknown recipient'
        envelope.rcpt_tos.append(address.lower())
        return '250 2.1.5 OK'

    async def forward(self,client,payload):
        for url in self.urls:
            try:
                response=await client.post(url.rstrip('/')+'/internal/v1/inbound',json=payload,timeout=2)
                if response.status_code in (200,409):
                    return '250 2.0.0 OK'
                if response.status_code==400:
                    return '550 5.6.0 Invalid message'
                log.warning('Mail returned %s',response.status_code)
            except httpx.RequestError:
                log.warning('Mail instance unavailable: %s',url)
        return '451 4.3.0 Try again later'

    async def handle_DATA(self,server,session,envelope):
        try:
            payloads=[parse_message(envelope.original_content,envelope.mail_from,to) for to in dict.fromkeys(envelope.rcpt_tos)]
        except MailError:
            return '550 5.6.0 Invalid message'
        if not payloads:
            return '554 5.5.1 No recipients'
        async def all_recipients(client):
            results=[await self.forward(client,p) for p in payloads]
            if any(x.startswith('451') for x in results):
                return '451 4.3.0 Try again later'
            if any(x.startswith('550') for x in results):
                return '550 5.6.0 Invalid message'
            return '250 2.0.0 OK'
        if self.client is not None:
            return await all_recipients(self.client)
        async with httpx.AsyncClient() as client:
            return await all_recipients(client)


def serve(handler,host,port):
    from aiosmtpd.controller import Controller
    stop=threading.Event()
    for sig in (signal.SIGINT,signal.SIGTERM):
        signal.signal(sig,lambda *_:stop.set())
    controller=Controller(handler,hostname=host,port=port,data_size_limit=MAX_RAW,enable_SMTPUTF8=False)
    controller.start()
    print(f'SMTP listening on {host}:{port}',flush=True)
    try:
        stop.wait()
    finally:
        controller.stop()

if __name__=='__main__':
    logging.basicConfig(level=logging.INFO)
    serve(Gateway(),os.getenv('SMTP_HOST','127.0.0.1'),int(os.getenv('SMTP_PORT','2525')))
