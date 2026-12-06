import argparse
import json
import smtplib
import sys
from email.message import EmailMessage
from email.utils import make_msgid
from .smtp_gateway import serve

class Sink:
    async def handle_DATA(self,server,session,envelope):
        print(json.dumps({'simulated':True,'from':envelope.mail_from,'to':envelope.rcpt_tos,
                          'raw_size':len(envelope.original_content)},ensure_ascii=False),flush=True)
        return '250 2.0.0 OK (local stub, not external delivery)'


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest='mode',required=True)
    sender=sub.add_parser('send')
    sender.add_argument('--host',default='127.0.0.1'); sender.add_argument('--port',type=int,default=2525)
    sender.add_argument('--from',dest='sender',default='outside@external.test')
    sender.add_argument('--to',default='bob@mail.example'); sender.add_argument('--subject',default='SMTP test')
    sender.add_argument('--body',default='Hello from local SMTP stub')
    group=sender.add_mutually_exclusive_group(); group.add_argument('--message-id'); group.add_argument('--no-message-id',action='store_true')
    sender.add_argument('--repeat',type=int,default=1)
    sink=sub.add_parser('sink'); sink.add_argument('--host',default='127.0.0.1'); sink.add_argument('--port',type=int,default=2526)
    args=p.parse_args()
    if args.mode=='sink':
        serve(Sink(),args.host,args.port); return
    msg=EmailMessage(); msg['From']=args.sender; msg['To']=args.to; msg['Subject']=args.subject
    if not args.no_message_id:
        msg['Message-ID']=args.message_id or make_msgid(domain='external.test')
    msg.set_content(args.body)
    print('Message-ID:',msg.get('Message-ID','(absent)'),flush=True)
    raw=msg.as_bytes()
    for i in range(args.repeat):
        try:
            with smtplib.SMTP(args.host,args.port,timeout=15) as smtp:
                rejected=smtp.sendmail(args.sender,[args.to],raw)
                if rejected:
                    print(rejected,file=sys.stderr); return 1
            print(f'Attempt {i+1}: accepted by SMTP server')
        except smtplib.SMTPResponseException as exc:
            print(f'{exc.smtp_code}: {exc.smtp_error!r}',file=sys.stderr); return 1
    return 0

if __name__=='__main__':
    sys.exit(main())
