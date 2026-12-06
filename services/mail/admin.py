import argparse
import json
from .service import Mail


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--status',choices=['pending','in_progress','done','failed'],default='failed')
    args=parser.parse_args(); mail=Mail()
    for user in mail.users:
        try:
            with mail.router.tx(mail.router.route(user),(user,),write=False) as cur:
                cur.execute('''SELECT user_id,id,message_id,status,locked_by,lease_until,attempts,last_error
                    FROM delivery_job WHERE user_id=%s AND status=%s ORDER BY id''',(user,args.status))
                rows=cur.fetchall()
            for row in rows:
                print(json.dumps(row,ensure_ascii=False,default=str))
        except Exception as exc:
            print(json.dumps({'user_id':user,'error':str(exc)},ensure_ascii=False))

if __name__=='__main__':
    main()