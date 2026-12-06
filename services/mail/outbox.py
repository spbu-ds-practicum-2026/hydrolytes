import json
import logging
import os
import pika
from .core import MailError

log=logging.getLogger(__name__)

class RabbitPublisher:
    def __init__(self):
        self.url=os.getenv('AMQP_URL','amqp://guest:guest@127.0.0.1:5672/%2F')
        self.queue=os.getenv('EVENT_QUEUE','mail.events')
        self.connection=None
        self.channel=None

    def publish(self,payload):
        try:
            if not self.connection or self.connection.is_closed:
                params=pika.URLParameters(self.url)
                params.socket_timeout=2; params.stack_timeout=3; params.blocked_connection_timeout=3
                self.connection=pika.BlockingConnection(params)
                self.channel=self.connection.channel()
                self.channel.queue_declare(queue=self.queue,durable=True)
                self.channel.confirm_delivery()
            self.channel.basic_publish(exchange='',routing_key=self.queue,mandatory=True,
                body=json.dumps(payload,ensure_ascii=False).encode(),
                properties=pika.BasicProperties(content_type='application/json',delivery_mode=2,message_id=payload['eventId']))
        except Exception:
            self.close()
            raise

    def close(self):
        try:
            if self.connection and self.connection.is_open:
                self.connection.close()
        except Exception:
            pass
        self.connection=None
        self.channel=None

class Relay:
    def __init__(self,mail,publisher=None):
        self.mail=mail; self.router=mail.router; self.publisher=publisher or RabbitPublisher()

    def once(self,user):
        with self.router.tx(self.router.route(user,True),(user,)) as cur:
            cur.execute('''SELECT event_id,payload FROM outbox WHERE user_id=%s AND NOT published
                ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED''',(user,))
            row=cur.fetchone()
            if not row:
                return False
            
            self.publisher.publish(row['payload'])
            cur.execute('UPDATE outbox SET published=true WHERE event_id=%s',(row['event_id'],))
            return True

    def run(self,stop):
        try:
            while not stop.is_set():
                for user in self.mail.users:
                    if stop.is_set():
                        break
                    try:
                        for _ in range(10):
                            if stop.is_set() or not self.once(user):
                                break
                    except MailError:
                        continue
                    except Exception as exc:
                        log.warning('outbox not published: %s',type(exc).__name__)
                        break
                stop.wait(1)
        finally:
            self.publisher.close()
