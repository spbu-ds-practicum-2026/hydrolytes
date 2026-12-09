from __future__ import annotations

import json
import logging
import os
import threading

import pika

from .core import MailError

log = logging.getLogger(__name__)


class RabbitPublisher:
    def __init__(self):
        self.url = os.getenv("AMQP_URL", "amqp://guest:guest@127.0.0.1:5672/%2F")
        self.queue = os.getenv("EVENT_QUEUE", "mail.events")
        self.connection = None
        self.channel = None

    def publish(self, payload: dict) -> None:
        try:
            if self.connection is None or self.connection.is_closed:
                params = pika.URLParameters(self.url)
                params.socket_timeout = 2
                params.stack_timeout = 3
                params.blocked_connection_timeout = 3
                self.connection = pika.BlockingConnection(params)
                self.channel = self.connection.channel()
                self.channel.queue_declare(queue=self.queue, durable=True)
                self.channel.confirm_delivery()

            self.channel.basic_publish(
                exchange="",
                routing_key=self.queue,
                mandatory=True,
                body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,
                    message_id=payload["eventId"],
                ),
            )
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        try:
            if self.connection is not None and self.connection.is_open:
                self.connection.close()
        except Exception:
            pass
        self.connection = None
        self.channel = None


class Relay:
    """Publish outbox rows from every active shard; outbox has no user_id."""

    def __init__(self, mail, publisher=None):
        self.mail = mail
        self.router = mail.router
        self.publisher = publisher or RabbitPublisher()

    def once(self) -> bool:
        data = self.router.snapshot()
        names = data.get("nodes") or [shard["name"] for shard in data["shards"]]

        for name in names:
            try:
                route = self.router.shard(name, data)
                with self.router.tx(route, users=(), write=True) as cur:
                    cur.execute(
                        """SELECT event_id, payload
                             FROM outbox
                            WHERE NOT published
                            ORDER BY created_at, event_id
                            LIMIT 1
                            FOR UPDATE SKIP LOCKED"""
                    )
                    row = cur.fetchone()
                    if row is None:
                        continue

                    # Publish while holding the row lock. If the process crashes
                    # before commit, the event may be published again; consumers
                    # deduplicate by the deterministic event_id.
                    self.publisher.publish(row["payload"])
                    cur.execute(
                        "UPDATE outbox SET published=true WHERE event_id=%s",
                        (row["event_id"],),
                    )
                    return True
            except MailError:
                # One unavailable shard must not block outbox processing on others.
                continue
        return False

    def run(self, stop: threading.Event) -> None:
        try:
            while not stop.is_set():
                try:
                    published_any = False
                    for _ in range(10):
                        if stop.is_set() or not self.once():
                            break
                        published_any = True
                    if not published_any:
                        stop.wait(1)
                except Exception as exc:
                    # RabbitMQ is optional on the current stand. API requests and
                    # delivery worker remain independent from this relay.
                    log.warning("outbox not published: %s", type(exc).__name__)
                    stop.wait(2)
        finally:
            self.publisher.close()
