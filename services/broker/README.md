# Message Broker

В локальном демо в качестве брокера используется **Redis Streams** (`mail-events`).

- Mail публикует события outbox в stream (at-least-once).
- Analytics читает stream через consumer group и ack'ает только после commit.

Запуск брокера в демо:

```bash
docker compose up -d redis
```

Для production-стенда можно заменить на Kafka/RabbitMQ, сохранив контракт событий (`event_id`, `event_type`, `payload`) и семантику at-least-once + идемпотентный потребитель.
