# Analytics

Потребляет события `message.accepted` / `message.delivered` из RabbitMQ (Compose) или Redis Streams (если AMQP_URL не задан), дедуплицирует по `event_id` (таблица `processed_event`) и формирует историю доставки (`delivery_history`).

## Запуск

```bash
docker compose up --build analytics analytics-db rabbitmq
```

Локально:

```bash
cd services/analytics
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export ANALYTICS_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/analytics
export BROKER_REDIS_URL=redis://localhost:6379/0  # отдельный Redis-стенд
uvicorn app.main:app --host 0.0.0.0 --port 8010
```

## Конфигурация (env)

- `ANALYTICS_DATABASE_URL` — DSN Analytics DB.
- `BROKER_REDIS_URL` — Redis broker.
- `BROKER_STREAM` — имя stream (по умолчанию `mail-events`).
- `BROKER_GROUP` / `CONSUMER_NAME` — consumer group.

## Гарантия

Событие считается обработанным только после commit транзакции (`processed_event` + `delivery_history`), ack в брокер отправляется после commit. Повторная доставка того же `event_id` не создаёт дубль.

- `AMQP_URL` и `EVENT_QUEUE` — RabbitMQ и очередь модульного Mail; при заданном AMQP_URL используется RabbitMQ.
- `GET /` возвращает `{"status":"ok"}`, `GET /health` дополнительно сообщает состояние потребителя.
