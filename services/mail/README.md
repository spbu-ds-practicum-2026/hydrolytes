# Mail (Mail-1 / Mail-2)

Сервис почтовой логики: отправка, папки, чтение, безвозвратное удаление, приём inbound SMTP, идемпотентность операций, запись outbox-событий и worker межшардовой доставки (lease).

## Запуск

Через корневой `docker-compose.yml`:

```bash
docker compose up --build mail-1 mail-2
```

Локально (пример, нужен Python 3.12 и доступные PostgreSQL/Redis):

```bash
cd services/mail
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export INSTANCE_ID=mail-1
export MAIL_DOMAIN=mail.example
export SHARDS_JSON='[{"name":"shard1","dsn":"postgresql://postgres:postgres@localhost:5433/mail"},{"name":"shard2","dsn":"postgresql://postgres:postgres@localhost:5434/mail"}]'
export BROKER_REDIS_URL=redis://localhost:6379/0
export USERS_FILE=../../config/users.json
uvicorn app.main:app --host 0.0.0.0 --port 8001
```

## Конфигурация (env)

- `INSTANCE_ID` — идентификатор инстанса (`mail-1`/`mail-2`), используется в lease.
- `SHARDS_JSON` — список шардов Mail DB (`name`, `dsn`).
- `BROKER_REDIS_URL` — Redis (broker/outbox transport).
- `USERS_FILE` — JSON со списком пользователей для автосоздания на home-шарде.
- `COORDINATOR_URL` / `STAND_STATE_FILE` — источник карты маршрутов/`migrating`.

## Эндпоинты

- Публичные (проксируются API Gateway): `POST /v1/messages`, `GET /v1/folders/{folder}`, `GET /v1/messages/{id}`, `DELETE /v1/messages/{id}`.
- Внутренний: `POST /internal/v1/inbound` (SMTP Gateway -> Mail).
- `GET /health`.
