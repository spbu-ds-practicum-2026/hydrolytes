# SMTP Gateway

Принимает SMTP-сообщения (локальная заглушка внешнего отправителя) и передаёт их в Mail через `POST /internal/v1/inbound`.

## Запуск

```bash
docker compose up --build smtp-gateway
```

Локально:

```bash
cd services/smtp-gateway
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export MAIL_URLS=http://localhost:8001,http://localhost:8002
export SMTP_HOST=0.0.0.0
export SMTP_PORT=2525
python -u app/main.py
```

## Поведение

- `200/409` от Mail -> SMTP `250 OK` (дубль по Message-ID не ошибка).
- `400` от Mail -> SMTP `550`.
- недоступность Mail -> SMTP `451 Try again later` (письмо не подтверждается как принято).
