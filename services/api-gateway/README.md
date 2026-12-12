# API Gateway

Единая точка входа для Web Client. Проксирует запросы в `Mail-1`/`Mail-2` с переключением на живой инстанс, отдаёт историю доставки из Analytics и карту стенда.

## Запуск

```bash
docker compose up --build api-gateway
```

Локально:

```bash
cd services/api-gateway
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export MAIL_URLS=http://localhost:8001,http://localhost:8002
export ANALYTICS_URL=http://localhost:8010
export COORDINATOR_URL=http://localhost:8090
uvicorn app.main:app --host 0.0.0.0 --port 8080
```

## Конфигурация (env)

- `MAIL_URLS` — список URL инстансов Mail через запятую.
- `ANALYTICS_URL` — URL сервиса Analytics.
- `COORDINATOR_URL` — URL координатора стенда (`/v1/stand/status`).
- `WEB_PUBLIC_DIR` — каталог статических файлов web-client (по умолчанию `/app/public`).
