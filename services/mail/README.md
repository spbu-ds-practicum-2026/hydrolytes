# Mail

Модульная реализация из main: api.py, core.py, service.py, worker.py, routing.py,
hashring.py, outbox.py и admin.py. Монолит app/main.py не используется.

Сборка из корня (после восстановления пакета main):

```bash
docker compose up --build -d mail-1 mail-2
```

В контейнере запускается `uvicorn services.mail.api:app --host 0.0.0.0 --port 8000`.
API с хоста доступен на 8001 и 8002. Worker и Outbox Relay запускаются вместе
с API (BACKGROUND_WORKERS=1).

Переменные: ROUTE_SOURCE (полный URL карты), DB_DSN_BASE (параметры подключения),
USERS_FILE (реестр), MAIL_INSTANCE, BACKGROUND_WORKERS, AMQP_URL, EVENT_QUEUE.
См. корневой README. Для отдельного хост-стенда задайте его собственные адреса.
