# Почтовый сервер (Hydrolytes)

Учебный прототип распределённой почтовой системы: отправка/приём писем, папки «Входящие»/«Отправленные», история доставки, шардирование Mail DB, outbox + брокер событий, два инстанса Mail за API Gateway.

Техническое решение: [`docs/tr.md`](docs/tr.md)  
Контракт API: [`docs/api.md`](docs/api.md) (OpenAPI: [`docs/openapi.yaml`](docs/openapi.yaml))

## Состав сервисов

- `services/web-client` — веб-интерфейс (статический SPA).
- `services/api-gateway` — единая точка входа `/v1/*`, проксирование в Mail/Analytics, индикатор статуса стенда.
- `services/mail` — Mail-1/Mail-2: отправка, чтение, удаление, идемпотентность, SMTP inbound, worker доставки (lease), outbox publisher.
- `services/smtp-gateway` — приём SMTP и передача в Mail (`/internal/v1/inbound`).
- `services/analytics` — потребитель событий брокера, дедупликация по `event_id`, история доставки.
- `services/broker` — в локальном демо используется Redis (Streams) как брокер событий.
- `services/database` — схемы Mail DB и Analytics DB, SQL-функции lease, стенд PostgreSQL.
- `services/coordinator` — координатор стенда (health-check, failover, epoch, карта маршрутов).

## Быстрый локальный запуск (все сервисы)

Требования: Docker + Docker Compose.

```bash
docker compose up --build
```

После запуска:

- Web Client (через API Gateway): http://localhost:8080
- Web Client (nginx-контейнер): http://localhost:3000
- API Gateway: http://localhost:8080/health
- Mail-1: http://localhost:8001/health
- Mail-2: http://localhost:8002/health
- Analytics: http://localhost:8010/health
- SMTP Gateway: localhost:2525
- PostgreSQL shard1: localhost:5433 (db=`mail`, user=`postgres`, pass=`postgres`)
- PostgreSQL shard2: localhost:5434
- PostgreSQL analytics: localhost:5435

Остановка:

```bash
docker compose down
```

С удалением данных:

```bash
docker compose down -v
```

## Тестовые пользователи

Из [`config/users.json`](config/users.json):

| id | email |
|---:|---|
| 1 | alice@mail.example |
| 2 | bob@mail.example |
| 3 | carol@mail.example |
| 4 | dave@mail.example |

В веб-интерфейсе выберите пользователя в правом верхнем углу (заголовок `X-User-Id`).

## Примеры запросов (curl)

Отправка письма (идемпотентно по `Idempotency-Key`):

```bash
curl -i -X POST http://localhost:8080/v1/messages \
  -H 'Content-Type: application/json' \
  -H 'X-User-Id: 1' \
  -H 'Idempotency-Key: demo-key-1' \
  -d '{"to":"bob@mail.example","subject":"Привет","body":"Текст письма"}'
```

Повтор того же запроса (должен вернуть тот же результат, без дубля):

```bash
curl -i -X POST http://localhost:8080/v1/messages \
  -H 'Content-Type: application/json' \
  -H 'X-User-Id: 1' \
  -H 'Idempotency-Key: demo-key-1' \
  -d '{"to":"bob@mail.example","subject":"Привет","body":"Текст письма"}'
```

Список «Отправленных»:

```bash
curl -s http://localhost:8080/v1/folders/sent -H 'X-User-Id: 1'
```

Список «Входящих» получателя:

```bash
curl -s http://localhost:8080/v1/folders/inbox -H 'X-User-Id: 2'
```

Открыть письмо (помечает прочитанным):

```bash
curl -s http://localhost:8080/v1/messages/1 -H 'X-User-Id: 2'
```

Удалить письмо (повторный DELETE возвращает прежний результат):

```bash
curl -i -X DELETE http://localhost:8080/v1/messages/1 -H 'X-User-Id: 2'
curl -i -X DELETE http://localhost:8080/v1/messages/1 -H 'X-User-Id: 2'
```

История доставки:

```bash
curl -s http://localhost:8080/v1/delivery-history -H 'X-User-Id: 1'
```

SMTP-приём (локальная заглушка отправителя) через `swaks`:

```bash
swaks --server localhost --port 2525 \
  --from external@other.example \
  --to alice@mail.example \
  --header 'Subject: Входящее по SMTP' \
  --body 'Тестовое письмо'
```

Если `swaks` не установлен, можно отправить письмо через Python:

```bash
python3 - <<'PY'
import smtplib
from email.message import EmailMessage
msg = EmailMessage()
msg['From'] = 'external@other.example'
msg['To'] = 'alice@mail.example'
msg['Subject'] = 'Входящее по SMTP'
msg['Message-ID'] = '<smtp-demo-1@mail.example>'
msg.set_content('Тестовое письмо')
with smtplib.SMTP('localhost', 2525) as s:
    s.send_message(msg)
print('sent')
PY
```

## Схема размещения (4 устройства, по ТР)

| Устройство | Сервисы |
|---|---|
| 1 | Web Client, API Gateway, `Mail-1` |
| 2 | `Mail-2`, SMTP Gateway, узел БД A (мастер shard1, реплика shard2) |
| 3 | узел БД B (мастер shard2, реплика shard1) |
| 4 | Координатор стенда, Message Broker (Redis), Analytics, Analytics DB |

Локальный `docker-compose.yml` запускает упрощённую демо-схему на одной машине (2 шарда без реплик + брокер/analytics/gateway/mail/smtp/web). Для стенда с репликацией PostgreSQL используйте `services/database/deploy/docker-compose.yml` и координатор из `services/coordinator/`.

## Сценарий итоговой демонстрации

1. **Запуск:** `docker compose up --build`, открыть http://localhost:8080.
2. **Отправка:** пользователь `alice` отправляет письмо `bob@mail.example` — видит статус «принято в доставку», письмо появляется в «Отправленных».
3. **Доставка:** переключиться на `bob` — письмо появляется во «Входящих».
4. **Чтение:** открыть письмо — отображаются заголовки (From/To/Subject/Message-ID) и тело, письмо помечается прочитанным.
5. **Удаление:** удалить письмо — оно исчезает из списка; повторный DELETE через API возвращает прежний результат (`deleted_at`).
6. **История доставки:** у `alice` открыть «История доставки» — видны статусы «принято в доставку» и «доставлено получателю» с временем и признак «зафиксировано в истории доставки».
7. **Идемпотентность:** повторить `POST /v1/messages` с тем же `Idempotency-Key` (см. curl выше) — дубль не создаётся.
8. **SMTP-приём:** отправить письмо на `localhost:2525` — оно появляется во «Входящих» получателя.
9. **Отказ инстанса Mail:** `docker compose stop mail-1` — отправка/чтение продолжают работать через `mail-2` (API Gateway переключается на живой инстанс).
10. **Восстановление брокера:** `docker compose stop redis` (события временно не доходят до Analytics, `updating`), затем `docker compose start redis` — история доставки сходится без дублей.

## Примечания

- Внешняя SMTP-доставка — локальная заглушка (реальная отправка во внешние домены, SPF/DKIM/DMARC вне объёма проекта).
- Координатор (`services/coordinator`) реализует health-check/failover/epoch/карту маршрутов для стенда PostgreSQL с репликацией (см. `services/database/README.md` и `services/coordinator/README.md`).
- Секреты/пароли в демо заданы для локального стенда; в реальном окружении передаются через переменные окружения/secret store.
