# Hydrolytes — распределённый почтовый сервер

Mail обслуживает входящие и отправленные письма, межшардовую доставку и операции с ключами идемпотентности. API Gateway проксирует запросы Web Client к двум экземплярам Mail и Analytics. SMTP Gateway передаёт входящую почту в Mail; координатор публикует карту шардов.

## Запуск демо в Docker Compose

Из корня репозитория, в котором уже есть модульный сервис Mail из main, SQL-схема
из services/database и config/users.json:

```bash
docker compose config
docker compose up --build -d
docker compose ps
python tests/smoke/test_stand.py
```

Открыть http://localhost:8081 (API Gateway со статикой) или http://localhost:3000 (Nginx).

| Сервис | Порт хоста | Адрес в Docker |
|---|---:|---|
| Web Client | 3000 | web-client:80 |
| API Gateway | 8081 | api-gateway:8081 |
| Mail-1 | 8001 | mail-1:8000 |
| Mail-2 | 8002 | mail-2:8000 |
| Analytics | 8010 | analytics:8000 |
| Coordinator | 8090 | coordinator:8090 |
| SMTP Gateway | 2525 | smtp-gateway:2525 |
| Шард 1 | 7432 | shard1:5432 |
| Шард 2 | 6432 | shard2:5432 |
| Analytics DB | 5435 | analytics-db:5432 |
| RabbitMQ | — | rabbitmq:5672 |

Compose — отдельный демонстрационный мир, не использующий каталоги и порты
реплик хост-стенда из services/database/deploy. Внутри Compose используются
DNS-имена контейнеров, PostgreSQL слушает 5432 на обоих шардах. На хосте
публикуются 7432 и 6432; если эти порты заняты хост-стендом, сначала освободите
их либо измените только левую часть соответствующих port mappings.
`SHARDS_JSON` содержит внутренние адреса, а модульный Mail получает
динамическую карту через `ROUTE_SOURCE`.
В данном демо два самостоятельных мастера без реплик: координатор отдаёт
epoch=0, degraded=true (локальный commit), проверяет доступность мастеров,
но не выполняет автоматический promote. Полноценный failover остаётся
отдельной функцией хост-стенда. Все опубликованные порты ограничены localhost.

Базы инициализируются при первом создании volumes. Повторный запуск сохраняет данные.
Новые пользователи из изменённого config/users.json требуют отдельного повторного
сидирования уже существующих баз; не удаляйте volumes с нужными данными.
Учётные данные Compose предназначены только для локальной разработки.

## Пользователи

Выбор пользователя в UI передаёт `X-User-Id`; это демонстрационный вход,
а не полноценная аутентификация с паролем. Источник реестра — config/users.json.

| ID | Email |
|---:|---|
| 1 | alice@mail.example |
| 2 | bob@mail.example |
| 3 | carol@mail.example |
| 15 | dave@mail.example |
| 30 | erin@mail.example |

## Быстрая проверка

- GET / на API Gateway и web-client возвращает HTML;
- GET /health на Gateway проверяет Mail;
- GET / на Analytics возвращает {"status":"ok"};
- GET /v1/stand/status возвращает карту координатора;
- после выбора пользователя доступны папки, чтение и отправка письма;
- повтор отправки с тем же Idempotency-Key не дублирует письмо.

`tests/smoke/test_stand.py` запускается после поднятия Compose; проверяет
также межшардовую доставку, историю Analytics и идемпотентность.
Скрипт создаёт тестовое письмо с уникальной темой. Тест JS отдельно:
`node tests/smoke/test_users.js`.

Остановка без удаления данных:

```bash
docker compose down
```
