# Message Broker

В корневом демо используется RabbitMQ: очередь mail.events, публикация outbox
модульным Mail с подтверждениями; Analytics подтверждает событие после commit.
Событие dedup по event_id. Старый Redis Streams consumer оставлен в Analytics
для совместимости с отдельным стендом (запуск без AMQP_URL).
