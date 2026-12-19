-- =====================================================================
-- Шаг 2: письмо самому себе (self-send).
--
-- Старое ограничение unique (owner_id, message_id) не учитывало папку:
-- при отправке письма самому себе (bob -> bob) inbox-копия конфликтовала
-- с уже вставленной sent-копией, ON CONFLICT DO NOTHING молча её
-- пропускал — письмо не появлялось во «Входящих», событие delivered
-- не эмитилось (история доставки тоже оставалась неполной).
--
-- Новая уникальность — в пределах ящика И папки. Дедуп повторной
-- доставки (воркер после истечения аренды, повторный inbound) сохраняется:
-- повтор той же строки (owner_id, message_id, inbox) по-прежнему
-- конфликтует и не создаёт второй копии.
--
-- Свежие стенды получают ограничение из schema.sql; этот файл — для
-- уже существующих БД. Запуск на МАСТЕРЕ каждого шарда:
--   psql -h localhost -p 5433 -U postgres -f migrations/0002_message_unique_per_folder.sql
--   psql -h localhost -p 6433 -U postgres -f migrations/0002_message_unique_per_folder.sql
-- Реплики накатывать не нужно — схема доедет через репликацию.
-- =====================================================================

begin;

alter table message drop constraint if exists message_owner_id_message_id_key;
alter table message drop constraint if exists message_owner_id_message_id_folder_key;
alter table message add constraint message_owner_id_message_id_folder_key
    unique (owner_id, message_id, folder);

commit;
