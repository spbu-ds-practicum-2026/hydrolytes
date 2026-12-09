-- =====================================================================
-- Аренда заданий: пять функций, которые вызывает worker.
-- Версия 2026-10-31: выровнены с services/mail/worker.py (вариант «а»
-- ревью). Подробности и тесты: services/mail/lease-alignment.md.
--
-- Что изменилось против прежней версии:
--   take_jobs    + p_sender (worker берёт задания по одному отправителю)
--                + учёт отложки: pending берётся, только если
--                  lease_until IS NULL OR <= now() (раньше отложка 2 с
--                  из failure() игнорировалась);
--   heartbeat    + не продлевает протухшую аренду (lease_until > now),
--                возвращает setof bigint — конкретные id, а не счётчик;
--   complete     + проверка живости аренды + сброс last_error;
--   release      + отложка 2 с и last_error='MIGRATING' (как у worker);
--   fail         + политика попыток: attempts >= 5 → 'failed', иначе
--                отложка 2 с; возвращает итоговый статус.
--
-- Владение — сохранённое состояние строки, поэтому перевод в in_progress
-- выполняется в том же UPDATE, что и назначение владельца и срока аренды.
-- =====================================================================

-- Старые сигнатуры убираем: у take_jobs появился 3-й параметр (иначе
-- перегрузка даст неоднозначность вызова), у heartbeat_jobs сменился
-- тип результата (create or replace не меняет тип), у fail_job — тоже.
drop function if exists take_jobs(text, int);
drop function if exists heartbeat_jobs(text, bigint[]);
drop function if exists fail_job(text, bigint, text);

-- 1) Захват пачки заданий. Возвращает строки, которые теперь принадлежат
--    p_owner. p_sender = NULL — любые отправители (интерактивный вызов).
create or replace function take_jobs(p_owner text, p_limit int default 50, p_sender bigint default null)
returns setof delivery_job
language sql
as $$
    update delivery_job
       set status      = 'in_progress',
           locked_by   = p_owner,
           lease_until = clock_timestamp() + interval '10 seconds',
           attempts    = attempts + 1
     where id in (
           select id
             from delivery_job
            where (p_sender is null or sender_user_id = p_sender)
              and (
                   (status = 'pending'
                    and (lease_until is null or lease_until <= clock_timestamp()))
                   or
                   (status = 'in_progress'
                    and lease_until <= clock_timestamp())
              )
            order by created_at, id
            limit p_limit
              for update skip locked
          )
    returning *;
$$;

-- 2) Продление аренды (heartbeat каждые 3 секунды).
--    Возвращает id продлённых заданий. Если какое-то не вернулось —
--    владение потеряно (аренда протухла или задание перехвачено):
--    вызывающий убирает его из своего набора (LostLease).
create or replace function heartbeat_jobs(p_owner text, p_ids bigint[])
returns setof bigint
language sql
as $$
    update delivery_job
       set lease_until = clock_timestamp() + interval '10 seconds'
     where id = any(p_ids)
       and locked_by = p_owner
       and status = 'in_progress'
       and lease_until > clock_timestamp()
    returning id;
$$;

-- 3) Завершение задания. false — значит задание уже не наше (аренда
--    протухла или другая строка), результат фиксировать нельзя
--    (транзакцию нужно откатить).
create or replace function complete_job(p_owner text, p_id bigint)
returns boolean
language plpgsql
as $$
declare
    n int;
begin
    update delivery_job
       set status      = 'done',
           locked_by   = null,
           lease_until = null,
           last_error  = null
     where id = p_id
       and locked_by = p_owner
       and status = 'in_progress'
       and lease_until > clock_timestamp();
    get diagnostics n = row_count;
    return n = 1;
end;
$$;

-- 4) Возврат задания в очередь без расхода попытки.
--    Используется, когда шард получателя ответил MIGRATING (идёт перенос
--    диапазона): это временная ошибка, а не неудачная попытка.
--    Отложка 2 секунды — чтобы не долбить мигрирующий шард вхолостую.
create or replace function release_job(p_owner text, p_id bigint)
returns boolean
language plpgsql
as $$
declare
    n int;
begin
    update delivery_job
       set status      = 'pending',
           locked_by   = null,
           lease_until = clock_timestamp() + interval '2 seconds',
           attempts    = greatest(attempts - 1, 0),
           last_error  = 'MIGRATING'
     where id = p_id
       and locked_by = p_owner
       and status = 'in_progress'
       and lease_until > clock_timestamp();
    get diagnostics n = row_count;
    return n = 1;
end;
$$;

-- 5) Итог неудачной попытки. Политика целиком здесь (единственное место):
--    attempts уже увеличены при take_jobs, поэтому после пятого захвата
--    attempts >= 5 → 'failed'; иначе — отложка 2 с и новая попытка.
--    Возвращает 'failed' | 'pending' | null (null — задание уже не наше).
create or replace function fail_job(p_owner text, p_id bigint, p_error text)
returns text
language plpgsql
as $$
declare
    v_status text;
begin
    update delivery_job
       set status      = case when attempts >= 5 then 'failed' else 'pending' end,
           locked_by   = null,
           lease_until = case when attempts >= 5 then null
                              else clock_timestamp() + interval '2 seconds' end,
           last_error  = p_error
     where id = p_id
       and locked_by = p_owner
       and status = 'in_progress'
       and lease_until > clock_timestamp()
    returning status into v_status;
    return v_status;
end;
$$;
