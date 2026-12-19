#!/usr/bin/env python3
"""Перераспределение диапазона при добавлении шарда (ТР, «Перераспределение
данных при изменении кольца»).

Шаги ТР и что делает каждая команда:
    plan     — ШАГ 1: вычислить, чьи ключи переходят на новый шард (ничего не меняет)
    apply    — ШАГИ 2-5: freeze (карта публикует migrating) → ожидание аренд
               → копия (ON CONFLICT DO NOTHING, перезапуск безопасен) →
               сверка (количество + md5-контрольная сумма) → переключение
    finalize — ШАГ 7: удаление источника (не раньше чем через 10 минут
               после переключения — окно отката)

Запуск с машины координатора (обычный PowerShell):
    python migrate.py --config stand.json --plan    --add shard3 --master-port 7433
    python migrate.py --config stand.json --apply   --add shard3 --master-port 7433
    python migrate.py --config stand.json --finalize --add shard3 --master-port 7433

Состояние: файл рядом со stand_state.json (путь --state-file → "<имя>.migration.json").
Координатор читает его и публикует migrating/nodes в GET /v1/stand/status.

Сознательные решения (см. отчёт в чате):
  * epoch на freeze НЕ увеличивается — в этом стенде чётность epoch = роли
    узлов (после failover), инкремент сломал бы effective_roles;
  * mail_user переносится вместе с диапазоном — на него ссылаются FK
    message.owner_id и operation_key.user_id (без него INSERT на новом
    шарде падает по foreign key).
"""

import argparse
import datetime
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "api-gateway"))

from coordinator import effective_roles, pg_bindir  # noqa: E402
from hashring import HashRing                      # noqa: E402

# Колонки и таблицы, которые переносятся (порядок — от родителей к детям).
# identity=True → в таблице есть identity-id; копируем его с OVERRIDING
# SYSTEM VALUE только для mail_user (см. PRESERVE_ID).
TABLES = [
    ("mail_user", True, ["id", "email", "created_at"]),
    ("message", True, ["id", "message_id", "owner_id", "folder", "is_read",
                       "from_addr", "to_addr", "subject", "body",
                       "received_at", "deleted_at"]),
    ("operation_key", False, ["user_id", "key", "result", "created_at"]),
    ("delivery_job", True, ["id", "message_id", "sender_user_id", "recipient_user_id",
                            "status", "locked_by", "lease_until", "attempts",
                            "last_error", "created_at"]),
    ("outbox", True, ["id", "event_id", "event_type", "payload", "published",
                      "created_at"]),
]

# id переносим только у mail_user: он смысловой (1, 2, 3 … — API и демо-сценарии
# оперируют именно им). У message/delivery_job/outbox id — локальная
# последовательность КАЖДОГО шарда; перенос id с OVERRIDING SYSTEM VALUE
# давал коллизию между шардами (id=1 есть и на shard1, и на shard2), а
# `on conflict do nothing` молча отбрасывал конфликтную строку — сверка
# теряла письма/задания. Для этих таблиц id назначает цель (см. copy_table).
PRESERVE_ID = {"mail_user"}

# События outbox, принадлежащие пользователям диапазона:
#   delivered:<message_id>:<recipient_user_id>  → третий сегмент
#   accepted:<message_id>                       → message_id из «Отправленных» movers
OUTBOX_PRED = """(
    (event_id like 'delivered:%' and split_part(event_id, ':', 3) = any({arr}::text[]))
    or (event_id like 'accepted:%' and split_part(event_id, ':', 2) in (
        select message_id from message where owner_id = any({arr})))
)"""


# ---------------------------------------------------------------- утилиты

def psql_exe(cfg: dict) -> str:
    d = cfg.get("pg_bin") or os.environ.get("PGBIN") or pg_bindir()
    return os.path.join(d, "psql.exe" if os.name == "nt" else "psql")


def q(port: int, sql: str, cfg: dict) -> str:
    """Один запрос -tA (tuples only). Ошибка psql — исключение."""
    r = subprocess.run(
        [psql_exe(cfg), "-h", "127.0.0.1", "-p", str(port), "-U", "postgres",
         "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-tA", "-c", sql],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
    )
    if r.returncode != 0:
        raise RuntimeError(f"psql:{port} -> {r.stderr.strip()}\nSQL: {sql[:300]}")
    return r.stdout.strip()


def exec_script(port: int, sql: str, cfg: dict) -> None:
    """Выполнить скрипт через stdin (нет лимита 32K на аргумент Windows)."""
    r = subprocess.run(
        [psql_exe(cfg), "-h", "127.0.0.1", "-p", str(port), "-U", "postgres",
         "-d", "postgres", "-v", "ON_ERROR_STOP=1", "--single-transaction"],
        input=sql, capture_output=True, text=True,
        encoding="utf-8", errors="replace",
    )
    if r.returncode != 0:
        raise RuntimeError(f"psql:{port} -> {r.stderr.strip()}")


def arr(uids) -> str:
    return "ARRAY[" + ",".join(str(int(u)) for u in sorted(uids)) + "]"


def sql_lit(v) -> str:
    if v is None:
        return "NULL"
    if v is True:
        return "TRUE"
    if v is False:
        return "FALSE"
    if isinstance(v, (int, float)):
        return str(v)
    if isinstance(v, (dict, list)):
        v = json.dumps(v, ensure_ascii=False)
    return "'" + str(v).replace("'", "''") + "'"


def now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


# ------------------------------------------------------------ состояние

def migration_path(cfg: dict) -> str:
    if cfg.get("migration_file"):
        return cfg["migration_file"]
    return cfg["state_file"] + ".migration.json"


def load_migration(cfg: dict) -> dict:
    p = migration_path(cfg)
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_migration(cfg: dict, mig: dict) -> None:
    with open(migration_path(cfg), "w", encoding="utf-8") as f:
        json.dump(mig, f, ensure_ascii=False, indent=2)


def load_state(cfg: dict) -> dict:
    p = cfg.get("state_file", "")
    if p and os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    return {}


# --------------------------------------------------------------- план

def collect_users(cfg: dict, state: dict) -> dict:
    """Физическая правда: какие пользователи лежат на каком шарде сейчас
    (читаем с действующего мастера каждого шарда)."""
    users = {}
    for shard in cfg["shards"]:
        epoch = int(state.get(shard["name"], {}).get("epoch", 0))
        m_port, _, _ = effective_roles(shard, epoch)
        out = q(m_port, "select id || '|' || email from mail_user order by id", cfg)
        rows = [ln.split("|", 1) for ln in out.splitlines() if ln]
        users[shard["name"]] = [(int(i), e) for i, e in rows]
    return users


def plan_moves(cfg: dict, users: dict, target: str) -> list:
    """Кого переносим: старый владелец (где физически лежит) != новый шард
    по новому кольцу (старые узлы + target). Ключ — str(user_id), как в ТР.

    Реестр mail_user сеется на КАЖДЫЙ шард (seed-users.ps1), поэтому один
    uid встречается у нескольких шардов: без дедупликации он «переезжал» бы
    по разу с каждого шарда, и сверка (ШАГ 4) сравнивала бы накопленную
    цель с частичным источником — расхождение по построению. from считаем
    по СТАРОМУ кольцу: именно там, по маршрутизации mail, лежат данные.
    """
    old_names = [s["name"] for s in cfg["shards"]]
    if target in old_names:
        raise SystemExit(f"шард {target} уже в конфиге — брать нечего")
    ring_old = HashRing(old_names)      # как роутит mail до миграции
    ring_new = HashRing(old_names)
    ring_new.add_node(target)                       # этап 1: динамическое кольцо
    moves, seen = [], set()
    for shard_name, us in users.items():
        for uid, email in us:
            if uid in seen:
                continue
            seen.add(uid)
            old_home = ring_old.get(str(uid))
            new = ring_new.get(str(uid))
            if new != old_home:
                moves.append({"user_id": uid, "email": email,
                              "from": old_home, "to": new})
    return moves


def print_plan(moves: list, users: dict) -> None:
    # реестр дублируется на всех шардах — «всего» считаем по уникальным uid
    total = len({uid for us in users.values() for uid, _ in us})
    print(f"Всего пользователей: {total}; переезжает: {len(moves)}")
    print(f"{'user_id':>8}  {'email':<32} {'откуда':<8} -> куда")
    for m in moves:
        print(f"{m['user_id']:>8}  {m['email']:<32} {m['from']:<8} -> {m['to']}")
    if not moves:
        print("(переезжать некому — новый шард получит только новых пользователей)")


# ------------------------------------------------------- шаг 2: freeze

def wait_leases(cfg: dict, state: dict, moves: list, timeout: int = 120) -> None:
    """ТР: к началу копирования в диапазоне нет активных аренд
    (задания должны стать pending или done)."""
    deadline = time.time() + timeout
    while True:
        busy = []
        for shard in cfg["shards"]:
            name = shard["name"]
            uids = [m["user_id"] for m in moves if m["from"] == name]
            if not uids:
                continue
            epoch = int(state.get(name, {}).get("epoch", 0))
            m_port, _, _ = effective_roles(shard, epoch)
            n = q(m_port, f"select count(*) from delivery_job "
                          f"where sender_user_id = any({arr(uids)}) "
                          f"and status = 'in_progress'", cfg)
            if n and int(n) > 0:
                busy.append(f"{name}:{n}")
        if not busy:
            print("  активных аренд нет — можно копировать")
            return
        if time.time() > deadline:
            raise SystemExit(f"  аренды не отпустили за {timeout} с ({', '.join(busy)}) — "
                             f"останови Mail/воркеры и повтори")
        print(f"  жду аренды: {', '.join(busy)} ...")
        time.sleep(2)


# ------------------------------------------------------- шаг 3: копия

def fetch_rows(port: int, sql: str, cfg: dict) -> list:
    out = q(port, f"select coalesce(json_agg(t), '[]') from ({sql}) t", cfg)
    return json.loads(out) if out else []


def copy_table(table: str, cols: list,
               src_port: int, dst_port: int, select_sql: str, cfg: dict) -> int:
    rows = fetch_rows(src_port, select_sql, cfg)
    if not rows:
        return 0
    if table in PRESERVE_ID:
        override = "overriding system value "
        use_cols = cols
    else:
        override = ""                           # id не копируем — см. PRESERVE_ID
        use_cols = [c for c in cols if c != "id"]
    col_list = ", ".join(use_cols)
    body = ",\n".join(
        "(" + ", ".join(sql_lit(r.get(c)) for c in use_cols) + ")" for r in rows
    )
    sql = (f"insert into {table} ({col_list}) {override}values\n{body}\n"
           f"on conflict do nothing;")
    exec_script(dst_port, sql, cfg)
    return len(rows)


def purge_target_range(cfg: dict, mig: dict) -> None:
    """Убрать с ЦЕЛИ строки переносимого диапазона перед копированием.

    Для message/delivery_job/outbox id назначает цель, поэтому
    `on conflict do nothing` не защищает от повторов: resume или повторный
    apply продублировал бы уже скопированное. Строки диапазона на цели —
    всегда производная от источника (копия его пересоздаст), чистим их
    перед каждой копией: повтор становится безопасным в любом состоянии.
    """
    moves = mig["moves"]
    target_port = int(mig["target_master_port"])
    uids = sorted({m["user_id"] for m in moves})
    if not uids:
        return
    a = arr(uids)
    sql = "\n".join([
        "delete from outbox where " + OUTBOX_PRED.format(arr=a) + ";",
        f"delete from delivery_job where sender_user_id = any({a});",
        f"delete from operation_key where user_id = any({a});",
        f"delete from message where owner_id = any({a});",
        f"delete from mail_user where id = any({a});",
    ])
    exec_script(target_port, sql, cfg)
    print(f"  цель очищена от строк диапазона ({len(uids)} польз.) — копия будет свежей")


def do_copy(cfg: dict, state: dict, mig: dict) -> None:
    moves = mig["moves"]
    target_port = int(mig["target_master_port"])
    purge_target_range(cfg, mig)
    for shard in cfg["shards"]:
        name = shard["name"]
        uids = [m["user_id"] for m in moves if m["from"] == name]
        if not uids:
            continue
        epoch = int(state.get(name, {}).get("epoch", 0))
        m_port, _, _ = effective_roles(shard, epoch)
        a = arr(uids)
        selects = {
            "mail_user": f"select id, email, created_at from mail_user where id = any({a})",
            "message": f"select {', '.join(TABLES[1][2])} from message where owner_id = any({a})",
            "operation_key": f"select {', '.join(TABLES[2][2])} from operation_key where user_id = any({a})",
            "delivery_job": f"select {', '.join(TABLES[3][2])} from delivery_job where sender_user_id = any({a})",
            "outbox": f"select {', '.join(TABLES[4][2])} from outbox where " + OUTBOX_PRED.format(arr=a),
        }
        print(f"  копия {name}(:{m_port}) -> {mig['target']}(:{target_port}), "
              f"пользователей: {len(uids)}")
        for table, _identity, cols in TABLES:
            n = copy_table(table, cols, m_port, target_port,
                           selects[table], cfg)
            print(f"    {table:<14} строк: {n}")


def bump_target_sequences(cfg: dict, mig: dict) -> None:
    """Выставить последовательности цели в max(id) сразу после копирования.

    mail_user копируется с явными id — sequence не двигается сам; без setval
    первая же новая запись на цели упёрлась бы в duplicate key (PK conflict
    со скопированным id). Для остальных identity-таблиц — страховка
    (вставленные явно строки не всегда двигают sequence до max(id)).
    """
    target_port = int(mig["target_master_port"])
    for table, identity, _cols in TABLES:
        if not identity:
            continue                             # у operation_key нет identity-id
        q(target_port,
          f"select setval(pg_get_serial_sequence('{table}','id'), "
          f"greatest(coalesce((select max(id) from {table}), 1), 1))",
          cfg)
    print("  последовательности цели выставлены в max(id)")


# ------------------------------------------------------- шаг 4: сверка

def _pairs(out: str) -> dict:
    d = {}
    for ln in out.splitlines():
        if not ln:
            continue
        parts = ln.split("|")
        d[int(parts[0])] = tuple(parts[1:])
    return d


def do_verify(cfg: dict, state: dict, mig: dict) -> bool:
    moves = mig["moves"]
    target_port = int(mig["target_master_port"])
    ok = True
    # outbox считаем в агреге (см. ниже): событие живёт на ОДНОЙ шарде,
    # поэтому сумма источников считает каждое ровно один раз.
    all_uids = sorted({m["user_id"] for m in moves})
    a_all = arr(all_uids)
    src_outbox = 0
    for shard in cfg["shards"]:
        name = shard["name"]
        uids = [m["user_id"] for m in moves if m["from"] == name]
        if not uids:
            continue
        epoch = int(state.get(name, {}).get("epoch", 0))
        m_port, _, _ = effective_roles(shard, epoch)
        a = arr(uids)
        checks = [
            ("письма (count+md5)",
             f"select owner_id, count(*) || '|' || "
             f"coalesce(md5(string_agg(message_id, ',' order by message_id)), '') "
             f"from message where owner_id = any({a}) group by owner_id",
             f"select owner_id, count(*) || '|' || "
             f"coalesce(md5(string_agg(message_id, ',' order by message_id)), '') "
             f"from message where owner_id = any({a}) group by owner_id"),
            ("ключи операций",
             f"select user_id, count(*) from operation_key where user_id = any({a}) group by user_id",
             f"select user_id, count(*) from operation_key where user_id = any({a}) group by user_id"),
            ("задания доставки",
             f"select sender_user_id, count(*) from delivery_job where sender_user_id = any({a}) group by sender_user_id",
             f"select sender_user_id, count(*) from delivery_job where sender_user_id = any({a}) group by sender_user_id"),
        ]
        for label, sql_src, sql_dst in checks:
            src = _pairs(q(m_port, sql_src, cfg))
            dst = _pairs(q(target_port, sql_dst, cfg))
            if src == dst:
                print(f"  {name}: {label} — совпало ({sum(int(v[0]) for v in src.values())} шт)")
            else:
                ok = False
                print(f"  {name}: {label} — РАСХОЖДЕНИЕ")
                print(f"    источник: {src}")
                print(f"    цель:     {dst}")
        src_outbox += int(q(m_port,
                            "select count(*) from outbox where "
                            + OUTBOX_PRED.format(arr=a_all), cfg))
    # outbox: поштучное сравнение «своя шарда vs цель» даёт ложное
    # расхождение на кросс-шардовых письмах: accepted-событие живёт у
    # отправителя (shard1), pred матчит его по его строке, а на цели у
    # получателя уже есть inbox-копия с тем же message_id — pred {1,2}
    # срабатывает и там (carol->alice: 16 против 15 при верных данных).
    # Сравниваем сумму по источникам с целью: каждое событие лежит на
    # одном источнике и копируется на цель ровно один раз.
    dst_outbox = int(q(target_port,
                       "select count(*) from outbox where "
                       + OUTBOX_PRED.format(arr=a_all), cfg))
    if src_outbox == dst_outbox:
        print(f"  outbox-события (сумма источников vs цель) — совпало ({src_outbox} шт)")
    else:
        ok = False
        print("  outbox-события (сумма источников vs цель) — РАСХОЖДЕНИЕ")
        print(f"    источник: {src_outbox}")
        print(f"    цель:     {dst_outbox}")
    return ok


# ------------------------------------------- шаг 5 / 7: switch / finalize

def do_switch(mig: dict) -> None:
    mig["status"] = "switched"
    mig["switched_at"] = now_iso()
    print(f"  переключено в {mig['switched_at']}: migrating снят, "
          f"nodes карты включают {mig['target']}")
    print("  ВНИМАНИЕ: сервисы должны добавить узел в кольцо "
          "(ring.add_node / nodes из карты), иначе запись пойдёт на старый шард!")


def do_finalize(cfg: dict, state: dict, mig: dict, force: bool) -> None:
    if mig.get("status") not in ("switched", "done"):
        raise SystemExit(f"сначала apply (статус сейчас: {mig.get('status', 'нет')})")
    if mig.get("status") == "done":
        print("  уже финализировано")
        return
    sw = mig.get("switched_at", "")
    if sw and not force:
        elapsed = (datetime.datetime.now(datetime.timezone.utc)
                   - datetime.datetime.fromisoformat(sw)).total_seconds()
        if elapsed < 600:
            raise SystemExit(f"окно отката ещё не прошло: {int(600 - elapsed)} с "
                             f"из 600 (10 мин). Повтори позже или --force")
    moves = mig["moves"]
    for shard in cfg["shards"]:
        name = shard["name"]
        uids = [m["user_id"] for m in moves if m["from"] == name]
        if not uids:
            continue
        epoch = int(state.get(name, {}).get("epoch", 0))
        m_port, _, _ = effective_roles(shard, epoch)
        a = arr(uids)
        sql = "\n".join([
            "delete from outbox where " + OUTBOX_PRED.format(arr=a) + ";",
            f"delete from delivery_job where sender_user_id = any({a});",
            f"delete from operation_key where user_id = any({a});",
            f"delete from message where owner_id = any({a});",
            f"delete from mail_user where id = any({a});",
        ])
        exec_script(m_port, sql, cfg)
        print(f"  {name}(:{m_port}): источник удалён ({len(uids)} польз.)")
    mig["status"] = "done"
    mig["finalized_at"] = now_iso()
    print("  миграция завершена (status=done)")


# ---------------------------------------------------------------- main

def main() -> int:
    ap = argparse.ArgumentParser(description="Перераспределение диапазона (ТР)")
    ap.add_argument("--config", required=True)
    ap.add_argument("--add", required=True, help="имя нового шарда, напр. shard3")
    ap.add_argument("--master-port", type=int, required=True,
                    help="порт мастера нового шарда, напр. 7433")
    ap.add_argument("--state-file", help="путь к stand_state.json (иначе из config)")
    ap.add_argument("stage", choices=["plan", "apply", "finalize"])
    ap.add_argument("--force", action="store_true",
                    help="finalize: не ждать окно отката 10 минут")
    args = ap.parse_args()

    with open(args.config, encoding="utf-8") as f:
        cfg = json.load(f)
    if args.state_file:
        cfg["state_file"] = args.state_file

    state = load_state(cfg)
    mig = load_migration(cfg)

    if args.stage == "plan":
        users = collect_users(cfg, state)
        moves = plan_moves(cfg, users, args.add)
        print_plan(moves, users)
        if not mig:
            print("\nНичего не записано. Следующий шаг:")
            print(f"  python migrate.py --config {args.config} --add {args.add} "
                  f"--master-port {args.master_port} apply")
        return 0

    if args.stage == "apply":
        if mig.get("status") in ("switched", "done"):
            print(f"уже переключено ({mig['status']}) — нужен только finalize")
            return 0
        if not mig:
            users = collect_users(cfg, state)
            moves = plan_moves(cfg, users, args.add)
            if not moves:
                print_plan(moves, users)
                return 0
            mig = {
                "status": "frozen",
                "target": args.add,
                "target_master_port": args.master_port,
                "created_at": now_iso(),
                "moves": moves,
            }
            save_migration(cfg, mig)
            print(f"ШАГ 2 freeze: migrating опубликован в карте "
                  f"({len(moves)} польз. -> {args.add}), состояние: {migration_path(cfg)}")
        else:
            print(f"resume со статуса {mig['status']}")

        print("ШАГ 6 (подготовка): жду, пока аренды в диапазоне отпустят задания")
        wait_leases(cfg, state, mig["moves"])

        mig["status"] = "copying"
        save_migration(cfg, mig)
        print("ШАГ 3: копия (ON CONFLICT DO NOTHING — повтор безопасен)")
        do_copy(cfg, state, mig)
        bump_target_sequences(cfg, mig)

        mig["status"] = "verifying"
        save_migration(cfg, mig)
        print("ШАГ 4: сверка количеств и md5-контрольных сумм")
        if not do_verify(cfg, state, mig):
            mig["status"] = "cancelled"
            save_migration(cfg, mig)
            print("СВЕРКА НЕ ПРОШЛА: миграция отменена, данные источника не тронуты")
            return 1

        do_switch(mig)
        save_migration(cfg, mig)
        print(f"\nОсталось: через 10 минут — finalize "
              f"(окно отката на случай ошибки сверки)")
        return 0

    if args.stage == "finalize":
        if not mig:
            raise SystemExit("миграция не начиналась")
        do_finalize(cfg, state, mig, args.force)
        save_migration(cfg, mig)
        return 0

    return 0


if __name__ == "__main__":
    sys.exit(main())
