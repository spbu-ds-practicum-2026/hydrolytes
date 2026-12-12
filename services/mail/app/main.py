import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

app = FastAPI(title="Mail Service")

SHARDS = json.loads(os.environ.get("SHARDS_JSON", "[]"))
COORDINATOR_URL = os.environ.get("COORDINATOR_URL", "")
STAND_STATE_FILE = os.environ.get("STAND_STATE_FILE", "")
INSTANCE_ID = os.environ.get("INSTANCE_ID", os.environ.get("HOSTNAME", "mail-1"))
BROKER_REDIS_URL = os.environ.get("BROKER_REDIS_URL", "redis://redis:6379/0")
DOMAIN = os.environ.get("MAIL_DOMAIN", "mail.example")

import hashlib
from bisect import bisect_right

class HashRing:
    def __init__(self, nodes, vnodes: int = 64):
        if not nodes:
            raise ValueError("at least one node required")
        self.vnodes = vnodes
        points = []
        for node in nodes:
            for i in range(vnodes):
                points.append((self._hash(f"{node}#{i}"), node))
        points.sort()
        self._pts = [p for p, _ in points]
        self._names = [n for _, n in points]

    @staticmethod
    def _hash(s: str) -> int:
        return int(hashlib.md5(s.encode("utf-8")).hexdigest(), 16)

    def get(self, key) -> str:
        h = self._hash(str(key))
        i = bisect_right(self._pts, h)
        if i == len(self._pts):
            i = 0
        return self._names[i]

    def nodes(self):
        return list(dict.fromkeys(self._names))

RING = HashRing([s["name"] for s in SHARDS]) if SHARDS else None
SHARD_BY_NAME = {s["name"]: s for s in SHARDS}

def now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

def err(code: str, message: str, status: int, retry_after_ms: int | None = None):
    body = {"error": {"code": code, "message": message}}
    if retry_after_ms is not None:
        body["error"]["retry_after_ms"] = retry_after_ms
    return JSONResponse(status_code=status, content=body, headers={"X-Trace-Id": str(uuid.uuid4())})

def load_stand_status() -> dict:
    
    if COORDINATOR_URL:
        try:
            import urllib.request
            with urllib.request.urlopen(COORDINATOR_URL.rstrip("/") + "/v1/stand/status", timeout=1.5) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:
            pass
    if STAND_STATE_FILE and os.path.exists(STAND_STATE_FILE):
        try:
            with open(STAND_STATE_FILE, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}

def migrating_for_user(user_id: int) -> dict | None:
    st = load_stand_status()
    for shard in st.get("shards", []):
        mig = shard.get("migrating")
        if not mig:
            continue
        if int(user_id) in [int(x) for x in mig.get("user_ids", [])]:
            return mig
    return None

def shard_degraded_map() -> dict[str, bool]:
    st = load_stand_status()
    out = {}
    for shard in st.get("shards", []):
        out[shard.get("name")] = bool(shard.get("degraded"))
    return out

def shard_for_user(user_id: int) -> dict:
    if not RING:
        raise RuntimeError("SHARDS_JSON is not configured")
    
    st = load_stand_status()
    nodes = st.get("nodes") or RING.nodes()
    ring = HashRing(nodes) if nodes else RING
    name = ring.get(user_id)
    if name not in SHARD_BY_NAME:
        
        name = RING.get(user_id)
    return SHARD_BY_NAME[name]

def connect(shard: dict):
    return psycopg.connect(shard["dsn"], row_factory=dict_row, autocommit=False)

def get_user(conn, user_id: int) -> dict | None:
    with conn.cursor() as cur:
        cur.execute("select id, email from mail_user where id = %s", (user_id,))
        return cur.fetchone()

def ensure_user(conn, user_id: int, email: str | None = None) -> dict:
    u = get_user(conn, user_id)
    if u:
        return u
    if not email:
        email = f"user{user_id}@{DOMAIN}"
    with conn.cursor() as cur:
        cur.execute(
            "insert into mail_user (id, email) values (%s, %s) "
            "on conflict (id) do update set email=excluded.email returning id, email",
            (user_id, email),
        )
        row = cur.fetchone()
    
    with conn.cursor() as cur:
        cur.execute("select setval(pg_get_serial_sequence('mail_user','id'), greatest((select max(id) from mail_user),1))")
    conn.commit()
    return row

def find_user_by_email(conn, email: str) -> dict | None:
    with conn.cursor() as cur:
        cur.execute("select id, email from mail_user where lower(email)=lower(%s)", (email,))
        return cur.fetchone()

def lookup_user_global(email: str) -> dict | None:
    
    for shard in SHARDS:
        try:
            with connect(shard) as conn:
                u = find_user_by_email(conn, email)
                if u:
                    return {"shard": shard["name"], **u}
        except Exception:
            continue
    return None

def lookup_user_by_id_global(user_id: int) -> dict | None:
    
    try:
        shard = shard_for_user(user_id)
        with connect(shard) as conn:
            u = get_user(conn, user_id)
            if u:
                return {"shard": shard["name"], **u}
    except Exception:
        pass
    for shard in SHARDS:
        try:
            with connect(shard) as conn:
                u = get_user(conn, user_id)
                if u:
                    return {"shard": shard["name"], **u}
        except Exception:
            continue
    return None

def ensure_user_on_shard(shard: dict, user_id: int, email: str) -> dict:
    with connect(shard) as conn:
        u = ensure_user(conn, user_id, email)
        conn.commit()
        return u

def require_user_id(x_user_id: str | None) -> int:
    if not x_user_id:
        raise HTTPException(status_code=401, detail={"code": "UNAUTHORIZED", "message": "Missing X-User-Id"})
    try:
        return int(x_user_id)
    except ValueError:
        raise HTTPException(status_code=401, detail={"code": "UNAUTHORIZED", "message": "Invalid X-User-Id"})

@app.exception_handler(HTTPException)
async def http_exc_handler(request: Request, exc: HTTPException):
    detail = exc.detail if isinstance(exc.detail, dict) else {"code": "INTERNAL", "message": str(exc.detail)}
    code = detail.get("code", "INTERNAL")
    status = exc.status_code
    body = {"error": {"code": code, "message": detail.get("message", "error")}}
    if "retry_after_ms" in detail:
        body["error"]["retry_after_ms"] = detail["retry_after_ms"]
    return JSONResponse(status_code=status, content=body, headers={"X-Trace-Id": str(uuid.uuid4())})

@app.get("/health")
def health():
    return {"status": "ok", "instance": INSTANCE_ID}

if not SHARDS:
    dsn = os.environ.get("DATABASE_URL")
    if dsn:
        SHARDS = [{"name": "shard1", "dsn": dsn}]
        SHARD_BY_NAME = {s["name"]: s for s in SHARDS}
        RING = HashRing([s["name"] for s in SHARDS])

def ensure_schema(conn):
    
    pass

def publish_outbox_events():
    """Background publisher: reads unpublished outbox rows and pushes to Redis stream."""
    try:
        import redis
    except Exception:
        return
    r = redis.Redis.from_url(BROKER_REDIS_URL, decode_responses=True)
    stream = os.environ.get("BROKER_STREAM", "mail-events")
    while True:
        try:
            for shard in SHARDS:
                try:
                    with connect(shard) as conn:
                        with conn.cursor() as cur:
                            cur.execute(
                                "select id, event_id, event_type, payload, created_at from outbox "
                                "where published = false order by id limit 50"
                            )
                            rows = cur.fetchall()
                        for row in rows:
                            payload = row["payload"]
                            if isinstance(payload, str):
                                payload = json.loads(payload)
                            msg = {
                                "event_id": row["event_id"],
                                "event_type": row["event_type"],
                                "payload": json.dumps(payload, ensure_ascii=False),
                            }
                            r.xadd(stream, msg)
                            with conn.cursor() as cur:
                                cur.execute("update outbox set published = true where id = %s", (row["id"],))
                            conn.commit()
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    continue
        except Exception:
            pass
        time.sleep(1.0)

def delivery_worker_loop():
    """Worker: takes delivery jobs for local shard owner and delivers to recipient shard."""
    while True:
        did = False
        for shard in SHARDS:
            try:
                did = process_delivery_jobs(shard) or did
            except Exception:
                pass
        if not did:
            time.sleep(1.0)

def process_delivery_jobs(shard: dict) -> bool:
    
    import redis
    processed_any = False
    with connect(shard) as conn:
        with conn.cursor() as cur:
            
            cur.execute("select id from mail_user")
            sender_ids = [r["id"] for r in cur.fetchall()]
        for sid in sender_ids:
            with conn.cursor() as cur:
                cur.execute("select * from take_jobs(%s, %s, %s)", (INSTANCE_ID, 20, sid))
                jobs = cur.fetchall()
            conn.commit()
            for job in jobs:
                processed_any = True
                ok = deliver_one_job(shard, conn, job)
                
        
        
    return processed_any

def deliver_one_job(sender_shard: dict, sender_conn, job: dict) -> bool:
    
    recipient_id = job["recipient_user_id"]
    sender_id = job["sender_user_id"]
    message_id = job["message_id"]
    job_id = job["id"]

    
    try:
        with sender_conn.cursor() as cur:
            cur.execute(
                "select message_id, from_addr, to_addr, subject, body, received_at, owner_id from message "
                "where owner_id=%s and message_id=%s and folder='sent' order by id desc limit 1",
                (sender_id, message_id),
            )
            src = cur.fetchone()
        sender_conn.commit()
    except Exception:
        sender_conn.rollback()
        return False
    if not src:
        
        try:
            with sender_conn.cursor() as cur:
                cur.execute("select complete_job(%s,%s)", (INSTANCE_ID, job_id))
            sender_conn.commit()
        except Exception:
            sender_conn.rollback()
        return False

    
    try:
        rshard = shard_for_user(recipient_id)
    except Exception:
        rshard = sender_shard

    
    mig = migrating_for_user(recipient_id)
    if mig:
        try:
            with sender_conn.cursor() as cur:
                cur.execute("select release_job(%s,%s)", (INSTANCE_ID, job_id))
            sender_conn.commit()
        except Exception:
            sender_conn.rollback()
        return False

    
    try:
        with connect(rshard) as rconn:
            try:
                with rconn.cursor() as cur:
                    
                    cur.execute("select id from mail_user where id=%s", (recipient_id,))
                    if not cur.fetchone():
                        
                        info = lookup_user_by_id_global(recipient_id)
                        email = info["email"] if info else f"user{recipient_id}@{DOMAIN}"
                        cur.execute("insert into mail_user (id,email) values (%s,%s) on conflict (id) do nothing", (recipient_id, email))
                    
                    cur.execute(
                        "insert into message (message_id, owner_id, folder, is_read, from_addr, to_addr, subject, body, received_at) "
                        "values (%s,%s,'inbox',false,%s,%s,%s,%s, coalesce(%s, now())) "
                        "on conflict (owner_id, message_id) do nothing",
                        (message_id, recipient_id, src["from_addr"], src["to_addr"], src["subject"], src["body"], src["received_at"]),
                    )
                    event_id = f"delivered:{message_id}:{recipient_id}"
                    payload = json.dumps({
                        "event_id": event_id,
                        "event_type": "message.delivered",
                        "message_id": message_id,
                        "sender_user_id": sender_id,
                        "recipient_user_id": recipient_id,
                        "subject": src["subject"],
                        "to": src["to_addr"],
                        "delivered_at": now_iso(),
                    }, ensure_ascii=False)
                    cur.execute(
                        "insert into outbox (event_id, event_type, payload) values (%s,%s,%s::jsonb) on conflict (event_id) do nothing",
                        (event_id, "message.delivered", payload),
                    )
                rconn.commit()
            except Exception:
                rconn.rollback()
                raise
    except Exception as e:
        try:
            with sender_conn.cursor() as cur:
                cur.execute("select fail_job(%s,%s,%s)", (INSTANCE_ID, job_id, str(e)[:500]))
            sender_conn.commit()
        except Exception:
            sender_conn.rollback()
        return False

    
    try:
        with sender_conn.cursor() as cur:
            cur.execute("select complete_job(%s,%s)", (INSTANCE_ID, job_id))
            res = cur.fetchone()
        sender_conn.commit()
        ok = False
        if res:
            
            ok = list(res.values())[0] if isinstance(res, dict) else bool(res[0])
        return bool(ok)
    except Exception:
        sender_conn.rollback()
        return False

@app.on_event("startup")
def startup():
    
    users_file = os.environ.get("USERS_FILE", "/app/config/users.json")
    if not os.path.exists(users_file):
        
        alt = os.path.join(os.path.dirname(__file__), "../../../config/users.json")
        if os.path.exists(alt):
            users_file = alt
    if os.path.exists(users_file):
        try:
            with open(users_file, encoding="utf-8") as f:
                users = json.load(f)
            for u in users:
                uid = int(u["id"])
                email = u["email"]
                try:
                    shard = shard_for_user(uid)
                    ensure_user_on_shard(shard, uid, email)
                except Exception:
                    pass
        except Exception:
            pass

    t = threading.Thread(target=publish_outbox_events, daemon=True)
    t.start()
    t2 = threading.Thread(target=delivery_worker_loop, daemon=True)
    t2.start()

def validate_send_body(body: dict):
    to = (body.get("to") or "").strip()
    subject = body.get("subject") or ""
    text = body.get("body") or ""
    if not to:
        return "Поле 'to' обязательно"
    if not to.lower().endswith("@" + DOMAIN):
        return f"Адрес получателя должен быть в домене {DOMAIN}"
    if not isinstance(text, str) or not text.strip():
        return "Тело письма не должно быть пустым"
    if len(text.encode("utf-8")) > 1024 * 1024:
        return "Тело письма превышает 1 МБ"
    if not isinstance(subject, str):
        return "subject должен быть строкой"
    return None

@app.post("/v1/messages")
def send_message(payload: dict, x_user_id: str | None = Header(default=None, alias="X-User-Id"), idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    user_id = require_user_id(x_user_id)
    if not idempotency_key:
        return err("VALIDATION", "Заголовок Idempotency-Key обязателен", 400)

    v = validate_send_body(payload)
    if v:
        return err("VALIDATION", v, 400)

    if migrating_for_user(user_id):
        return err("MIGRATING", "Раздел обновляется, повторите через несколько секунд", 503, 2000)

    to_addr = payload["to"].strip()
    subject = payload.get("subject") or ""
    body = payload.get("body") or ""

    
    sender_info = lookup_user_by_id_global(user_id)
    if not sender_info:
        
        try:
            shard = shard_for_user(user_id)
            with connect(shard) as conn:
                u = ensure_user(conn, user_id)
                conn.commit()
                sender_info = {"shard": shard["name"], **u}
        except Exception:
            return err("UNAUTHORIZED", "Пользователь не найден", 401)

    recipient = lookup_user_global(to_addr)
    if not recipient:
        return err("VALIDATION", "Получатель не найден", 400)

    sender_shard = SHARD_BY_NAME[sender_info["shard"]]
    try:
        with connect(sender_shard) as conn:
            try:
                with conn.cursor() as cur:
                    
                    cur.execute("select result from operation_key where user_id=%s and key=%s", (user_id, idempotency_key))
                    row = cur.fetchone()
                    if row and row.get("result"):
                        res = row["result"]
                        if isinstance(res, str):
                            res = json.loads(res)
                        conn.rollback()
                        return JSONResponse(status_code=200, content=res, headers={"X-Trace-Id": str(uuid.uuid4())})

                    message_id = f"<{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}.{uuid.uuid4().hex[:12]}@{DOMAIN}>"
                    accepted_at = now_iso()
                    
                    cur.execute(
                        "insert into message (message_id, owner_id, folder, is_read, from_addr, to_addr, subject, body, received_at) "
                        "values (%s,%s,'sent',true,%s,%s,%s,%s,%s::timestamptz) returning id",
                        (message_id, user_id, sender_info["email"], to_addr, subject, body, accepted_at),
                    )
                    msg_row = cur.fetchone()
                    
                    cur.execute(
                        "insert into delivery_job (message_id, sender_user_id, recipient_user_id, status) "
                        "values (%s,%s,%s,'pending')",
                        (message_id, user_id, recipient["id"]),
                    )
                    
                    event_id = f"accepted:{message_id}"
                    event_payload = {
                        "event_id": event_id,
                        "event_type": "message.accepted",
                        "message_id": message_id,
                        "sender_user_id": user_id,
                        "recipient_user_id": recipient["id"],
                        "subject": subject,
                        "to": to_addr,
                        "accepted_at": accepted_at,
                    }
                    cur.execute(
                        "insert into outbox (event_id, event_type, payload) values (%s,%s,%s::jsonb) on conflict (event_id) do nothing",
                        (event_id, "message.accepted", json.dumps(event_payload, ensure_ascii=False)),
                    )
                    result = {
                        "message_id": message_id,
                        "status": "accepted",
                        "operation_key": idempotency_key,
                        "accepted_at": accepted_at,
                    }
                    cur.execute(
                        "insert into operation_key (user_id, key, result) values (%s,%s,%s::jsonb)",
                        (user_id, idempotency_key, json.dumps(result, ensure_ascii=False)),
                    )
                conn.commit()
                return JSONResponse(status_code=202, content=result, headers={"X-Trace-Id": str(uuid.uuid4())})
            except Exception:
                conn.rollback()
                raise
    except psycopg.OperationalError:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)
    except Exception as e:
        return err("INTERNAL", f"Внутренняя ошибка: {e}", 500)

@app.get("/v1/folders/{folder}")
def list_folder(folder: str, limit: int = 50, before: str | None = None, x_user_id: str | None = Header(default=None, alias="X-User-Id")):
    user_id = require_user_id(x_user_id)
    if folder not in ("inbox", "sent"):
        return err("NOT_FOUND", "Папка не найдена", 404)
    limit = max(1, min(limit, 200))

    try:
        shard = shard_for_user(user_id)
    except Exception:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)

    try:
        with connect(shard) as conn:
            with conn.cursor() as cur:
                
                cur.execute("select id from mail_user where id=%s", (user_id,))
                if not cur.fetchone():
                    return {"folder": folder, "count": 0, "messages": [], "next_before": None}
                params = [user_id, folder]
                where = "owner_id=%s and folder=%s and deleted_at is null"
                if before:
                    where += " and received_at < %s::timestamptz"
                    params.append(before)
                params.append(limit + 1)
                cur.execute(
                    f"select id, message_id, from_addr, to_addr, subject, is_read, received_at "
                    f"from message where {where} order by received_at desc, id desc limit %s",
                    params,
                )
                rows = cur.fetchall()
                next_before = None
                if len(rows) > limit:
                    rows = rows[:limit]
                    next_before = rows[-1]["received_at"].astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
                
                cur.execute("select count(*) as c from message where owner_id=%s and folder=%s and deleted_at is null", (user_id, folder))
                total = cur.fetchone()["c"]
            conn.commit()
        items = []
        for r in rows:
            items.append({
                "id": r["id"],
                "message_id": r["message_id"],
                "from": r["from_addr"],
                "to": r["to_addr"],
                "subject": r["subject"],
                "is_read": r["is_read"],
                "received_at": r["received_at"].astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
            })
        return {"folder": folder, "count": total, "messages": items, "next_before": next_before}
    except psycopg.OperationalError:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)
    except Exception as e:
        return err("INTERNAL", f"Внутренняя ошибка: {e}", 500)

@app.get("/v1/messages/{msg_id}")
def get_message(msg_id: int, x_user_id: str | None = Header(default=None, alias="X-User-Id")):
    user_id = require_user_id(x_user_id)
    if migrating_for_user(user_id):
        return err("MIGRATING", "Раздел обновляется, повторите через несколько секунд", 503, 2000)
    try:
        shard = shard_for_user(user_id)
    except Exception:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)
    try:
        with connect(shard) as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "select id, message_id, from_addr, to_addr, subject, body, is_read, received_at, deleted_at "
                        "from message where id=%s and owner_id=%s",
                        (msg_id, user_id),
                    )
                    row = cur.fetchone()
                    if not row or row["deleted_at"] is not None:
                        conn.rollback()
                        return err("NOT_FOUND", "Письмо не найдено", 404)
                    if not row["is_read"]:
                        cur.execute("update message set is_read=true where id=%s and owner_id=%s", (msg_id, user_id))
                        row["is_read"] = True
                conn.commit()
                return {
                    "id": row["id"],
                    "message_id": row["message_id"],
                    "from": row["from_addr"],
                    "to": row["to_addr"],
                    "subject": row["subject"],
                    "body": row["body"],
                    "is_read": row["is_read"],
                    "received_at": row["received_at"].astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
                }
            except Exception:
                conn.rollback()
                raise
    except psycopg.OperationalError:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)
    except Exception as e:
        return err("INTERNAL", f"Внутренняя ошибка: {e}", 500)

@app.delete("/v1/messages/{msg_id}")
def delete_message(msg_id: int, x_user_id: str | None = Header(default=None, alias="X-User-Id")):
    user_id = require_user_id(x_user_id)
    if migrating_for_user(user_id):
        return err("MIGRATING", "Раздел обновляется, повторите через несколько секунд", 503, 2000)
    try:
        shard = shard_for_user(user_id)
    except Exception:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)
    try:
        with connect(shard) as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "select id, deleted_at from message where id=%s and owner_id=%s",
                        (msg_id, user_id),
                    )
                    row = cur.fetchone()
                    if not row:
                        conn.rollback()
                        return err("NOT_FOUND", "Письмо не найдено", 404)
                    if row["deleted_at"] is not None:
                        conn.rollback()
                        deleted_at = row["deleted_at"].astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
                        return {"id": msg_id, "status": "deleted", "deleted_at": deleted_at}
                    cur.execute(
                        "update message set deleted_at = now() where id=%s and owner_id=%s and deleted_at is null returning deleted_at",
                        (msg_id, user_id),
                    )
                    res = cur.fetchone()
                conn.commit()
                deleted_at = res["deleted_at"].astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
                return {"id": msg_id, "status": "deleted", "deleted_at": deleted_at}
            except Exception:
                conn.rollback()
                raise
    except psycopg.OperationalError:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)
    except Exception as e:
        return err("INTERNAL", f"Внутренняя ошибка: {e}", 500)

@app.post("/internal/v1/inbound")
def inbound(payload: dict):
    from_addr = (payload.get("from") or "").strip()
    to_addr = (payload.get("to") or "").strip()
    subject = payload.get("subject") or ""
    body = payload.get("body") or ""
    message_id = (payload.get("message_id") or "").strip()
    raw_size = payload.get("raw_size")

    if not to_addr or not from_addr:
        return err("VALIDATION", "Поля from и to обязательны", 400)
    if not to_addr.lower().endswith("@" + DOMAIN):
        return err("VALIDATION", f"Получатель должен быть в домене {DOMAIN}", 400)
    if not isinstance(body, str) or len(body.encode("utf-8")) > 1024 * 1024:
        return err("VALIDATION", "Некорректное тело письма", 400)
    if raw_size is not None:
        try:
            if int(raw_size) > 2 * 1024 * 1024:
                return err("VALIDATION", "Сообщение слишком большое", 400)
        except Exception:
            return err("VALIDATION", "raw_size должен быть числом", 400)

    recipient = lookup_user_global(to_addr)
    if not recipient:
        return err("VALIDATION", "Получатель не найден", 400)

    
    if not message_id:
        fp = hashlib.md5(f"{from_addr}|{to_addr}|{subject}|{body}".encode("utf-8")).hexdigest()
        message_id = f"<fp-{fp}@{DOMAIN}>"

    rshard = SHARD_BY_NAME[recipient["shard"]]
    try:
        with connect(rshard) as conn:
            try:
                with conn.cursor() as cur:
                    
                    cur.execute(
                        "select id from message where owner_id=%s and message_id=%s",
                        (recipient["id"], message_id),
                    )
                    if cur.fetchone():
                        conn.rollback()
                        return JSONResponse(status_code=409, content={"status": "duplicate", "message_id": message_id})

                    cur.execute(
                        "insert into message (message_id, owner_id, folder, is_read, from_addr, to_addr, subject, body, received_at) "
                        "values (%s,%s,'inbox',false,%s,%s,%s,%s,now()) returning id",
                        (message_id, recipient["id"], from_addr, to_addr, subject, body),
                    )
                    
                    event_id = f"accepted:{message_id}:{recipient['id']}"
                    payload = {
                        "event_id": event_id,
                        "event_type": "message.accepted",
                        "message_id": message_id,
                        "sender_user_id": None,
                        "recipient_user_id": recipient["id"],
                        "subject": subject,
                        "to": to_addr,
                        "accepted_at": now_iso(),
                    }
                    cur.execute(
                        "insert into outbox (event_id, event_type, payload) values (%s,%s,%s::jsonb) on conflict (event_id) do nothing",
                        (event_id, "message.accepted", json.dumps(payload, ensure_ascii=False)),
                    )
                conn.commit()
                return {"status": "stored", "message_id": message_id}
            except psycopg.errors.UniqueViolation:
                conn.rollback()
                return JSONResponse(status_code=409, content={"status": "duplicate", "message_id": message_id})
            except Exception:
                conn.rollback()
                raise
    except psycopg.OperationalError:
        return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)
    except Exception as e:
        return err("INTERNAL", f"Внутренняя ошибка: {e}", 500)
