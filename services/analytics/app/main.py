import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse

app = FastAPI(title="Analytics Service")

DB_DSN = os.environ.get("ANALYTICS_DATABASE_URL", os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@analytics-db:5432/analytics"))
BROKER_REDIS_URL = os.environ.get("BROKER_REDIS_URL", "redis://redis:6379/0")
STREAM = os.environ.get("BROKER_STREAM", "mail-events")
GROUP = os.environ.get("BROKER_GROUP", "analytics")
CONSUMER = os.environ.get("CONSUMER_NAME", os.environ.get("HOSTNAME", "analytics-1"))

_state = {"updating": False, "last_ok": None, "last_error": None}

def now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

def connect():
    return psycopg.connect(DB_DSN, row_factory=dict_row, autocommit=False)

def err(code: str, message: str, status: int, retry_after_ms: int | None = None):
    body = {"error": {"code": code, "message": message}}
    if retry_after_ms is not None:
        body["error"]["retry_after_ms"] = retry_after_ms
    return JSONResponse(status_code=status, content=body, headers={"X-Trace-Id": str(uuid.uuid4())})

def ensure_schema():
    ddl = """
    create table if not exists processed_event (
        event_id    text primary key,
        event_type  text not null,
        payload     jsonb not null,
        result      jsonb,
        received_at timestamptz not null default now()
    );
    create table if not exists delivery_history (
        message_id          text not null,
        sender_user_id      bigint,
        recipient_user_id   bigint,
        subject             text not null default '',
        to_addr             text not null default '',
        accepted_at         timestamptz,
        delivered_at        timestamptz,
        primary key (message_id, recipient_user_id)
    );
    """
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(ddl)
            
            cur.execute("alter table delivery_history add column if not exists subject text not null default ''")
            cur.execute("alter table delivery_history add column if not exists to_addr text not null default ''")
            # ловушка «история замерла после внешнего письма»: init-SQL мог
            # создать колонку NOT NULL, а внешний SMTP-отправитель не имеет
            # локального id — вставка падала. Идемпотентно, чинит существующие БД.
            cur.execute("alter table delivery_history alter column sender_user_id drop not null")
        conn.commit()

def process_event(event_id: str, event_type: str, payload: dict):
    with connect() as conn:
        try:
            with conn.cursor() as cur:
                
                cur.execute("select event_id from processed_event where event_id=%s", (event_id,))
                if cur.fetchone():
                    conn.rollback()
                    return False  

                result = {"applied": True}
                message_id = payload.get("message_id")
                sender_user_id = payload.get("sender_user_id")
                recipient_user_id = payload.get("recipient_user_id")
                subject = payload.get("subject") or ""
                to_addr = payload.get("to") or ""
                accepted_at = payload.get("accepted_at")
                delivered_at = payload.get("delivered_at")

                
                if message_id and recipient_user_id is not None:
                    cur.execute(
                        """
                        insert into delivery_history (message_id, sender_user_id, recipient_user_id, subject, to_addr, accepted_at, delivered_at)
                        values (%s,%s,%s,%s,%s,%s::timestamptz,%s::timestamptz)
                        on conflict (message_id, recipient_user_id) do update set
                          sender_user_id = coalesce(excluded.sender_user_id, delivery_history.sender_user_id),
                          subject = case when excluded.subject <> '' then excluded.subject else delivery_history.subject end,
                          to_addr = case when excluded.to_addr <> '' then excluded.to_addr else delivery_history.to_addr end,
                          accepted_at = coalesce(delivery_history.accepted_at, excluded.accepted_at),
                          delivered_at = coalesce(delivery_history.delivered_at, excluded.delivered_at)
                        """,
                        (message_id, sender_user_id, recipient_user_id, subject, to_addr, accepted_at, delivered_at),
                    )
                result["message_id"] = message_id
                result["event_type"] = event_type

                
                cur.execute(
                    "insert into processed_event (event_id, event_type, payload, result) values (%s,%s,%s::jsonb,%s::jsonb)",
                    (event_id, event_type, json.dumps(payload, ensure_ascii=False), json.dumps(result, ensure_ascii=False)),
                )
            conn.commit()
            return True
        except Exception:
            conn.rollback()
            raise

def redis_consumer_loop():
    import redis
    while True:
        try:
            r = redis.Redis.from_url(BROKER_REDIS_URL, decode_responses=True)
            try:
                r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
            except Exception:
                pass
            _state["updating"] = False
            _state["last_error"] = None
            while True:
                
                resp = r.xreadgroup(GROUP, CONSUMER, streams={STREAM: ">"}, count=20, block=2000)
                if not resp:
                    
                    try:
                        pending = r.xautoclaim(STREAM, GROUP, CONSUMER, min_idle_time=5000, start_id="0-0", count=20)
                        
                        messages = []
                        if pending and len(pending) >= 2:
                            messages = pending[1] or []
                        if messages:
                            resp = [(STREAM, messages)]
                        else:
                            _state["last_ok"] = now_iso()
                            continue
                    except Exception:
                        _state["last_ok"] = now_iso()
                        continue
                for _stream, messages in resp:
                    for msg_id, fields in messages:
                        event_id = fields.get("event_id")
                        event_type = fields.get("event_type")
                        payload_raw = fields.get("payload") or "{}"
                        try:
                            payload = json.loads(payload_raw)
                        except Exception:
                            payload = {"raw": payload_raw}
                        if not event_id:
                            
                            continue
                        
                        process_event(event_id, event_type, payload)
                        r.xack(STREAM, GROUP, msg_id)
                _state["last_ok"] = now_iso()
        except Exception as e:
            _state["updating"] = True
            _state["last_error"] = str(e)
            time.sleep(2.0)

def normalize_amqp_event(payload: dict):
    """Map main Mail service event envelope to Analytics' existing DB contract."""
    event_id = payload.get("eventId") or payload.get("event_id")
    event_type = payload.get("type") or payload.get("event_type")
    data = dict(payload.get("payload") or payload)
    if not event_id or event_type not in {"message.accepted", "message.delivered"}:
        raise ValueError("Unknown event")
    if not data.get("message_id") or data.get("recipient_user_id") is None:
        raise ValueError("Missing message identity")
    if data.get("at"):
        field = "accepted_at" if event_type == "message.accepted" else "delivered_at"
        data.setdefault(field, data["at"])
    return event_id, event_type, data


def rabbit_consumer_loop():
    import pika
    while True:
        connection = None
        try:
            params = pika.URLParameters(os.environ["AMQP_URL"])
            params.socket_timeout = 4
            params.blocked_connection_timeout = 5
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            queue = os.environ.get("EVENT_QUEUE", "mail.events")
            channel.queue_declare(queue=queue, durable=True)
            channel.basic_qos(prefetch_count=1)
            _state.update(updating=False, last_error=None)
            for method, _, body in channel.consume(queue, inactivity_timeout=2):
                if method is None:
                    _state["last_ok"] = now_iso()
                    continue
                try:
                    event = normalize_amqp_event(json.loads(body))
                except (ValueError, TypeError, AttributeError):
                    # Keep malformed events out of the processing retry loop.
                    channel.basic_reject(method.delivery_tag, requeue=False)
                    continue
                # If DB processing fails, close the connection; RabbitMQ requeues
                # unacknowledged messages. ACK only after commit (or a duplicate).
                process_event(*event)
                channel.basic_ack(method.delivery_tag)
                _state["last_ok"] = now_iso()
        except Exception as exc:
            _state.update(updating=True, last_error=str(exc))
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    pass
        time.sleep(2)


def consumer_loop():
    if os.environ.get("AMQP_URL"):
        rabbit_consumer_loop()
    else:
        redis_consumer_loop()


@app.on_event("startup")
def startup():
    ensure_schema()
    t = threading.Thread(target=consumer_loop, daemon=True)
    t.start()

@app.get("/")
def root():
    return {"status": "ok"}

@app.get("/health")
def health():
    return {"status": "ok", "updating": _state["updating"], "last_ok": _state["last_ok"], "last_error": _state["last_error"]}

@app.get("/v1/delivery-history")
def delivery_history(x_user_id: str | None = Header(default=None, alias="X-User-Id")):
    if not x_user_id:
        return err("UNAUTHORIZED", "Нет или неизвестен X-User-Id", 401)
    try:
        user_id = int(x_user_id)
    except ValueError:
        return err("UNAUTHORIZED", "Нет или неизвестен X-User-Id", 401)

    try:
        with connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    select message_id, subject, to_addr, accepted_at, delivered_at
                    from delivery_history
                    where sender_user_id = %s
                    order by coalesce(accepted_at, delivered_at) desc nulls last
                    """,
                    (user_id,),
                )
                rows = cur.fetchall()
            conn.commit()
    except Exception as e:
        
        return JSONResponse(status_code=200, content={"items": [], "updating": True}, headers={"X-Trace-Id": str(uuid.uuid4())})

    items = []
    for row in rows:
        statuses = []
        if row["accepted_at"]:
            statuses.append({
                "code": "accepted",
                "label": "принято в доставку",
                "at": row["accepted_at"].astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
            })
        if row["delivered_at"]:
            statuses.append({
                "code": "delivered",
                "label": "доставлено получателю",
                "at": row["delivered_at"].astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
            })
        if not statuses:
            continue
        items.append({
            "message_id": row["message_id"],
            "subject": row["subject"] or "",
            "to": row["to_addr"] or "",
            "statuses": statuses,
            "recorded_in_history": True,
        })

    return {"items": items, "updating": bool(_state["updating"])}
