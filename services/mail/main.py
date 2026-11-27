import json
import uuid
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel
from db import init_pools, pool
from hashing import Ring

ring = Ring({"shard1": 1, "shard2": 1})
app = FastAPI(title="Mail Core API")

@app.on_event("startup")
async def startup():
    await init_pools()

class SendReq(BaseModel):
    recipient: str
    subject: str = ""
    body: str = ""

async def find_user(email: str):
    for shard in ("shard1", "shard2"):
        async with pool(shard).acquire() as conn:
            row = await conn.fetchrow("SELECT user_id FROM users WHERE email=$1", email)
            if row: return shard, row["user_id"]
    return None, None

#Отправка
@app.post("/messages")
async def send_message(req: SendReq, x_user_id: str = Header(...), x_operation_key: str = Header(...)):
    src_uid = uuid.UUID(x_user_id)
    src_shard = ring.shard_for(x_user_id)
    dst_shard, dst_uid = await find_user(req.recipient)
    if not dst_uid: raise HTTPException(404, "Recipient not found")

    async with pool(src_shard).acquire() as conn:
        async with conn.transaction():
            # Проверка ключа операции (идемпотентность)
            existing = await conn.fetchrow(
                "SELECT result_json FROM operation_keys WHERE user_id=$1 AND operation_key=$2",
                src_uid, x_operation_key)
            if existing:
                res = json.loads(existing["result_json"])
                return {"status": "duplicate", "id": res["id"], "message_id": res["message_id"]}

            mid = f"<{uuid.uuid4()}@mail.example>"
            # Запись в отправленные
            row = await conn.fetchrow(
                "INSERT INTO messages(message_id,user_id,folder,sender,recipient,subject,body) VALUES($1,$2,'sent',$3,$4,$5,$6) RETURNING id",
                mid, src_uid, x_user_id, req.recipient, req.subject, req.body)
            
            # Сохранение ключа операции
            await conn.execute(
                "INSERT INTO operation_keys(user_id,operation_key,result_json) VALUES($1,$2,$3)",
                src_uid, x_operation_key, json.dumps({"id": str(row["id"]), "message_id": mid}))

    # Запись во входящие получателя
    async with pool(dst_shard).acquire() as conn:
        await conn.execute(
            "INSERT INTO messages(message_id,user_id,folder,sender,recipient,subject,body) VALUES($1,$2,'inbox',$3,$4,$5,$6) ON CONFLICT DO NOTHING",
            mid, dst_uid, x_user_id, req.recipient, req.subject, req.body)
            
    return {"status": "accepted", "id": str(row["id"]), "message_id": mid}

#Папки
@app.get("/folders/{f}")
async def list_folder(f: str, x_user_id: str = Header(...)):
    if f not in ("inbox", "sent"):
        raise HTTPException(400, "Folder must be 'inbox' or 'sent'")
    uid = uuid.UUID(x_user_id)
    shard = ring.shard_for(x_user_id)
    async with pool(shard).acquire() as conn:
        rows = await conn.fetch("SELECT id, sender, subject, is_read, created_at FROM messages WHERE user_id=$1 AND folder=$2 ORDER BY created_at DESC", uid, f)
    return rows

#Чтение
@app.get("/messages/{id}")
async def get_message(id: str, x_user_id: str = Header(...)):
    uid = uuid.UUID(x_user_id)
    shard = ring.shard_for(x_user_id)
    async with pool(shard).acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM messages WHERE id=$1 AND user_id=$2", uuid.UUID(id), uid)
        if not row: raise HTTPException(404, "Message not found")
        if not row["is_read"]:
            await conn.execute("UPDATE messages SET is_read=true WHERE id=$1", uuid.UUID(id))
            row = await conn.fetchrow("SELECT * FROM messages WHERE id=$1", uuid.UUID(id))
    return row

#Удаление
@app.delete("/messages/{id}")
async def delete_message(id: str, x_user_id: str = Header(...)):
    uid = uuid.UUID(x_user_id)
    shard = ring.shard_for(x_user_id)
    async with pool(shard).acquire() as conn:
        await conn.execute("DELETE FROM messages WHERE id=$1 AND user_id=$2", uuid.UUID(id), uid)
    return {"status": "deleted", "id": id}