import os
import uuid

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

app = FastAPI(title="API Gateway")

MAIL_URLS = [u.strip() for u in os.environ.get("MAIL_URLS", "http://mail-1:8000,http://mail-2:8000").split(",") if u.strip()]
ANALYTICS_URL = os.environ.get("ANALYTICS_URL", "http://analytics:8000")
COORDINATOR_URL = os.environ.get("COORDINATOR_URL", "http://coordinator:8090")

_client = httpx.AsyncClient(timeout=10.0, trust_env=False)

def err(code: str, message: str, status: int, retry_after_ms: int | None = None):
    body = {"error": {"code": code, "message": message}}
    if retry_after_ms is not None:
        body["error"]["retry_after_ms"] = retry_after_ms
    return JSONResponse(status_code=status, content=body, headers={"X-Trace-Id": str(uuid.uuid4())})

async def proxy(request: Request, base_urls: list[str], path: str):
    body = await request.body()
    headers = dict(request.headers)
    
    for h in ["host", "content-length", "connection"]:
        headers.pop(h, None)
    headers["X-Trace-Id"] = headers.get("X-Trace-Id") or str(uuid.uuid4())
    params = dict(request.query_params)

    last_exc = None
    for base in base_urls:
        url = base.rstrip("/") + path
        try:
            r = await _client.request(request.method, url, params=params, content=body, headers=headers)
            
            out_headers = {k: v for k, v in r.headers.items() if k.lower() in ("x-trace-id", "content-type")}
            if "x-trace-id" not in {k.lower() for k in out_headers}:
                out_headers["X-Trace-Id"] = headers["X-Trace-Id"]
            return Response(content=r.content, status_code=r.status_code, headers=out_headers, media_type=r.headers.get("content-type"))
        except Exception as e:
            last_exc = e
            continue
    return err("UNAVAILABLE", "Сервис временно недоступен", 503, 5000)

@app.get("/health")
async def health():
    
    for base in MAIL_URLS:
        try:
            r = await _client.get(base.rstrip("/") + "/health", timeout=2.0)
            if r.status_code == 200:
                return {"status": "ok"}
        except Exception:
            continue
    return JSONResponse(status_code=503, content={"status": "degraded"})

@app.api_route("/v1/messages", methods=["POST"])
async def send_message(request: Request):
    return await proxy(request, MAIL_URLS, "/v1/messages")

@app.api_route("/v1/messages/{msg_id}", methods=["GET", "DELETE"])
async def message_by_id(msg_id: int, request: Request):
    return await proxy(request, MAIL_URLS, f"/v1/messages/{msg_id}")

@app.api_route("/v1/folders/{folder}", methods=["GET"])
async def list_folder(folder: str, request: Request):
    return await proxy(request, MAIL_URLS, f"/v1/folders/{folder}")

@app.api_route("/v1/delivery-history", methods=["GET"])
async def delivery_history(request: Request):
    
    body = await request.body()
    headers = dict(request.headers)
    for h in ["host", "content-length", "connection"]:
        headers.pop(h, None)
    headers["X-Trace-Id"] = headers.get("X-Trace-Id") or str(uuid.uuid4())
    params = dict(request.query_params)
    try:
        r = await _client.get(ANALYTICS_URL.rstrip("/") + "/v1/delivery-history", params=params, headers=headers)
        out_headers = {k: v for k, v in r.headers.items() if k.lower() in ("x-trace-id", "content-type")}
        if "x-trace-id" not in {k.lower() for k in out_headers}:
            out_headers["X-Trace-Id"] = headers["X-Trace-Id"]
        return Response(content=r.content, status_code=r.status_code, headers=out_headers, media_type=r.headers.get("content-type"))
    except Exception:
        
        return JSONResponse(status_code=200, content={"items": [], "updating": True}, headers={"X-Trace-Id": headers["X-Trace-Id"]})

@app.get("/v1/stand/status")
async def stand_status():
    
    try:
        r = await _client.get(COORDINATOR_URL.rstrip("/") + "/v1/stand/status", timeout=2.0)
        if r.status_code == 200:
            return Response(content=r.content, status_code=200, media_type="application/json")
    except Exception:
        pass
    
    state_file = os.environ.get("STAND_STATE_FILE", "")
    if state_file and os.path.exists(state_file):
        try:
            import json
            with open(state_file, encoding="utf-8") as f:
                st = json.load(f)
            
            return {"shards": [], "nodes": [], "raw_state": st}
        except Exception:
            pass
    return err("UNAVAILABLE", "Координатор недоступен", 503, 5000)

from fastapi.staticfiles import StaticFiles
import os as _os
_public = _os.environ.get("WEB_PUBLIC_DIR", "/app/public")
if not _os.path.isdir(_public):
    for cand in ["./services/web-client/public", "../web-client/public", "/app/public"]:
        if _os.path.isdir(cand):
            _public = cand
            break
if _os.path.isdir(_public):
    app.mount("/", StaticFiles(directory=_public, html=True), name="static")



if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8081)
