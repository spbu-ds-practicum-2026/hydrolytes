import logging
import os
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from fastapi import FastAPI, Request, Header, Query
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException
from .core import MailError
from .service import Mail

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
log = logging.getLogger(__name__)


def create_app(mail=None, backgrounds=False):
    mail = mail or Mail()
    @asynccontextmanager
    async def lifespan(app):
        stop = threading.Event()
        threads = []
        if backgrounds:
            from .worker import Worker
            from .outbox import Relay
            for item in (Worker(mail), Relay(mail)):
                t = threading.Thread(target=item.run, args=(stop,), daemon=True)
                t.start(); threads.append(t)
        yield
        stop.set()
        for t in threads:
            t.join(timeout=3)
    app = FastAPI(title='Mail', lifespan=lifespan)

    @app.middleware('http')
    async def trace(request, call_next):
        trace_id = request.headers.get('X-Trace-Id') or str(uuid.uuid4())
        try:
            response = await call_next(request)
        except Exception:
            log.exception('trace_id=%s', trace_id)
            error = MailError('INTERNAL')
            response = JSONResponse(error.payload(),status_code=500)
        response.headers['X-Trace-Id'] = trace_id
        return response

    @app.exception_handler(MailError)
    async def mail_error(request, exc):
        return JSONResponse(exc.payload(),status_code=exc.status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request,exc):
        e = MailError('VALIDATION'); return JSONResponse(e.payload(),status_code=400)

    @app.exception_handler(HTTPException)
    async def http_error(request,exc):
        e = MailError('NOT_FOUND' if exc.status_code==404 else 'VALIDATION')
        return JSONResponse(e.payload(),status_code=e.status)

    @app.get('/health')
    def health():
        return {'status':'ok'}

    @app.post('/v1/messages')
    def send(data: dict, x_user_id: str | None = Header(None), idempotency_key: str | None = Header(None)):
        status, result = mail.send(mail.user(x_user_id),idempotency_key,data)
        return JSONResponse(result,status_code=status)

    @app.get('/v1/folders/{folder}')
    def folder(folder: str, limit: int = Query(50), before: datetime | None = Query(None), x_user_id: str | None = Header(None)):
        if before is not None and before.tzinfo is None:
            raise MailError('VALIDATION','Курсор должен содержать часовой пояс')
        return mail.folder(mail.user(x_user_id),folder,limit,before)

    @app.get('/v1/messages/{id}')
    def read(id: int, x_user_id: str | None = Header(None)):
        return mail.open(mail.user(x_user_id),id)

    @app.delete('/v1/messages/{id}')
    def delete(id: int, x_user_id: str | None = Header(None)):
        return mail.delete(mail.user(x_user_id),id)

    @app.post('/internal/v1/inbound')
    def inbound(data: dict):
        status,result = mail.inbound(data)
        return JSONResponse(result,status_code=status)

    return app

app = create_app(backgrounds=os.getenv('BACKGROUND_WORKERS','1') == '1')
