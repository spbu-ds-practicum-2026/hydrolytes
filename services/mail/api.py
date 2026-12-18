from __future__ import annotations

import logging
import os
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, Header, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from .core import MailError
from .service import Mail
# python -m uvicorn services.mail.api:app --host 127.0.0.1 --port 8082
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger(__name__)


def create_app(mail: Mail | None = None, backgrounds: bool = False) -> FastAPI:
    mail = mail or Mail()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        stop = threading.Event()
        threads = []
        if backgrounds:
            from .outbox import Relay
            from .worker import Worker

            for worker in (Worker(mail), Relay(mail)):
                thread = threading.Thread(
                    target=worker.run,
                    args=(stop,),
                    daemon=True,
                    name=worker.__class__.__name__,
                )
                thread.start()
                threads.append(thread)
        yield
        stop.set()
        for thread in threads:
            thread.join(timeout=5)

    app = FastAPI(title="Mail", lifespan=lifespan)

    @app.middleware("http")
    async def trace(request: Request, call_next):
        trace_id = request.headers.get("X-Trace-Id") or str(uuid.uuid4())
        try:
            response = await call_next(request)
        except Exception:
            log.exception("trace_id=%s", trace_id)
            error = MailError("INTERNAL")
            response = JSONResponse(error.payload(), status_code=error.status)
        response.headers["X-Trace-Id"] = trace_id
        return response

    @app.exception_handler(MailError)
    async def mail_error(request: Request, exc: MailError):
        return JSONResponse(exc.payload(), status_code=exc.status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError):
        error = MailError("VALIDATION")
        return JSONResponse(error.payload(), status_code=error.status)

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException):
        error = MailError("NOT_FOUND" if exc.status_code == 404 else "VALIDATION")
        return JSONResponse(error.payload(), status_code=error.status)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.post("/v1/messages")
    def send(
        data: dict,
        x_user_id: Optional[str] = Header(None),
        idempotency_key: Optional[str] = Header(None),
    ):
        status, result = mail.send(mail.user(x_user_id), idempotency_key, data)
        return JSONResponse(result, status_code=status)

    @app.get("/v1/folders/{folder}")
    def folder(
        folder: str,
        limit: int = Query(50),
        before: Optional[datetime] = Query(None),
        x_user_id: Optional[str] = Header(None),
    ):
        if before is not None and before.tzinfo is None:
            raise MailError("VALIDATION", "Курсор должен содержать часовой пояс")
        return mail.folder(mail.user(x_user_id), folder, limit, before)

    @app.get("/v1/messages/{message_id}")
    def read(message_id: int, x_user_id: Optional[str] = Header(None)):
        return mail.open(mail.user(x_user_id), message_id)

    @app.delete("/v1/messages/{message_id}")
    def delete(message_id: int, x_user_id: Optional[str] = Header(None)):
        return mail.delete(mail.user(x_user_id), message_id)

    @app.post("/internal/v1/inbound")
    def inbound(data: dict):
        status, result = mail.inbound(data)
        return JSONResponse(result, status_code=status)

    return app


app = create_app(backgrounds=os.getenv("BACKGROUND_WORKERS", "1") == "1")
