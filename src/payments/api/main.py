"""Точка входа FastAPI (сервис `api`): создание и получение платежа."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from payments.api.errors import register_exception_handlers
from payments.api.routes import health, payments
from payments.config import get_settings
from payments.infra.db import Database
from payments.logging import configure_logging, get_logger

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    app.state.settings = settings
    app.state.db = Database(settings)
    logger.info("api_started", app_env=settings.app_env)
    try:
        yield
    finally:
        await app.state.db.dispose()
        logger.info("api_stopped")


def create_app() -> FastAPI:
    settings = get_settings()
    configure_logging(settings)

    app = FastAPI(
        title="Payment Processing Service",
        version="1.0.0",
        description="Асинхронный процессинг платежей: API создания/получения платежа.",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def correlation_id_middleware(request: Request, call_next):
        request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        structlog.contextvars.bind_contextvars(request_id=request_id)
        try:
            response: Response = await call_next(request)
        finally:
            structlog.contextvars.clear_contextvars()
        response.headers["X-Request-ID"] = request_id
        return response

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    register_exception_handlers(app)
    app.include_router(health.router)
    app.include_router(payments.router)

    return app


app = create_app()
