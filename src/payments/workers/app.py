"""Точка входа consumer-процесса (FastStream).

Запуск: `faststream run payments.workers.app:app`
Хостит: (A) outbox-dispatcher (фоновый таск) + (B) subscriber payments.new.
"""

from __future__ import annotations

import asyncio

from faststream import FastStream
from prometheus_client import start_http_server

from payments.config import get_settings
from payments.infra.broker import create_broker
from payments.infra.db import Database
from payments.infra.http_client import create_http_client
from payments.infra.topology import declare_topology
from payments.logging import configure_logging, get_logger
from payments.workers.consumer import register_consumer
from payments.workers.dispatcher import run_dispatcher
from payments.workers.runtime import ConsumerRuntime

logger = get_logger(__name__)

settings = get_settings()
configure_logging(settings)

_broker = create_broker(settings)
_db = Database(settings)
_http_client = create_http_client(settings)
_runtime = ConsumerRuntime(
    settings=settings,
    broker=_broker,
    sessionmaker=_db.sessionmaker,
    http_client=_http_client,
)

# Регистрируем subscriber до старта приложения.
register_consumer(_runtime)

app = FastStream(_broker)

_stop_event = asyncio.Event()
_dispatcher_task: asyncio.Task | None = None


@app.after_startup
async def _on_startup() -> None:
    # Брокер уже подключён — объявляем retry/DLQ-топологию и запускаем outbox-поллер.
    await declare_topology(_broker, settings)
    # Метрики consumer-процесса (outbox_published, payments_processed, dlq, …) на отдельном порту.
    start_http_server(settings.consumer_metrics_port, addr="0.0.0.0")
    global _dispatcher_task
    _dispatcher_task = asyncio.create_task(run_dispatcher(_runtime, _stop_event))
    logger.info("consumer_app_started", metrics_port=settings.consumer_metrics_port)


@app.on_shutdown
async def _on_shutdown() -> None:
    _stop_event.set()
    if _dispatcher_task is not None:
        await _dispatcher_task
    await _http_client.aclose()
    await _db.dispose()
    logger.info("consumer_app_stopped")
