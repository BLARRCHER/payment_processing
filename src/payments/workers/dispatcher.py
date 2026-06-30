"""Outbox-dispatcher: фоновый поллер, публикующий неотправленные события в RabbitMQ.

Живёт ВНУТРИ consumer-процесса (по решению: api только создаёт/читает, consumer делает
остальное). `FOR UPDATE SKIP LOCKED` делает поллинг безопасным при нескольких инстансах.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime

from sqlalchemy import select

from payments.domain.models import OutboxEvent
from payments.infra.topology import MAIN_ROUTING_KEY, PAYMENTS_EXCHANGE
from payments.logging import get_logger
from payments.metrics import OUTBOX_PUBLISHED
from payments.workers.runtime import ConsumerRuntime

logger = get_logger(__name__)


async def _dispatch_once(runtime: ConsumerRuntime) -> int:
    """Один проход: захватить пачку неопубликованных событий, опубликовать, пометить."""
    settings = runtime.settings
    published = 0
    async with runtime.sessionmaker() as session, session.begin():
        result = await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at)
            .limit(settings.outbox_batch_size)
            .with_for_update(skip_locked=True)
        )
        events = list(result.scalars())
        for event in events:
            # Публикуем ДО commit'а пометки: при сбое до commit — событие останется
            # неопубликованным и уедет в следующий проход (at-least-once; consumer идемпотентен).
            await runtime.broker.publish(
                event.payload,
                exchange=PAYMENTS_EXCHANGE,
                routing_key=MAIN_ROUTING_KEY,
                persist=True,
                correlation_id=str(event.id),
            )
            event.published_at = datetime.now(tz=UTC)
            published += 1
    if published:
        OUTBOX_PUBLISHED.inc(published)
        logger.info("outbox_dispatched", count=published)
    return published


async def run_dispatcher(runtime: ConsumerRuntime, stop_event: asyncio.Event) -> None:
    """Цикл поллинга до выставления stop_event."""
    settings = runtime.settings
    logger.info("dispatcher_started", poll_interval=settings.outbox_poll_interval)
    while not stop_event.is_set():
        try:
            published = await _dispatch_once(runtime)
        except Exception:  # не даём поллеру умереть из-за разовой ошибки
            logger.exception("dispatcher_iteration_failed")
            published = 0
        interval = settings.outbox_poll_interval if published else settings.outbox_idle_interval
        # Спим до истечения интервала ИЛИ до сигнала остановки (что раньше).
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
    logger.info("dispatcher_stopped")
