"""Интеграционный тест outbox-dispatcher против РЕАЛЬНОГО RabbitMQ (testcontainers)."""

from __future__ import annotations

import asyncio
import uuid

import pytest
from sqlalchemy import select

from payments.domain.models import OutboxEvent
from payments.domain.schemas import CreatePaymentRequest
from payments.infra.broker import create_broker
from payments.infra.topology import MAIN_QUEUE, PAYMENTS_EXCHANGE, declare_topology
from payments.services import payment_service
from payments.workers.dispatcher import _dispatch_once
from payments.workers.runtime import ConsumerRuntime

pytestmark = pytest.mark.integration


async def test_dispatcher_publishes_outbox_to_rabbit(settings, sessionmaker, rabbit_url) -> None:
    s = settings.model_copy(update={"rabbitmq_url": rabbit_url})
    broker = create_broker(s)
    received: list[dict] = []

    @broker.subscriber(MAIN_QUEUE, PAYMENTS_EXCHANGE)
    async def _collect(body: dict) -> None:
        received.append(body)

    await broker.start()
    try:
        await declare_topology(broker, s)

        async with sessionmaker() as session:
            res = await payment_service.create_payment(
                session,
                CreatePaymentRequest(amount="12.34", currency="EUR"),
                "disp-key",
            )
            pid = res.payment.id

        runtime = ConsumerRuntime(
            settings=s, broker=broker, sessionmaker=sessionmaker, http_client=None  # type: ignore[arg-type]
        )
        published = await _dispatch_once(runtime)
        assert published == 1

        # Сообщение должно прийти в payments.new (через exchange `payments`).
        for _ in range(50):
            if any(m.get("payment_id") == str(pid) for m in received):
                break
            await asyncio.sleep(0.1)
        assert any(m.get("payment_id") == str(pid) for m in received)

        # Outbox-строка помечена опубликованной.
        async with sessionmaker() as session:
            event = (
                await session.execute(
                    select(OutboxEvent).where(OutboxEvent.payment_id == uuid.UUID(str(pid)))
                )
            ).scalar_one()
            assert event.published_at is not None
    finally:
        await broker.stop()
