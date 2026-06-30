"""Интеграционные тесты consumer'а: state-machine, идемпотентность, retry/DLQ.

БД реальная (testcontainers); брокер и HTTP — фейки/моки (детерминизм, без сети).
"""

from __future__ import annotations

import uuid

import pytest

from payments.domain.enums import PaymentStatus
from payments.domain.models import Payment
from payments.domain.schemas import CreatePaymentRequest
from payments.infra.topology import ATTEMPT_HEADER, DLQ_NAME, retry_queue_name
from payments.services import payment_service
from payments.workers.consumer import handle_message

pytestmark = pytest.mark.integration


async def _create_pending(
    sm, key: str, webhook_url: str | None = "http://example.test/cb"
) -> uuid.UUID:
    async with sm() as s:
        res = await payment_service.create_payment(
            s,
            CreatePaymentRequest(amount="50.00", currency="USD", webhook_url=webhook_url),
            key,
        )
        return res.payment.id


async def _get(sm, pid: uuid.UUID) -> Payment:
    async with sm() as s:
        payment = await s.get(Payment, pid)
        assert payment is not None
        return payment


async def test_success_path_delivers_webhook(
    make_runtime, sessionmaker, fake_broker, make_message
) -> None:
    pid = await _create_pending(sessionmaker, "c-ok")
    runtime = make_runtime(webhook_status=200)  # success_rate=1.0 в settings-фикстуре
    msg = make_message()

    await handle_message(runtime, {"payment_id": str(pid)}, msg)

    assert msg.acked is True
    assert fake_broker.published == []  # ни retry, ни DLQ
    payment = await _get(sessionmaker, pid)
    assert payment.status == PaymentStatus.SUCCEEDED
    assert payment.webhook_delivered_at is not None
    assert len(payment.webhook_attempts) == 1


async def test_business_failure_still_acks_and_notifies(
    make_runtime, sessionmaker, fake_broker, make_message
) -> None:
    pid = await _create_pending(sessionmaker, "c-bizfail")
    runtime = make_runtime(webhook_status=200, processing_success_rate=0.0)  # 100% бизнес-fail
    msg = make_message()

    await handle_message(runtime, {"payment_id": str(pid)}, msg)

    assert msg.acked is True
    assert fake_broker.published == []  # бизнес-fail НЕ идёт в retry/DLQ
    payment = await _get(sessionmaker, pid)
    assert payment.status == PaymentStatus.FAILED
    assert payment.webhook_delivered_at is not None  # webhook всё равно отправлен


async def test_no_webhook_url_skips_delivery(
    make_runtime, sessionmaker, fake_broker, make_message
) -> None:
    pid = await _create_pending(sessionmaker, "c-nowebhook", webhook_url=None)
    runtime = make_runtime(webhook_status=500)  # не должно использоваться
    msg = make_message()

    await handle_message(runtime, {"payment_id": str(pid)}, msg)

    assert msg.acked is True
    assert fake_broker.published == []
    payment = await _get(sessionmaker, pid)
    assert payment.status == PaymentStatus.SUCCEEDED
    assert payment.webhook_attempts == []


async def test_webhook_failure_schedules_retry(
    make_runtime, sessionmaker, fake_broker, make_message
) -> None:
    pid = await _create_pending(sessionmaker, "c-retry")
    runtime = make_runtime(webhook_status=500)
    msg = make_message()  # первая доставка → attempts=1

    await handle_message(runtime, {"payment_id": str(pid)}, msg)

    assert msg.acked is True
    assert len(fake_broker.published) == 1
    pub = fake_broker.published[0]
    assert pub["queue"] == retry_queue_name(1)  # уехало в retry-уровень 1
    assert pub["headers"][ATTEMPT_HEADER] == 2  # счётчик инкрементирован
    payment = await _get(sessionmaker, pid)
    assert payment.status.is_terminal  # статус зафиксирован (эмуляция была)
    assert payment.webhook_delivered_at is None
    assert len(payment.webhook_attempts) == 1  # одна неуспешная попытка записана


async def test_exhausted_attempts_go_to_dlq(
    make_runtime, sessionmaker, fake_broker, make_message
) -> None:
    pid = await _create_pending(sessionmaker, "c-dlq")
    runtime = make_runtime(webhook_status=500)
    msg = make_message(headers={ATTEMPT_HEADER: 3})  # последняя из 3 попыток

    await handle_message(runtime, {"payment_id": str(pid)}, msg)

    assert msg.acked is True
    assert len(fake_broker.published) == 1
    assert fake_broker.published[0]["queue"] == DLQ_NAME


async def test_redelivery_is_idempotent(
    make_runtime, sessionmaker, fake_broker, make_message
) -> None:
    """Повторная доставка не запускает эмуляцию заново и не шлёт webhook дважды."""
    pid = await _create_pending(sessionmaker, "c-idem")
    runtime = make_runtime(webhook_status=200)

    await handle_message(runtime, {"payment_id": str(pid)}, make_message())
    first = await _get(sessionmaker, pid)

    await handle_message(runtime, {"payment_id": str(pid)}, make_message())
    second = await _get(sessionmaker, pid)

    assert second.status == first.status  # статус не «перерешался»
    assert second.processed_at == first.processed_at
    assert len(second.webhook_attempts) == 1  # webhook доставлен ровно один раз
    assert fake_broker.published == []


async def test_poison_message_bad_id_goes_to_dlq(
    make_runtime, fake_broker, make_message
) -> None:
    runtime = make_runtime(webhook_status=200)
    msg = make_message()
    await handle_message(runtime, {"payment_id": "not-a-uuid"}, msg)
    assert msg.acked is True
    assert fake_broker.published[0]["queue"] == DLQ_NAME


async def test_unknown_payment_goes_to_dlq(
    make_runtime, fake_broker, make_message
) -> None:
    runtime = make_runtime(webhook_status=200)
    msg = make_message()
    await handle_message(runtime, {"payment_id": str(uuid.uuid4())}, msg)
    assert msg.acked is True
    assert fake_broker.published[0]["queue"] == DLQ_NAME
