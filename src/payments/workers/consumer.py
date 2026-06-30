"""Consumer payments.new: эмуляция обработки, обновление статуса, webhook, retry/DLQ.

Ключевые гарантии:
  * Идемпотентность: атомарный CAS статуса (pending/processing → processing) — рандомная
    эмуляция выполняется один раз; redelivery после сбоя webhook повторяет ТОЛЬКО webhook.
  * Бизнес-fail (10%) ≠ техническая ошибка: failed-платёж штатно шлёт webhook и ack'ается,
    в retry/DLQ не идёт. В retry/DLQ уходят только технические сбои (webhook/БД/прочее).
  * Retry/DLQ — на стороне брокера (см. infra/topology): республикация по x-attempts.
"""

from __future__ import annotations

import asyncio
import random
import uuid
from datetime import UTC, datetime

import structlog
from faststream import AckPolicy
from faststream.rabbit import RabbitMessage
from sqlalchemy import update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from payments.domain.enums import PaymentStatus
from payments.domain.models import Payment
from payments.exceptions import PaymentNotFoundError, WebhookDeliveryError
from payments.infra.topology import (
    ATTEMPT_HEADER,
    DLQ_NAME,
    MAIN_QUEUE,
    PAYMENTS_EXCHANGE,
    REASON_HEADER,
    retry_queue_name,
)
from payments.logging import get_logger
from payments.metrics import (
    DLQ_MESSAGES,
    MESSAGE_RETRIES,
    PAYMENTS_PROCESSED,
    PROCESSING_DURATION,
    WEBHOOK_DELIVERY,
)
from payments.services.webhook_service import deliver_webhook
from payments.workers.runtime import ConsumerRuntime

logger = get_logger(__name__)

# Технические ошибки, на которые осмысленно делать повтор.
_RETRYABLE = (WebhookDeliveryError, SQLAlchemyError, ConnectionError, TimeoutError)


def _now() -> datetime:
    return datetime.now(tz=UTC)


async def _claim(session: AsyncSession, payment_id: uuid.UUID) -> bool:
    """Атомарно захватить платёж к обработке: (pending|processing) → processing.

    Возвращает True, если платёж захвачен сейчас (нужно эмулировать). False — уже терминальный.
    Захват 'processing' тоже допустим: восстановление после краша между эмуляцией и фиксацией.
    """
    result = await session.execute(
        update(Payment)
        .where(
            Payment.id == payment_id,
            Payment.status.in_([PaymentStatus.PENDING, PaymentStatus.PROCESSING]),
        )
        .values(status=PaymentStatus.PROCESSING)
        .returning(Payment.id)
    )
    claimed = result.scalar_one_or_none() is not None
    await session.commit()
    return claimed


async def _emulate_and_finalize(
    runtime: ConsumerRuntime, session: AsyncSession, payment_id: uuid.UUID
) -> PaymentStatus:
    """Эмуляция «внешнего шлюза» (2–5 c, 90/10) и фиксация терминального статуса."""
    settings = runtime.settings
    delay = random.uniform(settings.processing_min_seconds, settings.processing_max_seconds)
    await asyncio.sleep(delay)

    success = random.random() < settings.processing_success_rate
    new_status = PaymentStatus.SUCCEEDED if success else PaymentStatus.FAILED

    await session.execute(
        update(Payment)
        .where(Payment.id == payment_id)
        .values(status=new_status, processed_at=_now())
    )
    await session.commit()
    PAYMENTS_PROCESSED.labels(status=new_status.value).inc()
    logger.info("payment_processed", payment_id=str(payment_id), status=new_status.value)
    return new_status


async def _record_webhook_attempt(
    runtime: ConsumerRuntime,
    session: AsyncSession,
    payment: Payment,
    *,
    success: bool,
    status_code: int | None,
    reason: str,
) -> None:
    attempts = list(payment.webhook_attempts or [])
    attempts.append(
        {
            "attempt": len(attempts) + 1,
            "status_code": status_code,
            "reason": reason,
            "ts": _now().isoformat(),
        }
    )
    payment.webhook_attempts = attempts[-runtime.settings.webhook_max_attempts_tracked :]
    if success:
        payment.webhook_delivered_at = _now()
    await session.commit()


async def _process(runtime: ConsumerRuntime, payment_id: uuid.UUID) -> None:
    """Полная обработка одного сообщения. Бросает _RETRYABLE при технической ошибке."""
    async with runtime.sessionmaker() as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            raise PaymentNotFoundError(f"payment {payment_id} not found")

        if not payment.status.is_terminal:
            claimed = await _claim(session, payment_id)
            if claimed:
                await _emulate_and_finalize(runtime, session, payment_id)
            # перезагружаем актуальное состояние (статус/флаги webhook)
            payment = await session.get(Payment, payment_id)
            assert payment is not None

        # Webhook — для ЛЮБОГО терминального статуса (succeeded и failed), один раз.
        if payment.webhook_url and payment.webhook_delivered_at is None:
            try:
                status_code = await deliver_webhook(runtime.http_client, runtime.settings, payment)
            except WebhookDeliveryError as exc:
                await _record_webhook_attempt(
                    runtime, session, payment,
                    success=False, status_code=exc.status_code, reason=str(exc),
                )
                WEBHOOK_DELIVERY.labels(result="failed").inc()
                raise
            await _record_webhook_attempt(
                runtime, session, payment,
                success=True, status_code=status_code, reason="2xx",
            )
            WEBHOOK_DELIVERY.labels(result="delivered").inc()
            logger.info("webhook_delivered", payment_id=str(payment_id), status_code=status_code)


async def _forward(
    runtime: ConsumerRuntime, queue: str, body: dict, headers: dict, correlation_id: str | None
) -> None:
    await runtime.broker.publish(
        body, queue=queue, persist=True, headers=headers, correlation_id=correlation_id
    )


async def _retry_or_dlq(
    runtime: ConsumerRuntime, body: dict, msg: RabbitMessage, attempts: int, reason: str
) -> None:
    """Республикация в retry-лестницу (attempts<N) либо в DLQ (attempts>=N), затем ack.

    Если переслать не удалось (брокер недоступен) — nack(requeue) во избежание потери."""
    settings = runtime.settings
    corr = msg.correlation_id
    try:
        if attempts < settings.max_processing_attempts:
            level = min(attempts, len(settings.retry_ttls_ms))
            await _forward(
                runtime,
                retry_queue_name(level),
                body,
                {ATTEMPT_HEADER: attempts + 1, REASON_HEADER: reason[:300]},
                corr,
            )
            MESSAGE_RETRIES.inc()
            logger.warning(
                "message_retry_scheduled", attempt=attempts, level=level, reason=reason
            )
        else:
            await _forward(
                runtime,
                DLQ_NAME,
                body,
                {ATTEMPT_HEADER: attempts, REASON_HEADER: reason[:300]},
                corr,
            )
            DLQ_MESSAGES.inc()
            logger.error("message_dead_lettered", attempts=attempts, reason=reason)
    except Exception:
        logger.exception("forward_failed_requeue")
        await msg.nack(requeue=True)
        return
    await msg.ack()


async def _to_dlq(runtime: ConsumerRuntime, body: dict, msg: RabbitMessage, reason: str) -> None:
    """Безусловно в DLQ (poison-сообщение: битый payment_id / платёж не найден), затем ack."""
    try:
        await _forward(runtime, DLQ_NAME, body, {REASON_HEADER: reason[:300]}, msg.correlation_id)
        DLQ_MESSAGES.inc()
        logger.error("poison_message_dead_lettered", reason=reason)
    except Exception:
        logger.exception("forward_to_dlq_failed_requeue")
        await msg.nack(requeue=True)
        return
    await msg.ack()


async def handle_message(runtime: ConsumerRuntime, body: dict, msg: RabbitMessage) -> None:
    if msg.correlation_id:
        structlog.contextvars.bind_contextvars(correlation_id=msg.correlation_id)
    try:
        attempts = int(msg.headers.get(ATTEMPT_HEADER, 1) or 1)
        payment_id_raw = body.get("payment_id") if isinstance(body, dict) else None
        try:
            payment_id = uuid.UUID(str(payment_id_raw))
        except (TypeError, ValueError):
            await _to_dlq(runtime, body, msg, reason=f"bad_payment_id:{payment_id_raw!r}")
            return

        try:
            with PROCESSING_DURATION.time():
                await _process(runtime, payment_id)
        except PaymentNotFoundError:
            await _to_dlq(runtime, body, msg, reason=f"payment_not_found:{payment_id}")
            return
        except _RETRYABLE as exc:
            await _retry_or_dlq(runtime, body, msg, attempts, reason=str(exc))
            return
        except Exception as exc:  # неожиданное — тоже в лестницу/DLQ, без бесконечного requeue
            logger.exception("unexpected_processing_error", payment_id=str(payment_id))
            await _retry_or_dlq(runtime, body, msg, attempts, reason=f"unexpected:{exc}")
            return

        await msg.ack()
    finally:
        structlog.contextvars.clear_contextvars()


def register_consumer(runtime: ConsumerRuntime) -> None:
    """Зарегистрировать subscriber payments.new на брокере runtime."""

    @runtime.broker.subscriber(MAIN_QUEUE, PAYMENTS_EXCHANGE, ack_policy=AckPolicy.MANUAL)
    async def process_payment(body: dict, msg: RabbitMessage) -> None:
        await handle_message(runtime, body, msg)
