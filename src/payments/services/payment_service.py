"""Бизнес-логика создания (идемпотентного) и получения платежа."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from payments.domain.enums import PaymentStatus
from payments.domain.events import EVENT_PAYMENT_CREATED, build_payment_created_payload
from payments.domain.models import OutboxEvent, Payment
from payments.domain.schemas import CreatePaymentRequest
from payments.exceptions import IdempotencyConflictError


@dataclass(slots=True)
class CreateResult:
    payment: Payment
    created: bool  # True — создан сейчас; False — идемпотентный реплей существующего


async def get_payment(session: AsyncSession, payment_id: uuid.UUID) -> Payment | None:
    return await session.get(Payment, payment_id)


async def _get_by_idempotency_key(session: AsyncSession, key: str) -> Payment | None:
    result = await session.execute(
        select(Payment).where(Payment.idempotency_key == key)
    )
    return result.scalar_one_or_none()


async def create_payment(
    session: AsyncSession,
    req: CreatePaymentRequest,
    idempotency_key: str,
) -> CreateResult:
    """Создать платёж + outbox-событие в ОДНОЙ транзакции (transactional outbox).

    Идемпотентность по Idempotency-Key обеспечивается UNIQUE-ограничением в БД:
      * новый ключ            → создаём, created=True;
      * ключ + то же тело     → возвращаем существующий, created=False;
      * ключ + другое тело    → IdempotencyConflictError (→ 409).
    """
    fingerprint = req.fingerprint()
    payment_id = uuid.uuid4()

    payment = Payment(
        id=payment_id,
        amount=req.amount,
        currency=req.currency.value,
        description=req.description,
        payment_metadata=req.metadata,
        status=PaymentStatus.PENDING,
        idempotency_key=idempotency_key,
        request_fingerprint=fingerprint,
        webhook_url=str(req.webhook_url) if req.webhook_url else None,
    )
    outbox = OutboxEvent(
        payment_id=payment_id,
        event_type=EVENT_PAYMENT_CREATED,
        payload=dict(build_payment_created_payload(payment_id)),
    )

    # Платёж флашим ПЕРВЫМ: без ORM-relationship UOW не выводит порядок из bare ForeignKey,
    # а FK outbox→payments требует, чтобы payments-строка существовала. Всё в одной транзакции.
    session.add(payment)
    try:
        await session.flush()  # INSERT payments (тут же всплывёт UNIQUE-нарушение по ключу)
    except IntegrityError:
        # Гонка/повтор по idempotency_key — БД отклонила дубль. Разбираем существующий.
        await session.rollback()
        existing = await _get_by_idempotency_key(session, idempotency_key)
        if existing is None:  # pragma: no cover — теоретически недостижимо
            raise
        if existing.request_fingerprint != fingerprint:
            raise IdempotencyConflictError(
                "Idempotency-Key переиспользован с другим телом запроса"
            ) from None
        return CreateResult(payment=existing, created=False)

    session.add(outbox)
    await session.commit()  # INSERT outbox_events + COMMIT (атомарно с payment)
    return CreateResult(payment=payment, created=True)
