"""Ручки платежей: создание (идемпотентное) и получение."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, Header, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from payments.api.dependencies import get_session, require_api_key
from payments.domain.schemas import (
    CreatePaymentRequest,
    ErrorResponse,
    PaymentAcceptedResponse,
    PaymentResponse,
)
from payments.exceptions import PaymentNotFoundError
from payments.logging import get_logger
from payments.metrics import PAYMENTS_CREATED
from payments.services import payment_service

logger = get_logger(__name__)

router = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Depends(require_api_key)],  # X-API-Key на всех ручках этого роутера
    responses={401: {"model": ErrorResponse}},
)


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentAcceptedResponse,
    responses={
        200: {"model": PaymentAcceptedResponse, "description": "Идемпотентный реплей"},
        409: {"model": ErrorResponse, "description": "Idempotency-Key с другим телом"},
        422: {"model": ErrorResponse},
    },
)
async def create_payment(
    payload: CreatePaymentRequest,
    response: Response,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1),
    session: AsyncSession = Depends(get_session),
) -> PaymentAcceptedResponse:
    """Создаёт платёж и публикует событие через Outbox. Возвращает 202 Accepted.

    Повтор с тем же Idempotency-Key и телом → 200 OK с тем же payment_id (без дубля)."""
    result = await payment_service.create_payment(session, payload, idempotency_key)
    payment = result.payment

    if result.created:
        PAYMENTS_CREATED.labels(result="created").inc()
        logger.info("payment_created", payment_id=str(payment.id), currency=payment.currency)
    else:
        PAYMENTS_CREATED.labels(result="idempotent_replay").inc()
        response.status_code = status.HTTP_200_OK
        logger.info("payment_idempotent_replay", payment_id=str(payment.id))

    return PaymentAcceptedResponse(
        id=payment.id, status=payment.status, created_at=payment.created_at
    )


@router.get(
    "/{payment_id}",
    response_model=PaymentResponse,
    responses={404: {"model": ErrorResponse}},
)
async def get_payment(
    payment_id: uuid.UUID,
    session: AsyncSession = Depends(get_session),
) -> PaymentResponse:
    payment = await payment_service.get_payment(session, payment_id)
    if payment is None:
        raise PaymentNotFoundError(f"Payment {payment_id} not found")
    return PaymentResponse.model_validate(payment)
