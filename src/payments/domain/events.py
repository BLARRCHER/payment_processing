"""Контракты сообщений (outbox payload / тело сообщения в RabbitMQ)."""

from __future__ import annotations

import uuid
from typing import TypedDict

EVENT_PAYMENT_CREATED = "payment.created"


class PaymentCreatedMessage(TypedDict):
    """Тело сообщения в очереди payments.new.

    Намеренно минимально: consumer перезагружает актуальное состояние из БД по payment_id
    (источник истины — БД, сообщение — лишь триггер).
    """

    event_type: str
    payment_id: str


def build_payment_created_payload(payment_id: uuid.UUID) -> PaymentCreatedMessage:
    return PaymentCreatedMessage(
        event_type=EVENT_PAYMENT_CREATED,
        payment_id=str(payment_id),
    )
