"""Перечисления домена."""

from __future__ import annotations

from enum import StrEnum


class PaymentStatus(StrEnum):
    """Жизненный цикл платежа.

    pending → processing → (succeeded | failed)

    succeeded/failed — терминальные (бизнес-результат). processing — промежуточный «захват»
    сообщения consumer'ом, защищает от повторной эмуляции при redelivery.
    """

    PENDING = "pending"
    PROCESSING = "processing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        return self in {PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"
