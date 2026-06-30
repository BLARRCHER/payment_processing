"""Доменные/сервисные исключения, общие для всех слоёв."""

from __future__ import annotations


class PaymentServiceError(Exception):
    """Базовое исключение сервиса."""


class IdempotencyConflictError(PaymentServiceError):
    """Idempotency-Key переиспользован с другим телом запроса (→ 409)."""


class PaymentNotFoundError(PaymentServiceError):
    """Платёж не найден (→ 404, либо poison-сообщение → DLQ)."""


class WebhookDeliveryError(PaymentServiceError):
    """Техническая ошибка доставки webhook → повтор через retry-лестницу → DLQ."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
