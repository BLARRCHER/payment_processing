"""Pydantic v2 схемы запросов/ответов API."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_serializer

from payments.domain.enums import Currency, PaymentStatus


class CreatePaymentRequest(BaseModel):
    """Тело POST /api/v1/payments."""

    model_config = ConfigDict(extra="forbid")

    amount: Annotated[Decimal, Field(gt=0, max_digits=19, decimal_places=2)]
    currency: Currency
    description: str | None = Field(default=None, max_length=512)
    metadata: dict[str, Any] | None = None
    webhook_url: HttpUrl | None = None

    def fingerprint(self) -> str:
        """Детерминированный SHA-256 нормализованного тела — для детекта reuse Idempotency-Key
        с другим телом (→ 409 Conflict)."""
        canonical = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class PaymentAcceptedResponse(BaseModel):
    """Ответ POST: 202 Accepted (создан) либо 200 OK (идемпотентный реплей)."""

    id: uuid.UUID
    status: PaymentStatus
    created_at: datetime


class PaymentResponse(BaseModel):
    """Ответ GET /api/v1/payments/{id} — детальная информация о платеже."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    amount: Decimal
    currency: str
    description: str | None
    metadata: dict[str, Any] | None = Field(validation_alias="payment_metadata", default=None)
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str | None
    webhook_delivered_at: datetime | None
    created_at: datetime
    processed_at: datetime | None

    @field_serializer("amount")
    def _serialize_amount(self, value: Decimal) -> str:
        # Деньги отдаём строкой — без потери точности на стороне клиента (float).
        return f"{value:.2f}"


class ErrorResponse(BaseModel):
    error: str
    error_code: str
    detail: Any | None = None
