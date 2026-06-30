"""Unit-тесты подписи webhook (HMAC-SHA256)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal

from payments.domain.enums import PaymentStatus
from payments.domain.models import Payment
from payments.services.webhook_service import build_webhook_body, sign, verify


def test_sign_verify_roundtrip() -> None:
    body = b'{"a":1}'
    ts = 1_700_000_000
    signature = sign("secret", ts, body)
    assert verify("secret", ts, body, signature) is True


def test_verify_rejects_tampering() -> None:
    body = b'{"a":1}'
    ts = 1_700_000_000
    signature = sign("secret", ts, body)

    assert verify("secret", ts, body, "deadbeef") is False  # битая подпись
    assert verify("other-secret", ts, body, signature) is False  # другой ключ
    assert verify("secret", ts + 1, body, signature) is False  # другой timestamp
    assert verify("secret", ts, body + b" ", signature) is False  # другое тело


def test_build_webhook_body_shape() -> None:
    payment = Payment(
        id=uuid.uuid4(),
        amount=Decimal("199.99"),
        currency="RUB",
        description="x",
        payment_metadata={"k": "v"},
        status=PaymentStatus.SUCCEEDED,
        idempotency_key="k",
        created_at=datetime.now(tz=UTC),
        processed_at=datetime.now(tz=UTC),
    )
    body = build_webhook_body(payment)
    assert body["id"] == str(payment.id)
    assert body["status"] == "succeeded"
    assert body["amount"] == "199.99"  # деньги строкой, без потери точности
    assert body["event"] == "payment.processed"
