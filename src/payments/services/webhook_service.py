"""Доставка и подпись webhook-уведомлений (HMAC-SHA256)."""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import UTC, datetime
from typing import Any

import httpx

from payments.config import Settings
from payments.domain.models import Payment
from payments.exceptions import WebhookDeliveryError

SIGNATURE_VERSION = "v1"


def build_webhook_body(payment: Payment) -> dict[str, Any]:
    """Полезная нагрузка webhook — финальное состояние платежа."""
    return {
        "event": "payment.processed",
        "id": str(payment.id),
        "status": payment.status.value
        if hasattr(payment.status, "value")
        else str(payment.status),
        "amount": f"{payment.amount:.2f}",
        "currency": payment.currency,
        "description": payment.description,
        "metadata": payment.payment_metadata,
        "created_at": payment.created_at.isoformat() if payment.created_at else None,
        "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
    }


def _canonical(body: dict[str, Any]) -> bytes:
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sign(secret: str, timestamp: int, body_bytes: bytes) -> str:
    """signature = HMAC-SHA256(secret, "<timestamp>." + body)."""
    signed_payload = f"{timestamp}.".encode() + body_bytes
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def verify(secret: str, timestamp: int, body_bytes: bytes, signature: str) -> bool:
    """Проверка подписи приёмником (constant-time)."""
    expected = sign(secret, timestamp, body_bytes)
    return hmac.compare_digest(expected, signature)


async def deliver_webhook(
    client: httpx.AsyncClient,
    settings: Settings,
    payment: Payment,
) -> int:
    """Отправить подписанный webhook. Возвращает HTTP-код при 2xx, иначе WebhookDeliveryError.

    Любой не-2xx / таймаут / сетевая ошибка трактуются как техническая неудача доставки и
    инициируют повтор через retry-лестницу брокера (см. consumer)."""
    if not payment.webhook_url:
        return 0

    body = build_webhook_body(payment)
    body_bytes = _canonical(body)
    timestamp = int(datetime.now(tz=UTC).timestamp())
    signature = sign(settings.webhook_secret, timestamp, body_bytes)

    headers = {
        "Content-Type": "application/json",
        "X-Webhook-Id": str(payment.id),
        "X-Webhook-Event": body["event"],
        "X-Webhook-Timestamp": str(timestamp),
        "X-Webhook-Signature": f"t={timestamp},{SIGNATURE_VERSION}={signature}",
    }

    try:
        response = await client.post(
            payment.webhook_url, content=body_bytes, headers=headers
        )
    except httpx.HTTPError as exc:
        raise WebhookDeliveryError(f"webhook transport error: {exc}") from exc

    if 200 <= response.status_code < 300:
        return response.status_code

    raise WebhookDeliveryError(
        f"webhook returned HTTP {response.status_code}",
        status_code=response.status_code,
    )
