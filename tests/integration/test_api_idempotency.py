"""Интеграционные тесты API (реальный PostgreSQL через testcontainers)."""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import select

from payments.domain.models import OutboxEvent

pytestmark = pytest.mark.integration

AUTH = {"X-API-Key": "test-api-key"}
BODY = {
    "amount": "100.00",
    "currency": "RUB",
    "description": "t",
    "webhook_url": "http://example.test/cb",
}


async def test_create_then_idempotent_replay(api_client) -> None:
    h = {**AUTH, "Idempotency-Key": "k-replay"}
    r1 = await api_client.post("/api/v1/payments", json=BODY, headers=h)
    assert r1.status_code == 202
    pid = r1.json()["id"]
    assert r1.json()["status"] == "pending"

    r2 = await api_client.post("/api/v1/payments", json=BODY, headers=h)
    assert r2.status_code == 200  # реплей, не дубль
    assert r2.json()["id"] == pid


async def test_same_key_different_body_conflicts(api_client) -> None:
    h = {**AUTH, "Idempotency-Key": "k-conflict"}
    assert (await api_client.post("/api/v1/payments", json=BODY, headers=h)).status_code == 202
    r = await api_client.post("/api/v1/payments", json={**BODY, "amount": "999.00"}, headers=h)
    assert r.status_code == 409
    assert r.json()["error_code"] == "idempotency_conflict"


async def test_auth_required(api_client) -> None:
    no_key = {"Idempotency-Key": "k-auth"}
    assert (await api_client.post("/api/v1/payments", json=BODY, headers=no_key)).status_code == 401
    bad = {"X-API-Key": "wrong", "Idempotency-Key": "k-auth2"}
    assert (await api_client.post("/api/v1/payments", json=BODY, headers=bad)).status_code == 401


async def test_missing_idempotency_key_is_422(api_client) -> None:
    r = await api_client.post("/api/v1/payments", json=BODY, headers=AUTH)
    assert r.status_code == 422


async def test_get_unknown_payment_404(api_client) -> None:
    r = await api_client.get(f"/api/v1/payments/{uuid.uuid4()}", headers=AUTH)
    assert r.status_code == 404
    assert r.json()["error_code"] == "payment_not_found"


async def test_validation_rejects_bad_amount(api_client) -> None:
    h = {**AUTH, "Idempotency-Key": "k-bad"}
    r = await api_client.post(
        "/api/v1/payments", json={"amount": "-1.00", "currency": "USD"}, headers=h
    )
    assert r.status_code == 422


async def test_post_writes_unpublished_outbox_row(api_client, session) -> None:
    h = {**AUTH, "Idempotency-Key": "k-outbox"}
    r = await api_client.post("/api/v1/payments", json=BODY, headers=h)
    pid = uuid.UUID(r.json()["id"])

    rows = (
        await session.execute(select(OutboxEvent).where(OutboxEvent.payment_id == pid))
    ).scalars().all()
    assert len(rows) == 1
    assert rows[0].event_type == "payment.created"
    assert rows[0].published_at is None  # ещё не опубликовано dispatcher'ом
