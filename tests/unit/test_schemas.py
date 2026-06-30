"""Unit-тесты схем запроса (валидация + fingerprint идемпотентности)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from payments.domain.schemas import CreatePaymentRequest


def _req(**kw) -> CreatePaymentRequest:
    base = {"amount": "10.00", "currency": "USD"}
    base.update(kw)
    return CreatePaymentRequest(**base)


def test_fingerprint_is_stable() -> None:
    assert _req().fingerprint() == _req().fingerprint()


def test_fingerprint_is_sensitive_to_body() -> None:
    assert _req(amount="10.00").fingerprint() != _req(amount="10.01").fingerprint()
    assert _req(currency="USD").fingerprint() != _req(currency="EUR").fingerprint()
    assert _req(metadata={"a": 1}).fingerprint() != _req(metadata={"a": 2}).fingerprint()


def test_amount_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        _req(amount="0")
    with pytest.raises(ValidationError):
        _req(amount="-5.00")


def test_currency_must_be_supported() -> None:
    with pytest.raises(ValidationError):
        _req(currency="GBP")


def test_extra_fields_forbidden() -> None:
    with pytest.raises(ValidationError):
        _req(unexpected="x")
