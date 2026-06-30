"""Prometheus-метрики. Экспортируются api на /metrics; инкрементируются по всему сервису."""

from __future__ import annotations

from prometheus_client import Counter, Histogram

PAYMENTS_CREATED = Counter(
    "payments_created_total",
    "Создано платежей через POST /api/v1/payments",
    ["result"],  # created | idempotent_replay | conflict
)

PAYMENTS_PROCESSED = Counter(
    "payments_processed_total",
    "Платежей обработано consumer'ом",
    ["status"],  # succeeded | failed
)

OUTBOX_PUBLISHED = Counter(
    "outbox_published_total",
    "Событий опубликовано outbox-dispatcher'ом в RabbitMQ",
)

WEBHOOK_DELIVERY = Counter(
    "webhook_delivery_total",
    "Попытки доставки webhook",
    ["result"],  # delivered | failed
)

MESSAGE_RETRIES = Counter(
    "message_retries_total",
    "Сообщений отправлено в retry-лестницу",
)

DLQ_MESSAGES = Counter(
    "dlq_messages_total",
    "Сообщений отправлено в Dead Letter Queue",
)

PROCESSING_DURATION = Histogram(
    "payment_processing_duration_seconds",
    "Длительность обработки платежа consumer'ом (эмуляция + webhook)",
    buckets=(0.5, 1, 2, 3, 4, 5, 7.5, 10, 15),
)
