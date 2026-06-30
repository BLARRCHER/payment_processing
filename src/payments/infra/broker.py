"""Фабрика RabbitMQ-брокера FastStream."""

from __future__ import annotations

from faststream.rabbit import RabbitBroker

from payments.config import Settings


def create_broker(settings: Settings) -> RabbitBroker:
    # graceful_timeout — дать in-flight обработке завершиться при остановке процесса.
    return RabbitBroker(settings.rabbitmq_url, graceful_timeout=30.0)
