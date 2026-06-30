"""Структурное логирование (structlog): JSON в prod, человекочитаемо в dev.

correlation-id связывает логи api и consumer: api кладёт его в заголовок ответа и в
contextvars, dispatcher прокидывает в Kafka/Rabbit-сообщение, consumer вновь биндит.
"""

from __future__ import annotations

import logging
import sys

import structlog

from payments.config import Settings


def configure_logging(settings: Settings) -> None:
    """Настроить stdlib logging + structlog один раз на старте процесса."""
    shared_processors: list[structlog.typing.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    if settings.use_json_logs:
        renderer: structlog.typing.Processor = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=False)

    structlog.configure(
        processors=[*shared_processors, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelName(settings.log_level.upper())
        ),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    return structlog.get_logger(name)
