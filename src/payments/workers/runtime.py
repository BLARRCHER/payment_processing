"""Общий контекст consumer-процесса (инъекция зависимостей в dispatcher и handler)."""

from __future__ import annotations

from dataclasses import dataclass

import httpx
from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.config import Settings


@dataclass(slots=True)
class ConsumerRuntime:
    settings: Settings
    broker: RabbitBroker
    sessionmaker: async_sessionmaker[AsyncSession]
    http_client: httpx.AsyncClient
