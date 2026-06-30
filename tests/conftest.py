"""Общие фикстуры тестов.

Обязательные env выставляются ДО импорта app-модулей (api.main создаёт app на импорте).
Интеграционные тесты поднимают реальные PostgreSQL/RabbitMQ через testcontainers (нужен Docker).
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator, Iterator
from types import SimpleNamespace

import pytest

os.environ.setdefault("API_KEY", "test-api-key")
os.environ.setdefault("WEBHOOK_SECRET", "test-webhook-secret")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://x:x@localhost:5432/x")
os.environ.setdefault("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from payments.config import Settings
from payments.domain.models import Base

API_KEY = os.environ["API_KEY"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]


# ── Контейнеры (session-scoped, синхронные) ──────────────────────────────────
@pytest.fixture(scope="session")
def pg_url() -> Iterator[str]:
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer("postgres:16-alpine", driver="asyncpg") as pg:
        url = pg.get_connection_url()

        async def _create_schema() -> None:
            engine = create_async_engine(url)
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            await engine.dispose()

        asyncio.run(_create_schema())
        yield url


@pytest.fixture(scope="session")
def rabbit_url() -> Iterator[str]:
    from testcontainers.rabbitmq import RabbitMqContainer

    with RabbitMqContainer("rabbitmq:3.13-management") as rabbit:
        host = rabbit.get_container_host_ip()
        port = rabbit.get_exposed_port(5672)
        yield f"amqp://guest:guest@{host}:{port}/"


# ── Per-test БД ──────────────────────────────────────────────────────────────
@pytest.fixture
async def sessionmaker(pg_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(pg_url)
    # Изоляция: чистим таблицы перед каждым тестом.
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE payments, outbox_events RESTART IDENTITY CASCADE"))
    sm = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    yield sm
    await engine.dispose()


@pytest.fixture
async def session(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    async with sessionmaker() as s:
        yield s


# ── Настройки сервиса для тестов (быстрая «обработка») ────────────────────────
@pytest.fixture
def settings(pg_url: str) -> Settings:
    return Settings(
        api_key=API_KEY,
        webhook_secret=WEBHOOK_SECRET,
        database_url=pg_url,
        processing_min_seconds=0.0,
        processing_max_seconds=0.0,
        processing_success_rate=1.0,
        max_processing_attempts=3,
        retry_ttls_ms=[5000, 25000],
    )


# ── HTTP-клиент с мок-транспортом для webhook ────────────────────────────────
@pytest.fixture
def mock_http():
    def _make(status_code: int = 200) -> httpx.AsyncClient:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(status_code)

        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    return _make


# ── Фейки брокера и сообщения для consumer-тестов ────────────────────────────
class FakeMessage:
    def __init__(self, headers: dict | None = None, correlation_id: str | None = None) -> None:
        self.headers = headers or {}
        self.correlation_id = correlation_id
        self.acked = False
        self.nacked = False

    async def ack(self, *args, **kwargs) -> None:
        self.acked = True

    async def nack(self, *args, **kwargs) -> None:
        self.nacked = True

    async def reject(self, *args, **kwargs) -> None:
        self.nacked = True


class FakeBroker:
    """Записывает publish-вызовы (republish в retry/DLQ)."""

    def __init__(self) -> None:
        self.published: list[dict] = []

    async def publish(self, message, **kwargs) -> None:
        self.published.append({"message": message, **kwargs})


@pytest.fixture
def fake_broker() -> FakeBroker:
    return FakeBroker()


@pytest.fixture
def make_message():
    def _make(headers: dict | None = None, correlation_id: str | None = None) -> FakeMessage:
        return FakeMessage(headers, correlation_id)

    return _make


@pytest.fixture
def make_runtime(settings: Settings, sessionmaker, fake_broker, mock_http):
    """Фабрика ConsumerRuntime с фейковым брокером и мок-HTTP (status — параметр)."""
    from payments.workers.runtime import ConsumerRuntime

    def _make(webhook_status: int = 200, **overrides) -> ConsumerRuntime:
        s = settings.model_copy(update=overrides) if overrides else settings
        return ConsumerRuntime(
            settings=s,
            broker=fake_broker,  # type: ignore[arg-type]
            sessionmaker=sessionmaker,
            http_client=mock_http(webhook_status),
        )

    return _make


# ── ASGI-клиент к FastAPI ────────────────────────────────────────────────────
@pytest.fixture
async def api_client(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> AsyncIterator[httpx.AsyncClient]:
    from payments.api.main import app

    app.state.db = SimpleNamespace(sessionmaker=sessionmaker)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client
