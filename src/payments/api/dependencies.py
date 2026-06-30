"""FastAPI-зависимости: сессия БД и аутентификация по X-API-Key."""

from __future__ import annotations

import hmac
from collections.abc import AsyncIterator

from fastapi import Depends, Request, Security, status
from fastapi.exceptions import HTTPException
from fastapi.security import APIKeyHeader
from sqlalchemy.ext.asyncio import AsyncSession

from payments.config import Settings, get_settings

_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Сессия БД на запрос (берётся из движка, поднятого в lifespan)."""
    db = request.app.state.db
    async with db.sessionmaker() as session:
        yield session


def require_api_key(
    api_key: str | None = Security(_api_key_header),
    settings: Settings = Depends(get_settings),
) -> None:
    """Статический X-API-Key на всех бизнес-ручках (constant-time сравнение)."""
    if api_key is None or not hmac.compare_digest(api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key",
        )
