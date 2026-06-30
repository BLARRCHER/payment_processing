"""httpx.AsyncClient на время жизни consumer-процесса (переиспользует пул соединений)."""

from __future__ import annotations

import httpx

from payments.config import Settings


def create_http_client(settings: Settings) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=httpx.Timeout(settings.webhook_timeout_seconds),
        follow_redirects=False,
    )
