"""Мини-приёмник webhook для ручного e2e-демо.

Маршруты:
  POST /sink  — принять webhook, проверить HMAC-подпись, залогировать (200).
  POST /fail  — всегда 500 (демонстрация retry-лестницы → DLQ).
  GET  /      — health.

Запуск (в образе сервиса): uvicorn tools.webhook_sink:app --host 0.0.0.0 --port 9000
Секрет берётся из WEBHOOK_SECRET (тот же, что у сервиса).
"""

from __future__ import annotations

import os

from fastapi import FastAPI, Request, Response, status

from payments.services.webhook_service import verify

app = FastAPI(title="Webhook Sink (dev)")
SECRET = os.environ.get("WEBHOOK_SECRET", "dev-webhook-hmac-secret")


@app.get("/")
async def root() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/sink")
async def sink(request: Request) -> dict[str, object]:
    body = await request.body()
    ts_raw = request.headers.get("X-Webhook-Timestamp", "")
    sig_header = request.headers.get("X-Webhook-Signature", "")
    signature = ""
    for part in sig_header.split(","):
        if part.startswith("v1="):
            signature = part[3:]
    valid = False
    try:
        valid = verify(SECRET, int(ts_raw), body, signature)
    except (ValueError, TypeError):
        valid = False
    print(  # dev-инструмент: наглядный вывод в логи контейнера
        f"[webhook-sink] received id={request.headers.get('X-Webhook-Id')} "
        f"signature_valid={valid} body={body.decode('utf-8', 'replace')}",
        flush=True,
    )
    return {"received": True, "signature_valid": valid}


@app.post("/fail")
async def fail() -> Response:
    return Response(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, content="forced failure")
