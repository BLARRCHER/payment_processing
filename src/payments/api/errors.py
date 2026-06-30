"""Единый формат ошибок API + хендлеры доменных исключений."""

from __future__ import annotations

from fastapi import FastAPI, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import HTTPException, RequestValidationError
from fastapi.responses import JSONResponse

from payments.domain.schemas import ErrorResponse
from payments.exceptions import IdempotencyConflictError, PaymentNotFoundError
from payments.metrics import PAYMENTS_CREATED


def _error(status_code: int, error_code: str, message: str, detail: object = None) -> JSONResponse:
    body = ErrorResponse(error=message, error_code=error_code, detail=detail)
    # jsonable_encoder приводит к сериализуемому виду содержимое detail (Decimal, и т.п.).
    return JSONResponse(status_code=status_code, content=jsonable_encoder(body))


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(IdempotencyConflictError)
    async def _conflict(_: Request, exc: IdempotencyConflictError) -> JSONResponse:
        PAYMENTS_CREATED.labels(result="conflict").inc()
        return _error(status.HTTP_409_CONFLICT, "idempotency_conflict", str(exc))

    @app.exception_handler(PaymentNotFoundError)
    async def _not_found(_: Request, exc: PaymentNotFoundError) -> JSONResponse:
        return _error(status.HTTP_404_NOT_FOUND, "payment_not_found", str(exc))

    @app.exception_handler(RequestValidationError)
    async def _validation(_: Request, exc: RequestValidationError) -> JSONResponse:
        return _error(422, "validation_error", "Request validation failed", detail=exc.errors())

    @app.exception_handler(HTTPException)
    async def _http(_: Request, exc: HTTPException) -> JSONResponse:
        return _error(exc.status_code, "http_error", str(exc.detail))
