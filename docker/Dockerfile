# ── builder: ставим зависимости + пакет в изолированный venv ──────────────────
FROM python:3.12-slim AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY pyproject.toml ./
COPY src ./src
RUN pip install --upgrade pip setuptools wheel && pip install .

# ── runtime: тонкий образ, non-root ──────────────────────────────────────────
FROM python:3.12-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/opt/venv/bin:$PATH"
WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY migrations ./migrations
COPY alembic.ini ./alembic.ini
COPY tools ./tools

RUN useradd --create-home --uid 1000 appuser && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000
# Команда переопределяется в docker-compose для каждого сервиса (api / consumer / webhook-sink).
CMD ["uvicorn", "payments.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
