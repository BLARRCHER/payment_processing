# Асинхронный сервис процессинга платежей

Микросервис принимает платёж, надёжно (через **Outbox**) ставит его в очередь, отдельный
**consumer** эмулирует обработку через «внешний шлюз» (2–5 c, 90% success / 10% failed),
обновляет статус и уведомляет клиента результатом через подписанный **webhook**.

Стек: **FastAPI + Pydantic v2 · SQLAlchemy 2.0 (async/asyncpg) · PostgreSQL · RabbitMQ
(FastStream) · Alembic · Docker**.

---

## Содержание
- [Архитектура](#архитектура)
- [Быстрый старт](#быстрый-старт)
- [API](#api)
- [Гарантии: Outbox, идемпотентность, retry/DLQ](#гарантии-outbox-идемпотентность-retrydlq)
- [Топология RabbitMQ](#топология-rabbitmq)
- [Конфигурация](#конфигурация)
- [Наблюдаемость](#наблюдаемость)
- [Тесты](#тесты)
- [Структура проекта](#структура-проекта)
- [Принятые решения и допущения](#принятые-решения-и-допущения)
- [Дальнейшие улучшения](#дальнейшие-улучшения)

---

## Архитектура

Два прикладных сервиса (`api`, `consumer`) + `postgres` + `rabbitmq`.
**`api`** — только создание/получение платежа. **`consumer`** — вся остальная работа:
outbox-relay (публикация событий) и обработка платежей.

```
                 POST /api/v1/payments
  client ───────────────────────────────▶  ┌─────────┐
                                            │   api   │  одна транзакция:
                                            └────┬────┘  INSERT payments + INSERT outbox
                                                 ▼
                                       PostgreSQL (payments, outbox_events)
                                                 ▲ poll (FOR UPDATE SKIP LOCKED)
   ┌──────────────────────── consumer (один процесс) ───────────────────────────┐
   │  (A) outbox-dispatcher ──publish──▶ exchange "payments" ──▶ queue payments.new
   │  (B) subscriber payments.new:                                               │
   │        claim(pending→processing) → эмуляция 2–5c (90/10) → статус →         │
   │        webhook(HMAC) → ack │ (тех. ошибка) retry-лестница → DLQ             │
   └────────────────────────────────────────────────────────────────────────────┘
                                                 │ webhook (POST, X-Webhook-Signature)
                                                 ▼
                                         получатель клиента
```

Слои (без циклических зависимостей): `domain` (модели/схемы/enums) → `services`
(бизнес-логика) → `api` / `workers` (точки входа); `infra` (БД, брокер, http) инжектится.

---

## Быстрый старт

Требуется Docker + Docker Compose.

```bash
docker compose up -d --build      # или: make up
docker compose ps                 # дождаться status healthy
```

Поднимаются: `postgres`, `rabbitmq` (UI: http://localhost:15672, guest/guest),
`api` (http://localhost:8000, Swagger: `/docs`), `consumer`, а также dev-приёмник
`webhook-sink` (http://localhost:9000). Миграции применяются автоматически при старте `api`.

Конфигурация по умолчанию (можно переопределить через `.env`, см. `.env.example`):
`API_KEY=dev-secret-api-key`, `WEBHOOK_SECRET=dev-webhook-hmac-secret`.

---

## API

Все бизнес-ручки требуют заголовок `X-API-Key`. `/health`, `/ready`, `/metrics`, `/docs` — без него.

### Создать платёж — `POST /api/v1/payments`
Заголовки: `X-API-Key`, `Idempotency-Key` (обязателен).

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: dev-secret-api-key" \
  -H "Idempotency-Key: order-42" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "199.99",
        "currency": "RUB",
        "description": "order #42",
        "metadata": {"order_id": "42"},
        "webhook_url": "http://webhook-sink:9000/sink"
      }'
```
Ответ `202 Accepted`:
```json
{ "id": "53a3463a-...", "status": "pending", "created_at": "2026-...Z" }
```

Поведение идемпотентности:
| Запрос | Ответ |
|---|---|
| новый `Idempotency-Key` | `202` — создан |
| тот же ключ + **то же** тело | `200` — тот же `id` (без дубля) |
| тот же ключ + **другое** тело | `409` — `idempotency_conflict` |
| нет/неверный `X-API-Key` | `401` |
| нет `Idempotency-Key` / битое тело | `422` |

### Получить платёж — `GET /api/v1/payments/{id}`
```bash
curl http://localhost:8000/api/v1/payments/<id> -H "X-API-Key: dev-secret-api-key"
```
```json
{
  "id": "53a3463a-...", "amount": "199.99", "currency": "RUB",
  "status": "succeeded", "webhook_delivered_at": "2026-...Z",
  "created_at": "2026-...Z", "processed_at": "2026-...Z", ...
}
```

### Webhook
`consumer` шлёт `POST` на `webhook_url` с телом `{event, id, status, amount, currency, ...}`
и заголовками подписи:
```
X-Webhook-Timestamp: 1751320961
X-Webhook-Signature: t=1751320961,v1=<hex HMAC-SHA256("<timestamp>." + body)>
```
Проверка получателем (constant-time) — см. `payments.services.webhook_service.verify`
и пример приёмника `tools/webhook_sink.py`.

---

## Гарантии: Outbox, идемпотентность, retry/DLQ

**Transactional Outbox.** При создании платежа `payments` и `outbox_events` пишутся в
**одной транзакции**. Брокер при этом не трогается — публикацией занимается фоновый
dispatcher (`SELECT … FOR UPDATE SKIP LOCKED`), помечая событие `published_at`. Так
сообщение не теряется, даже если RabbitMQ временно недоступен (at-least-once).

**Идемпотентность — на трёх уровнях:**
1. *Endpoint*: `UNIQUE(payments.idempotency_key)` + `request_fingerprint` (SHA-256 тела) →
   повтор не создаёт дубль, а изменённое тело даёт `409`.
2. *Consumer*: атомарный compare-and-set `pending → processing` — рандомная эмуляция
   выполняется **один раз**; повторная доставка её не повторяет.
3. *Webhook*: доставка гард-ится `webhook_delivered_at`; при повторе шлётся **только** webhook.

**Бизнес-fail ≠ техническая ошибка.** Исход `failed` (10%) — нормальный бизнес-результат:
webhook отправляется (со `status=failed`), сообщение `ack`-ается, в DLQ **не** идёт. В
retry/DLQ уходят только технические сбои (ошибка доставки webhook, ошибка БД и т.п.).

**Retry + DLQ** (на стороне RabbitMQ, без плагинов): техническая ошибка → consumer
републикует копию в retry-очередь с возрастающим TTL (экспоненциальный backoff), после
исчерпания `MAX_PROCESSING_ATTEMPTS` (по умолчанию 3) — в `payments.dlq`. Подробнее ниже.

---

## Топология RabbitMQ

```
exchange payments (direct) ──"new"──▶ payments.new        # основная очередь
payments.retry.1  (x-message-ttl=5s,  dead-letter ─▶ payments.new)
payments.retry.2  (x-message-ttl=25s, dead-letter ─▶ payments.new)
payments.dlq                                              # «мёртвые» после 3 попыток
```

Возврат из retry-очередей сделан через **default-exchange** + `x-dead-letter-routing-key`
= имя очереди — поэтому ручные binding'и не нужны. Лестница и число попыток настраиваются
(`RETRY_TTLS_MS`, `MAX_PROCESSING_ATTEMPTS`).

Путь технической ошибки: `payments.new → retry.1 (5s) → retry.2 (25s) → payments.dlq`.

---

## Конфигурация

Все параметры — через переменные окружения (см. `.env.example`). Ключевые:

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `API_KEY` | значение `X-API-Key` | — (обязателен) |
| `WEBHOOK_SECRET` | ключ HMAC подписи webhook | — (обязателен) |
| `DATABASE_URL` | async-DSN PostgreSQL | `postgresql+asyncpg://payments:payments@postgres:5432/payments` |
| `RABBITMQ_URL` | DSN RabbitMQ | `amqp://guest:guest@rabbitmq:5672/` |
| `PROCESSING_MIN/MAX_SECONDS` | окно эмуляции | `2.0` / `5.0` |
| `PROCESSING_SUCCESS_RATE` | доля успеха | `0.9` |
| `MAX_PROCESSING_ATTEMPTS` | попыток до DLQ | `3` |
| `RETRY_TTLS_MS` | TTL retry-уровней (через запятую) | `5000,25000` |
| `OUTBOX_POLL_INTERVAL` | период поллинга outbox, c | `1.0` |
| `JSON_LOGS` | JSON-логи (prod) | `false` |

---

## Наблюдаемость

- **Логи** — структурные (`structlog`), JSON в проде. `correlation_id` связывает записи
  `api` и `consumer` (api пробрасывает в заголовок ответа `X-Request-ID`, dispatcher — в
  `correlation_id` сообщения).
- **Метрики** — Prometheus. `api` отдаёт `GET :8000/metrics` (`payments_created_total`);
  `consumer` — `GET :8001/metrics` (`payments_processed_total{status}`,
  `outbox_published_total`, `webhook_delivery_total{result}`, `message_retries_total`,
  `dlq_messages_total`, гистограмма `payment_processing_duration_seconds`). Метрики у каждого
  процесса свои — оба эндпоинта скрейпятся Prometheus'ом отдельно.
- **Health** — `GET /health` (liveness), `GET /ready` (проверка БД).

---

## Тесты

```bash
pip install -e ".[dev]"
make test          # unit + integration (поднимают реальные PostgreSQL/RabbitMQ через testcontainers)
make test-unit     # только быстрые unit-тесты
```
Покрытие: подпись webhook и fingerprint (unit); идемпотентность POST/конфликт/401/422/404,
запись в outbox, state-machine consumer'а (success / business-fail / no-webhook), retry→DLQ,
идемпотентная повторная доставка, poison-сообщения, и публикация dispatcher'ом в **реальный**
RabbitMQ (integration).

> На Docker Desktop (Windows/macOS) для testcontainers нужно `TESTCONTAINERS_RYUK_DISABLED=true`
> — `make test` уже выставляет это.

CI (GitHub Actions, `.github/workflows/ci.yml`): `ruff` + `mypy` + `pytest`.

---

## Структура проекта

```
src/payments/
  config.py logging.py metrics.py exceptions.py
  domain/    models.py enums.py schemas.py events.py
  services/  payment_service.py   webhook_service.py
  infra/     db.py broker.py topology.py http_client.py
  api/       main.py dependencies.py errors.py routes/{payments,health}.py
  workers/   app.py dispatcher.py consumer.py runtime.py
migrations/  env.py versions/0001_initial.py        # Alembic (async)
tests/       unit/  integration/  conftest.py
docker/Dockerfile  docker-compose.yml  tools/webhook_sink.py  Makefile
```

---

## Принятые решения и допущения

- **Outbox-relay живёт внутри `consumer`** — по ТЗ `api` только создаёт/читает платёж, а
  «всю остальную работу делает consumer». Compose: `postgres, rabbitmq, api, consumer`.
- **Ровно две таблицы** (`payments`, `outbox_events`) — как в ТЗ. DLQ — это очередь
  RabbitMQ, а не таблица; отдельных таблиц под идемпотентность/webhook-DLQ не заводил.
- **Единый механизм ретраев**: повтор доставки webhook идёт через ту же брокерную
  retry-лестницу (а не вторую систему вроде планировщика) — это проще и наблюдаемее.
- **Деньги** — `NUMERIC(19,2)`/`Decimal`, в JSON отдаются строкой (без потери точности).
- **enum статуса** — `VARCHAR + CHECK` (`native_enum=False`), чтобы не возиться с `ALTER TYPE`
  нативного PG-enum в миграциях.
- **Webhook**: любой не-2xx/таймаут трактуется как техническая неудача (→ retry/DLQ). В
  проде осмысленно различать перманентные 4xx, но для наглядности demo поведение единообразно.

## Дальнейшие улучшения

Rate-limiting per API-key; circuit breaker на webhook; OpenTelemetry-трейсинг;
кластер RabbitMQ + реплика PostgreSQL; периодическая очистка опубликованных outbox-строк;
ротация `WEBHOOK_SECRET` (versioned signatures); алёрт на рост `payments.dlq`.
