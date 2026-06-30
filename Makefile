.DEFAULT_GOAL := help
PYTHON ?= python
COMPOSE ?= docker compose
# На Docker Desktop (Windows/macOS) Ryuk-контейнер testcontainers иногда не отдаёт порт —
# отключаем его для интеграционных тестов.
TEST_ENV = TESTCONTAINERS_RYUK_DISABLED=true

.PHONY: help up down logs ps migrate test test-unit test-integration lint fmt typecheck check clean demo

help:  ## Показать список команд
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

up:  ## Поднять весь стек (build + up -d)
	$(COMPOSE) up -d --build

down:  ## Остановить стек и удалить volume'ы
	$(COMPOSE) down -v

logs:  ## Логи всех сервисов (follow)
	$(COMPOSE) logs -f

ps:  ## Статус контейнеров
	$(COMPOSE) ps

migrate:  ## Применить миграции в работающем api-контейнере
	$(COMPOSE) exec api alembic upgrade head

test:  ## Все тесты (unit + integration на testcontainers; нужен Docker)
	$(TEST_ENV) $(PYTHON) -m pytest

test-unit:  ## Только быстрые unit-тесты (без контейнеров)
	$(PYTHON) -m pytest tests/unit

test-integration:  ## Только интеграционные тесты
	$(TEST_ENV) $(PYTHON) -m pytest tests/integration

lint:  ## Проверка стиля (ruff)
	$(PYTHON) -m ruff check src tests tools

fmt:  ## Автоформат + автофиксы (ruff)
	$(PYTHON) -m ruff format src tests tools
	$(PYTHON) -m ruff check --fix src tests tools

typecheck:  ## Проверка типов (mypy)
	$(PYTHON) -m mypy src

check: lint typecheck test  ## Полный прогон проверок

demo:  ## Пример: создать платёж (стек должен быть поднят)
	curl -s -X POST http://localhost:8000/api/v1/payments \
	  -H "X-API-Key: $${API_KEY:-dev-secret-api-key}" \
	  -H "Idempotency-Key: demo-$$(date +%s)" \
	  -H "Content-Type: application/json" \
	  -d '{"amount":"199.99","currency":"RUB","description":"order #42","metadata":{"order_id":"42"},"webhook_url":"http://webhook-sink:9000/sink"}'
	@echo

clean:  ## Удалить кэши инструментов
	rm -rf .pytest_cache .ruff_cache .mypy_cache **/__pycache__
