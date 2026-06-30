"""Конфигурация сервиса (12-factor): всё из переменных окружения / .env."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Единая типизированная конфигурация. Падает на старте, если нет обязательных полей."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Окружение
    app_env: str = "development"
    log_level: str = "INFO"
    json_logs: bool = False

    # Безопасность
    api_key: str = Field(min_length=1)
    webhook_secret: str = Field(min_length=1)

    # Инфраструктура
    database_url: str = "postgresql+asyncpg://payments:payments@postgres:5432/payments"
    rabbitmq_url: str = "amqp://guest:guest@rabbitmq:5672/"

    # Outbox dispatcher
    outbox_poll_interval: float = 1.0
    outbox_idle_interval: float = 2.0
    outbox_batch_size: int = 100

    # Эмуляция обработки
    processing_min_seconds: float = 2.0
    processing_max_seconds: float = 5.0
    processing_success_rate: float = 0.9

    # Retry / DLQ
    max_processing_attempts: int = 3
    retry_ttls_ms: list[int] = [5000, 25000]

    # Webhook
    webhook_timeout_seconds: float = 10.0
    webhook_max_attempts_tracked: int = 20

    # Порт, на котором consumer-процесс публикует свои Prometheus-метрики
    consumer_metrics_port: int = 8001

    @field_validator("retry_ttls_ms", mode="before")
    @classmethod
    def _parse_ttls(cls, v: object) -> object:
        """Позволяет задавать список через запятую: RETRY_TTLS_MS=5000,25000."""
        if isinstance(v, str):
            return [int(x.strip()) for x in v.split(",") if x.strip()]
        return v

    @property
    def is_production(self) -> bool:
        return self.app_env.lower() in {"production", "prod"}

    @property
    def use_json_logs(self) -> bool:
        return self.json_logs or self.is_production


@lru_cache
def get_settings() -> Settings:
    """Singleton-конфигурация (кэшируется на процесс)."""
    return Settings()  # type: ignore[call-arg]
