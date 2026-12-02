from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://mintbridge:mintbridge@localhost:5432/mintbridge"
    redis_url: str = "redis://localhost:6379/0"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"

    db_pool_size: int = 20
    db_max_overflow: int = 20

    # FX quotes
    quote_ttl_seconds: int = 15 * 60

    # Idempotency
    idempotency_cache_ttl_seconds: int = 24 * 3600

    # Settlement worker
    max_settlement_attempts: int = 5
    retry_base_delay_seconds: float = 1.0
    retry_max_delay_seconds: float = 60.0
    gateway_timeout_seconds: float = 3.0
    gateway_success_rate: float = 0.70
    gateway_decline_rate: float = 0.10  # permanent failure; the rest is transient/timeout
    gateway_timeout_rate: float = 0.10
    republish_after_seconds: int = 30

    # Webhooks
    webhook_max_attempts: int = 6
    webhook_signature_tolerance_seconds: int = 300
    webhook_timeout_seconds: float = 5.0
    allow_insecure_webhooks: bool = False  # http:// only for local dev

    # Observability
    log_level: str = "INFO"
    worker_metrics_port: int = 9100

    # Reconciliation assistant
    review_confidence_threshold: float = 0.7


@lru_cache
def get_settings() -> Settings:
    return Settings()
