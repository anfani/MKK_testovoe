from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://app:app@localhost:5432/payments"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    api_key: str = "supersecret"

    webhook_timeout_seconds: float = 5.0
    retry_delays_seconds: tuple[int, ...] = (2, 4, 8)
    outbox_poll_interval_seconds: float = 1.0
    outbox_batch_size: int = 10

    gateway_min_delay_seconds: float = 2.0
    gateway_max_delay_seconds: float = 5.0
    gateway_success_rate: float = 0.9

    @property
    def max_retries(self) -> int:
        return len(self.retry_delays_seconds)


@lru_cache
def get_settings() -> Settings:
    return Settings()
