from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    api_key: SecretStr = Field(min_length=16)
    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    rabbitmq_url: str = "amqp://payments:payments@localhost:5672/"
    allow_private_webhooks: bool = False


PAYMENT_CONCURRENCY = 16
DB_POOL_SIZE = 10
POLL_INTERVAL = 0.25
MAX_ATTEMPTS = 3
PAYMENT_LEASE_SECONDS = 30
GATEWAY_TIMEOUT = 10
DELIVERY_LEASE_SECONDS = 30
PUBLISH_TIMEOUT = 5
WEBHOOK_TIMEOUT = 5
OUTBOX_BATCH_SIZE = 16
WEBHOOK_CONCURRENCY = 8


def retry_delay(attempt: int) -> int:
    return 2 ** (attempt - 1)
