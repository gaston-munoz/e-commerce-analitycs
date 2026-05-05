from __future__ import annotations

from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    postgres_dsn: str = model_config.get("POSTGRES_DSN", "postgresql://postgres:postgres@postgres:5432/postgres")
    postgres_pool_min: int = model_config.get("POSTGRES_POOL_MIN", 2)
    postgres_pool_max: int = model_config.get("POSTGRES_POOL_MAX", 10)

    broker: Literal["rabbitmq", "inmemory"] = model_config.get("BROKER", "rabbitmq")
    rabbitmq_url: str = model_config.get("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
    rabbitmq_queue: str = model_config.get("RABBITMQ_QUEUE", "events.queue")
    rabbitmq_exchange: str = model_config.get("RABBITMQ_EXCHANGE", "events.exchange")
    rabbitmq_dlx: str = model_config.get("RABBITMQ_DLX", "events.dlx")
    rabbitmq_dlq: str = model_config.get("RABBITMQ_DLQ", "events.dlq")

    consumer_batch_size: int = model_config.get("CONSUMER_BATCH_SIZE", 100)
    consumer_max_wait_ms: int = model_config.get("CONSUMER_MAX_WAIT_MS", 500)
    identity_tick_seconds: int = model_config.get("IDENTITY_TICK_SECONDS", 10)
    identity_batch_size: int = model_config.get("IDENTITY_BATCH_SIZE", 500)
    aggregation_tick_seconds: int = model_config.get("AGGREGATION_TICK_SECONDS", 60)
    
    ingestion_api_port: int = model_config.get("INGESTION_API_PORT", 8080)
    reporting_api_port: int = model_config.get("REPORTING_API_PORT", 8081)
    max_batch_size: int = model_config.get("MAX_BATCH_SIZE", 100)

    log_level: str = model_config.get("LOG_LEVEL", "INFO")
