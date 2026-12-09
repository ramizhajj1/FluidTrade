"""Runtime configuration, read from environment variables (and .env when run locally)."""

from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    kafka_bootstrap: str = "localhost:19092"
    # All copies of this service share one consumer group, so Redpanda splits the
    # partitions between them. A different group would get its own full copy of the stream.
    consumer_group: str = "stream-processor"

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
