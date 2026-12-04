"""Runtime configuration, read from environment variables (and .env when run locally)."""

from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

# Alpaca's free (Basic) plan caps a websocket connection at 30 symbols.
FREE_TIER_MAX_SYMBOLS = 30
TEST_STREAM_SYMBOL = "FAKEPACA"


class Feed(StrEnum):
    IEX = "iex"
    SIP = "sip"
    TEST = "test"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    alpaca_key_id: SecretStr | None = None
    alpaca_secret_key: SecretStr | None = None
    alpaca_stream_base_url: str = "wss://stream.data.alpaca.markets/v2"

    feed: Feed = Feed.IEX
    # NoDecode: read SYMBOLS=AAPL,MSFT as a plain string; the validator below splits it.
    symbols: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["AAPL", "MSFT"])
    max_symbols: int = FREE_TIER_MAX_SYMBOLS

    kafka_bootstrap: str = "localhost:19092"
    topic_partitions: int = Field(default=6, ge=1)
    topic_replication_factor: int = Field(default=1, ge=1)  # 1 is dev-only; 3 in prod

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    @field_validator("symbols", mode="before")
    @classmethod
    def _split_symbols(cls, value: object) -> object:
        if isinstance(value, str):
            return [s.strip().upper() for s in value.split(",") if s.strip()]
        return value

    @model_validator(mode="after")
    def _check_symbol_limit(self) -> Self:
        if not self.symbols:
            raise ValueError("SYMBOLS must contain at least one symbol")
        if len(self.symbols) > self.max_symbols:
            raise ValueError(
                f"{len(self.symbols)} symbols configured but the plan allows {self.max_symbols}"
            )
        return self

    def stream_url(self, feed: Feed) -> str:
        return f"{self.alpaca_stream_base_url.rstrip('/')}/{feed.value}"

    def symbols_for(self, feed: Feed) -> list[str]:
        # The test stream only publishes the synthetic FAKEPACA symbol.
        return [TEST_STREAM_SYMBOL] if feed is Feed.TEST else self.symbols
