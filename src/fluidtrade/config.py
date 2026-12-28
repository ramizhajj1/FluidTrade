"""Settings, read from environment variables or the .env file."""

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # SecretStr hides the value if the settings object is ever printed or logged.
    alpaca_key_id: SecretStr = SecretStr("")
    alpaca_secret_key: SecretStr = SecretStr("")
    symbols: str = "AAPL,MSFT"  # comma-separated; the free tier allows up to 30

    kafka_bootstrap: str = "localhost:19092"
    # Dev-only password, same as in infra/docker-compose.yml, so not a secret.
    database_url: str = "postgresql://fluidtrade:fluidtrade-dev-only@localhost:5432/marketdata"
    log_level: str = "INFO"
