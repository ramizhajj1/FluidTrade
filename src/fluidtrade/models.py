"""Trade: the one message type this pipeline cares about."""

from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field


class Trade(BaseModel):
    """One trade.

    Alpaca sends short keys ({"S": "AAPL", "p": 234.81, ...}). The aliases map them to
    readable names. validate_by_name also accepts the readable names, so the same model
    reads both Alpaca's messages and our own trades.raw topic.
    """

    model_config = ConfigDict(validate_by_name=True)

    symbol: str = Field(alias="S", min_length=1)
    trade_id: int = Field(alias="i")
    exchange: str = Field(alias="x")
    price: Decimal = Field(alias="p", gt=0)  # Decimal, never float, for money
    size: int = Field(alias="s", gt=0)
    conditions: list[str] = Field(default=[], alias="c")
    timestamp: datetime = Field(alias="t")  # when the trade happened at the exchange
    tape: str = Field(alias="z")


class TradeMessage(Trade):
    """What we publish to trades.raw: the trade, plus when and where we got it."""

    received_at: datetime  # when ingest received it; minus `timestamp` = pipeline latency
    source: str  # "alpaca-iex", "alpaca-test" or "replay"
