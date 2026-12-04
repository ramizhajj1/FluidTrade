"""Pydantic models for Alpaca stock stream messages.

Alpaca uses one-letter keys ("S", "p", "bp"...). The models accept those via aliases and
expose readable field names. Downstream topics carry the readable names, so consumers
never need to know Alpaca's wire format.

Two precision decisions:
* Prices are Decimal. Frames are decoded with json.loads(parse_float=Decimal), so a price
  is never a binary float, and it is serialized as a JSON string ("234.81").
* Timestamps are int nanoseconds since the epoch (``ts_ns``). Alpaca sends RFC-3339 with
  nanosecond precision, and Python's datetime would truncate to microseconds.
"""

import re
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, TypeAdapter

_RFC3339 = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$")


def parse_rfc3339_ns(value: object) -> int:
    """Parse an RFC-3339 timestamp (up to nanosecond precision) into epoch nanoseconds."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if not isinstance(value, str):
        raise ValueError("timestamp must be an RFC-3339 string")
    match = _RFC3339.match(value)
    if match is None:
        raise ValueError(f"not an RFC-3339 timestamp: {value!r}")
    whole, frac, tz = match.groups()
    offset = "+00:00" if tz == "Z" else tz
    seconds = int(datetime.fromisoformat(whole + offset).timestamp())
    nanos = int(frac.ljust(9, "0")) if frac else 0
    return seconds * 1_000_000_000 + nanos


TimestampNs = Annotated[int, BeforeValidator(parse_rfc3339_ns)]
Price = Annotated[Decimal, Field(ge=0)]


class _AlpacaModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True, frozen=True, extra="ignore")


# ---------- market data ----------


class Trade(_AlpacaModel):
    type: Literal["t"] = Field(alias="T")
    symbol: str = Field(alias="S", min_length=1)
    trade_id: int = Field(alias="i")
    exchange: str = Field(alias="x")
    price: Price = Field(alias="p", gt=0)
    size: int = Field(alias="s", ge=0)
    conditions: list[str] = Field(default_factory=list, alias="c")
    ts_ns: TimestampNs = Field(alias="t")
    tape: str = Field(alias="z")


class Quote(_AlpacaModel):
    type: Literal["q"] = Field(alias="T")
    symbol: str = Field(alias="S", min_length=1)
    ask_exchange: str = Field(alias="ax")
    ask_price: Price = Field(alias="ap")  # 0 means "no ask" on IEX
    ask_size: int = Field(alias="as", ge=0)  # round lots
    bid_exchange: str = Field(alias="bx")
    bid_price: Price = Field(alias="bp")
    bid_size: int = Field(alias="bs", ge=0)
    conditions: list[str] = Field(default_factory=list, alias="c")
    ts_ns: TimestampNs = Field(alias="t")
    tape: str = Field(alias="z")


class TradeCorrection(_AlpacaModel):
    type: Literal["c"] = Field(alias="T")
    symbol: str = Field(alias="S", min_length=1)
    exchange: str = Field(alias="x")
    orig_trade_id: int = Field(alias="oi")
    orig_price: Price = Field(alias="op")
    orig_size: int = Field(alias="os", ge=0)
    orig_conditions: list[str] = Field(default_factory=list, alias="oc")
    corr_trade_id: int = Field(alias="ci")
    corr_price: Price = Field(alias="cp")
    corr_size: int = Field(alias="cs", ge=0)
    corr_conditions: list[str] = Field(default_factory=list, alias="cc")
    ts_ns: TimestampNs = Field(alias="t")
    tape: str = Field(alias="z")


class TradeCancel(_AlpacaModel):
    type: Literal["x"] = Field(alias="T")
    symbol: str = Field(alias="S", min_length=1)
    trade_id: int = Field(alias="i")
    exchange: str = Field(alias="x")
    price: Price = Field(alias="p")
    size: int = Field(alias="s", ge=0)
    action: Literal["C", "E"] = Field(alias="a")  # C = cancel, E = error
    ts_ns: TimestampNs = Field(alias="t")
    tape: str = Field(alias="z")


# ---------- control ----------


class SuccessMsg(_AlpacaModel):
    type: Literal["success"] = Field(alias="T")
    msg: str


class ErrorMsg(_AlpacaModel):
    type: Literal["error"] = Field(alias="T")
    code: int
    msg: str = ""


class SubscriptionMsg(_AlpacaModel):
    model_config = ConfigDict(populate_by_name=True, frozen=True, extra="allow")
    type: Literal["subscription"] = Field(alias="T")
    trades: list[str] = Field(default_factory=list)
    quotes: list[str] = Field(default_factory=list)


DataEvent = Trade | Quote | TradeCorrection | TradeCancel
ControlMsg = SuccessMsg | ErrorMsg | SubscriptionMsg
AlpacaMessage = Annotated[DataEvent | ControlMsg, Field(discriminator="type")]

_message_adapter: TypeAdapter[DataEvent | ControlMsg] = TypeAdapter(AlpacaMessage)


def parse_message(item: dict[str, Any]) -> DataEvent | ControlMsg:
    """Validate one element of an Alpaca frame. Raises pydantic.ValidationError."""
    return _message_adapter.validate_python(item)


# ---------- outbound ----------


class Envelope(BaseModel):
    """What we publish to Redpanda: the normalized event plus ingest metadata."""

    model_config = ConfigDict(frozen=True)

    source: str  # e.g. "alpaca-iex", "alpaca-test", "replay"
    received_at_ns: int  # when our process received the frame (for latency metrics)
    event: Annotated[DataEvent, Field(discriminator="type")]
