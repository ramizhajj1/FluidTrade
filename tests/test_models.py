from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from fluidtrade.models import Trade, TradeMessage

ALPACA_TRADE = {
    "T": "t",
    "S": "AAPL",
    "i": 96921,
    "x": "V",
    "p": Decimal("126.55"),
    "s": 1,
    "c": ["@", "I"],
    "t": "2021-02-22T15:51:44.208123456Z",
    "z": "C",
}


def test_reads_alpaca_short_keys() -> None:
    trade = Trade.model_validate(ALPACA_TRADE)
    assert trade.symbol == "AAPL"
    assert trade.trade_id == 96921
    assert trade.price == Decimal("126.55")
    # Nanoseconds are cut to microseconds, which is all PostgreSQL stores anyway.
    assert trade.timestamp == datetime(2021, 2, 22, 15, 51, 44, 208123, tzinfo=UTC)


def test_message_round_trips_through_json() -> None:
    trade = Trade.model_validate(ALPACA_TRADE)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    message = TradeMessage(**trade.model_dump(), received_at=now, source="test")

    text = message.model_dump_json()

    assert '"price":"126.55"' in text  # exact decimal, sent as a string
    assert '"S"' not in text  # readable names on our topic
    assert TradeMessage.model_validate_json(text) == message


@pytest.mark.parametrize(
    "bad",
    [
        {**ALPACA_TRADE, "p": "not-a-price"},
        {**ALPACA_TRADE, "p": Decimal(0)},
        {**ALPACA_TRADE, "s": 0},
        {k: v for k, v in ALPACA_TRADE.items() if k != "S"},
    ],
)
def test_rejects_invalid_trades(bad: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Trade.model_validate(bad)
