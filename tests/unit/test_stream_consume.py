from decimal import Decimal

from ingest_prices.models import Envelope, Quote, Trade
from stream_processor.__main__ import parse_trade

TRADE = Trade.model_validate(
    {
        "T": "t",
        "S": "AAPL",
        "i": 1,
        "x": "V",
        "p": Decimal("234.81"),
        "s": 100,
        "c": ["@"],
        "t": "2024-11-26T14:30:00.012345678Z",
        "z": "C",
    }
)


def _envelope_bytes(event: Trade | Quote) -> bytes:
    return Envelope(source="test", received_at_ns=1, event=event).model_dump_json().encode()


def test_parses_trade_envelope() -> None:
    trade = parse_trade(_envelope_bytes(TRADE))
    assert trade == TRADE
    assert trade is not None
    assert trade.price == Decimal("234.81")  # exact decimal survives the round trip


def test_rejects_non_trade_and_garbage() -> None:
    quote = Quote.model_validate(
        {
            "T": "q",
            "S": "AAPL",
            "bx": "V",
            "bp": Decimal("1"),
            "bs": 1,
            "ax": "V",
            "ap": Decimal("2"),
            "as": 1,
            "t": "2024-11-26T14:30:00Z",
            "z": "C",
        }
    )
    assert parse_trade(_envelope_bytes(quote)) is None
    assert parse_trade(b"not json") is None
    assert parse_trade(None) is None
