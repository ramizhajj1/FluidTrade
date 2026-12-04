from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from ingest_prices.models import (
    ErrorMsg,
    Quote,
    SubscriptionMsg,
    Trade,
    TradeCancel,
    TradeCorrection,
    parse_message,
    parse_rfc3339_ns,
)

TRADE: dict[str, Any] = {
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


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1970-01-01T00:00:00Z", 0),
        ("1970-01-01T00:00:01.5Z", 1_500_000_000),
        ("1970-01-01T00:00:00.000000001Z", 1),
        ("2021-02-22T15:51:44.208123456Z", 1_614_009_104_208_123_456),
        ("1970-01-01T01:00:00+01:00", 0),
        (42, 42),
    ],
)
def test_parse_rfc3339_ns(value: object, expected: int) -> None:
    assert parse_rfc3339_ns(value) == expected


@pytest.mark.parametrize("bad", ["2021-02-22 15:51:44Z", "yesterday", "", None, True])
def test_parse_rfc3339_ns_rejects_garbage(bad: object) -> None:
    with pytest.raises(ValueError, match="timestamp"):
        parse_rfc3339_ns(bad)


def test_trade_aliases_and_precision() -> None:
    msg = parse_message(TRADE)
    assert isinstance(msg, Trade)
    assert msg.symbol == "AAPL"
    assert msg.trade_id == 96921
    assert msg.price == Decimal("126.55")
    assert msg.ts_ns % 1_000_000_000 == 208_123_456  # nanoseconds survive


def test_trade_serializes_with_readable_names_and_string_price() -> None:
    dumped = Trade.model_validate(TRADE).model_dump(mode="json")
    assert dumped["symbol"] == "AAPL"
    assert dumped["price"] == "126.55"
    assert "S" not in dumped


def test_quote() -> None:
    msg = parse_message(
        {
            "T": "q",
            "S": "AMD",
            "bx": "V",
            "bp": Decimal("87.66"),
            "bs": 1,
            "ax": "V",
            "ap": Decimal("87.68"),
            "as": 4,
            "c": ["R"],
            "t": "2021-02-22T15:51:45.3355677Z",
            "z": "C",
        }
    )
    assert isinstance(msg, Quote)
    assert (msg.bid_price, msg.ask_price, msg.ask_size) == (Decimal("87.66"), Decimal("87.68"), 4)


def test_correction_and_cancel() -> None:
    corr = parse_message(
        {
            "T": "c",
            "S": "EEM",
            "x": "M",
            "oi": 52983525033527,
            "op": Decimal("39.1582"),
            "os": 440000,
            "oc": [" ", "7", "V"],
            "ci": 52983525034326,
            "cp": Decimal("39.1809"),
            "cs": 440000,
            "cc": [" ", "7", "V"],
            "t": "2023-04-06T14:24:12.380706Z",
            "z": "B",
        }
    )
    assert isinstance(corr, TradeCorrection)
    assert corr.orig_trade_id == 52983525033527
    assert corr.corr_price == Decimal("39.1809")

    cancel = parse_message({**TRADE, "T": "x", "a": "C"})
    assert isinstance(cancel, TradeCancel)
    assert cancel.action == "C"


def test_control_messages() -> None:
    err = parse_message({"T": "error", "code": 402, "msg": "auth failed"})
    assert isinstance(err, ErrorMsg)
    assert err.code == 402

    sub = parse_message({"T": "subscription", "trades": ["AAPL"], "quotes": [], "bars": []})
    assert isinstance(sub, SubscriptionMsg)
    assert sub.trades == ["AAPL"]


@pytest.mark.parametrize(
    "bad",
    [
        {**TRADE, "p": "not-a-price"},
        {**TRADE, "p": Decimal(0)},  # trades must have a positive price
        {**TRADE, "s": -1},
        {k: v for k, v in TRADE.items() if k != "S"},
        {**TRADE, "T": "b"},  # bars aren't subscribed; unknown types are rejected
        {"no": "type"},
    ],
)
def test_invalid_messages_raise(bad: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        parse_message(bad)
