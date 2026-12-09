import itertools
from decimal import Decimal

import pytest

from ingest_prices.models import Trade
from stream_processor.bars import NS_PER_MINUTE, Bar, bars_from_trades, minute_bucket

T0 = 1_732_631_400 * 1_000_000_000  # 2024-11-26 14:30:00 UTC, a minute boundary
SECOND = 1_000_000_000


def trade(price: str, size: int, ts_ns: int, trade_id: int = 0, symbol: str = "AAPL") -> Trade:
    return Trade(
        type="t",
        symbol=symbol,
        trade_id=trade_id,
        exchange="V",
        price=Decimal(price),
        size=size,
        ts_ns=ts_ns,
        tape="C",
    )


# open 10 -> high 12 -> low 9 -> close 11, all inside 14:30
MINUTE = [
    trade("10.00", 100, T0 + 1 * SECOND, trade_id=1),
    trade("12.00", 50, T0 + 20 * SECOND, trade_id=2),
    trade("9.00", 200, T0 + 40 * SECOND, trade_id=3),
    trade("11.00", 150, T0 + 59 * SECOND, trade_id=4),
]


def test_minute_bucket_boundaries() -> None:
    assert minute_bucket(T0) == T0
    assert minute_bucket(T0 + NS_PER_MINUTE - 1) == T0  # 14:30:59.999999999
    assert minute_bucket(T0 + NS_PER_MINUTE) == T0 + NS_PER_MINUTE  # 14:31:00 is a new bar


def test_single_trade_bar() -> None:
    bar = Bar.from_trade(trade("10.50", 100, T0 + 5 * SECOND))
    assert (bar.open, bar.high, bar.low, bar.close) == (Decimal("10.50"),) * 4
    assert (bar.volume, bar.trade_count, bar.bucket_ns) == (100, 1, T0)
    assert bar.vwap == Decimal("10.50")


def test_ohlcv_and_vwap() -> None:
    [bar] = bars_from_trades(MINUTE).values()
    assert (bar.open, bar.high, bar.low, bar.close) == (
        Decimal("10.00"),
        Decimal("12.00"),
        Decimal("9.00"),
        Decimal("11.00"),
    )
    assert bar.volume == 500
    assert bar.trade_count == 4
    # (10*100 + 12*50 + 9*200 + 11*150) / 500 = 5050 / 500
    assert bar.vwap == Decimal("10.1")


def test_arrival_order_does_not_change_the_bar() -> None:
    expected = bars_from_trades(MINUTE)
    for order in itertools.permutations(MINUTE):
        assert bars_from_trades(order) == expected


def test_same_timestamp_ties_break_on_trade_id() -> None:
    a = trade("10.00", 1, T0, trade_id=7)
    b = trade("20.00", 1, T0, trade_id=8)
    for order in ([a, b], [b, a]):
        [bar] = bars_from_trades(order).values()
        assert (bar.open, bar.close) == (Decimal("10.00"), Decimal("20.00"))


def test_groups_by_symbol_and_minute() -> None:
    bars = bars_from_trades(
        [
            trade("1", 1, T0, symbol="AAPL"),
            trade("2", 1, T0 + 30 * SECOND, symbol="AAPL"),
            trade("3", 1, T0 + NS_PER_MINUTE, symbol="AAPL"),  # next minute
            trade("4", 1, T0, symbol="MSFT"),
        ]
    )
    assert set(bars) == {("AAPL", T0), ("AAPL", T0 + NS_PER_MINUTE), ("MSFT", T0)}
    assert bars[("AAPL", T0)].trade_count == 2


def test_add_rejects_trade_from_another_bar() -> None:
    bar = Bar.from_trade(trade("1", 1, T0))
    with pytest.raises(ValueError, match="does not belong"):
        bar.add(trade("1", 1, T0 + NS_PER_MINUTE))
    with pytest.raises(ValueError, match="does not belong"):
        bar.add(trade("1", 1, T0, symbol="MSFT"))


def test_zero_volume_has_no_vwap() -> None:
    assert Bar.from_trade(trade("10", 0, T0)).vwap is None
