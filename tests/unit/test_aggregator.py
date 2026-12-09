from decimal import Decimal

import pytest

from ingest_prices.models import Trade
from stream_processor.aggregator import BarAggregator
from stream_processor.bars import NS_PER_MINUTE

T0 = 1_732_631_400 * 1_000_000_000  # 14:30:00, a minute boundary
S = 1_000_000_000  # one second
LATENESS = 5 * 60 * S

_ids = iter(range(1, 1_000_000))


def trade(seconds: float, price: str = "10", size: int = 1, symbol: str = "AAPL") -> Trade:
    return Trade(
        type="t",
        symbol=symbol,
        trade_id=next(_ids),
        exchange="V",
        price=Decimal(price),
        size=size,
        ts_ns=T0 + int(seconds * S),
        tape="C",
    )


@pytest.fixture
def agg() -> BarAggregator:
    return BarAggregator(out_of_orderness_ns=2 * S, allowed_lateness_ns=LATENESS)


def test_bar_waits_for_watermark_to_pass_minute_end(agg: BarAggregator) -> None:
    assert agg.add(trade(10)).bars == []
    assert agg.add(trade(50)).bars == []
    # 14:31:01 -> watermark 14:30:59: the 14:30 minute isn't over yet
    assert agg.add(trade(61)).bars == []
    # 14:31:03 -> watermark 14:31:01: 14:30 is closed
    [bar] = agg.add(trade(63)).bars
    assert (bar.bucket_ns, bar.trade_count) == (T0, 2)  # 14:31:01 and :03 are the next bar


def test_straggler_within_out_of_orderness_is_in_the_first_emission(agg: BarAggregator) -> None:
    agg.add(trade(10, price="10"))
    agg.add(trade(61))  # watermark 14:30:59
    agg.add(trade(59, price="99"))  # arrives late, but before the bar closed
    [bar] = agg.add(trade(65)).bars
    assert bar.trade_count == 2  # :10 and the :59 straggler
    assert bar.close == Decimal("99")  # latest by event time, not arrival


def test_late_trade_revises_an_emitted_bar(agg: BarAggregator) -> None:
    agg.add(trade(10, price="10"))
    [first] = agg.add(trade(70)).bars
    assert first.high == Decimal("10")

    result = agg.add(trade(30, price="50"))  # 14:30:30 arrives after 14:30 was emitted
    [revised] = result.bars
    assert (revised.bucket_ns, revised.high, revised.trade_count) == (T0, Decimal("50"), 2)
    assert first.high == Decimal("10")  # emitted bars are copies, never mutated afterwards


def test_trade_after_allowed_lateness_is_too_late(agg: BarAggregator) -> None:
    agg.add(trade(10))
    agg.add(trade(60 + 5 * 60 + 3))  # watermark is 5 min past the end of 14:30
    late = trade(20)

    result = agg.add(late)

    assert result.too_late == late
    assert result.bars == []
    assert agg.too_late_count == 1


def test_emitted_bars_are_evicted_after_allowed_lateness(agg: BarAggregator) -> None:
    agg.add(trade(10))
    agg.add(trade(70))
    assert agg.bars_in_memory == 2  # 14:30 (emitted, kept for late trades) + 14:31 (open)
    agg.add(trade(60 + 5 * 60 + 3))
    assert agg.bars_in_memory == 2  # 14:31 + 14:36; 14:30 is gone


def test_symbols_have_independent_watermarks(agg: BarAggregator) -> None:
    agg.add(trade(10, symbol="AAPL"))
    # MSFT racing an hour ahead must not close AAPL's bar or make AAPL trades late
    agg.add(trade(3600, symbol="MSFT"))
    assert agg.add(trade(20, symbol="AAPL")).too_late is None
    [bar] = agg.add(trade(70, symbol="AAPL")).bars
    assert (bar.symbol, bar.trade_count) == ("AAPL", 2)


def test_advance_watermark_closes_idle_bars(agg: BarAggregator) -> None:
    agg.add(trade(10))
    # No more AAPL trades; the consumer advances the watermark with the wall clock
    [bar] = agg.advance_watermark("AAPL", T0 + NS_PER_MINUTE)
    assert bar.bucket_ns == T0
    assert agg.advance_watermark("AAPL", T0) == []  # watermarks never move backwards


def test_first_trade_for_an_already_closed_minute_is_emitted_immediately(
    agg: BarAggregator,
) -> None:
    agg.add(trade(120))  # watermark 14:31:58
    [bar] = agg.add(trade(30)).bars  # first trade ever for 14:30, which already closed
    assert (bar.bucket_ns, bar.trade_count) == (T0, 1)


def test_rejects_negative_settings() -> None:
    with pytest.raises(ValueError, match=">= 0"):
        BarAggregator(out_of_orderness_ns=-1)
