"""1-minute OHLCV bars: pure logic, no I/O.

Kept free of Kafka and the database on purpose: the trickiest rules (minute boundaries,
out-of-order trades, ties) are all here, and they can be tested exhaustively in
milliseconds. The consumer and DB writer just feed trades in and take bars out.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal

from ingest_prices.models import Trade

NS_PER_MINUTE = 60 * 1_000_000_000


def minute_bucket(ts_ns: int) -> int:
    """Start of the minute containing ts_ns: 14:30:59.999999999 -> 14:30:00."""
    return ts_ns - ts_ns % NS_PER_MINUTE


def _order_key(trade: Trade) -> tuple[int, int]:
    # Event time first, trade id as the tie-breaker. Using a total order (rather than
    # arrival order) means the same trades always produce the same bar, however
    # Redpanda or a replay happened to deliver them.
    return (trade.ts_ns, trade.trade_id)


@dataclass(slots=True)
class Bar:
    """One symbol's activity for one minute, updated incrementally as trades arrive."""

    symbol: str
    bucket_ns: int  # start of the minute, epoch nanoseconds
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    trade_count: int
    notional: Decimal  # sum(price * size); VWAP = notional / volume
    first_key: tuple[int, int]  # order key of the trade that set `open`
    last_key: tuple[int, int]  # order key of the trade that set `close`

    @classmethod
    def from_trade(cls, trade: Trade) -> "Bar":
        key = _order_key(trade)
        return cls(
            symbol=trade.symbol,
            bucket_ns=minute_bucket(trade.ts_ns),
            open=trade.price,
            high=trade.price,
            low=trade.price,
            close=trade.price,
            volume=trade.size,
            trade_count=1,
            notional=trade.price * trade.size,
            first_key=key,
            last_key=key,
        )

    def add(self, trade: Trade) -> None:
        if trade.symbol != self.symbol or minute_bucket(trade.ts_ns) != self.bucket_ns:
            raise ValueError(
                f"trade {trade.symbol}@{trade.ts_ns} does not belong to bar "
                f"{self.symbol}@{self.bucket_ns}"
            )
        self.high = max(self.high, trade.price)
        self.low = min(self.low, trade.price)
        self.volume += trade.size
        self.trade_count += 1
        self.notional += trade.price * trade.size

        # Open and close follow event time, not arrival order: an earlier trade that
        # arrives late still becomes the open.
        key = _order_key(trade)
        if key < self.first_key:
            self.open, self.first_key = trade.price, key
        if key > self.last_key:
            self.close, self.last_key = trade.price, key

    @property
    def vwap(self) -> Decimal | None:
        return self.notional / self.volume if self.volume else None


BarKey = tuple[str, int]  # (symbol, bucket_ns)


def bars_from_trades(trades: Iterable[Trade]) -> dict[BarKey, Bar]:
    """Group trades into bars by (symbol, minute). Order of `trades` doesn't matter."""
    bars: dict[BarKey, Bar] = {}
    for trade in trades:
        key = (trade.symbol, minute_bucket(trade.ts_ns))
        bar = bars.get(key)
        if bar is None:
            bars[key] = Bar.from_trade(trade)
        else:
            bar.add(trade)
    return bars
