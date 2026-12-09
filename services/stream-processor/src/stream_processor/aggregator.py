"""Event-time bar aggregation with watermarks: decides *when* a bar is done.

Two knobs, the same ones Flink and Beam expose:

* out_of_orderness: how far behind the newest trade we still expect stragglers. The
  watermark is "newest event time seen minus out_of_orderness". A minute's bar is
  emitted once the watermark passes the end of that minute.
* allowed_lateness: how long an emitted bar stays in memory so a late trade can still
  update it. The bar is re-emitted with the trade included, and the DB upsert overwrites
  the earlier version. After that, the bar is evicted and later trades are "too late".

Watermarks are tracked per symbol. Each symbol's trades come from one partition in order,
so one symbol racing ahead (or a partition catching up after a restart) can never make
another symbol's trades look late. The cost: a symbol that stops trading never advances
its own watermark, so the caller must close idle bars with advance_watermark() using the
wall clock.
"""

import dataclasses
from dataclasses import dataclass, field

from ingest_prices.models import Trade
from stream_processor.bars import NS_PER_MINUTE, Bar, minute_bucket

NS_PER_SECOND = 1_000_000_000
DEFAULT_OUT_OF_ORDERNESS_NS = 2 * NS_PER_SECOND
DEFAULT_ALLOWED_LATENESS_NS = 5 * 60 * NS_PER_SECOND


@dataclass
class _Slot:
    bar: Bar
    emitted: bool = False


@dataclass
class AddResult:
    bars: list[Bar] = field(default_factory=list)  # bars to write now (new or revised)
    too_late: Trade | None = None  # set when the trade's bar was already evicted


class BarAggregator:
    def __init__(
        self,
        *,
        out_of_orderness_ns: int = DEFAULT_OUT_OF_ORDERNESS_NS,
        allowed_lateness_ns: int = DEFAULT_ALLOWED_LATENESS_NS,
    ) -> None:
        if out_of_orderness_ns < 0 or allowed_lateness_ns < 0:
            raise ValueError("out_of_orderness_ns and allowed_lateness_ns must be >= 0")
        self.out_of_orderness_ns = out_of_orderness_ns
        self.allowed_lateness_ns = allowed_lateness_ns
        self._watermarks: dict[str, int] = {}
        self._slots: dict[str, dict[int, _Slot]] = {}  # symbol -> bucket_ns -> slot
        self.too_late_count = 0

    def watermark(self, symbol: str) -> int | None:
        return self._watermarks.get(symbol)

    @property
    def bars_in_memory(self) -> int:
        return sum(len(slots) for slots in self._slots.values())

    def add(self, trade: Trade) -> AddResult:
        symbol = trade.symbol
        bucket = minute_bucket(trade.ts_ns)
        watermark = self._watermarks.get(symbol)

        # 1. Too late? Its bar has already been evicted (or would have been).
        if watermark is not None and bucket + NS_PER_MINUTE + self.allowed_lateness_ns <= watermark:
            self.too_late_count += 1
            return AddResult(too_late=trade)

        # 2. Fold the trade into its bar, creating the bar if needed.
        slots = self._slots.setdefault(symbol, {})
        slot = slots.get(bucket)
        if slot is None:
            slots[bucket] = slot = _Slot(Bar.from_trade(trade))
        else:
            slot.bar.add(trade)

        result = AddResult()
        if slot.emitted:  # a late trade updated a bar we already wrote: write it again
            result.bars.append(dataclasses.replace(slot.bar))

        # 3. Move this symbol's watermark forward and close whatever it passed.
        result.bars.extend(self.advance_watermark(symbol, trade.ts_ns - self.out_of_orderness_ns))
        return result

    def advance_watermark(self, symbol: str, watermark_ns: int) -> list[Bar]:
        """Raise a symbol's watermark (it never moves backwards) and emit closed bars.

        Called by add() for every trade, and by the consumer with the wall clock so a
        symbol that has gone quiet still gets its last bar emitted.
        """
        current = self._watermarks.get(symbol)
        if current is None or watermark_ns > current:
            self._watermarks[symbol] = current = watermark_ns

        emitted: list[Bar] = []
        slots = self._slots.get(symbol, {})
        for bucket in sorted(slots):
            slot = slots[bucket]
            end = bucket + NS_PER_MINUTE
            if not slot.emitted and end <= current:
                slot.emitted = True
                emitted.append(dataclasses.replace(slot.bar))  # copy: the slot may change later
            if end + self.allowed_lateness_ns <= current:
                del slots[bucket]  # no further updates accepted for this minute
        if not slots:
            self._slots.pop(symbol, None)
        return emitted
