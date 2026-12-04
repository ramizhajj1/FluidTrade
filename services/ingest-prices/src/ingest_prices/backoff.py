"""Exponential backoff with full jitter.

Full jitter (delay = uniform(0, min(cap, base * 2**attempt))) spreads reconnects out,
so many clients that dropped at the same moment don't all reconnect at once.
See the AWS Architecture Blog post "Exponential Backoff And Jitter".
"""

import random
from dataclasses import dataclass, field

_MAX_EXPONENT = 32  # keep 2**attempt from overflowing a float after a long outage


@dataclass
class Backoff:
    base_s: float = 1.0
    cap_s: float = 60.0
    rng: random.Random = field(default_factory=random.Random)
    attempt: int = 0

    def ceiling(self) -> float:
        return min(self.cap_s, self.base_s * 2.0 ** min(self.attempt, _MAX_EXPONENT))

    def next_delay(self) -> float:
        delay = self.rng.uniform(0, self.ceiling())
        self.attempt += 1
        return delay

    def reset(self) -> None:
        self.attempt = 0
