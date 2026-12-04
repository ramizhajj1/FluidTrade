import random

from ingest_prices.backoff import Backoff


def test_ceiling_doubles_then_caps() -> None:
    b = Backoff(base_s=1.0, cap_s=10.0, rng=random.Random(0))
    ceilings = []
    for _ in range(6):
        ceilings.append(b.ceiling())
        b.next_delay()
    assert ceilings == [1.0, 2.0, 4.0, 8.0, 10.0, 10.0]


def test_delays_stay_within_ceiling() -> None:
    b = Backoff(base_s=0.5, cap_s=30.0, rng=random.Random(42))
    for _ in range(50):
        ceiling = b.ceiling()
        assert 0.0 <= b.next_delay() <= ceiling


def test_huge_attempt_count_does_not_overflow() -> None:
    b = Backoff(base_s=1.0, cap_s=60.0, attempt=10_000)
    assert b.ceiling() == 60.0
    assert 0.0 <= b.next_delay() <= 60.0


def test_reset() -> None:
    b = Backoff(rng=random.Random(1))
    for _ in range(5):
        b.next_delay()
    b.reset()
    assert b.attempt == 0
    assert b.ceiling() == b.base_s
