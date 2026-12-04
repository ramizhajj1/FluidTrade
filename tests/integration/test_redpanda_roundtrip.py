"""Replay the sample session into a real (throwaway) Redpanda and read it back.

Uses testcontainers rather than the compose stack: each run gets a fresh broker, so the
test is hermetic and behaves the same on a laptop and in CI.
"""

import asyncio
import json
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import Consumer
from testcontainers.community.kafka import RedpandaContainer

from conftest import EXPECTED_COUNTS
from ingest_prices.producer import KafkaSink, ensure_topics
from ingest_prices.routing import ALL_TOPICS, route_frame
from ingest_prices.sources import Frame, ReplaySource

pytestmark = pytest.mark.integration

# Same image tag as infra/docker-compose.yml
REDPANDA_IMAGE = "docker.redpanda.com/redpandadata/redpanda:v24.2.7"


@pytest.fixture(scope="module")
def bootstrap() -> Iterator[str]:
    with RedpandaContainer(REDPANDA_IMAGE) as redpanda:
        yield str(redpanda.get_bootstrap_server())


def _consume_all(bootstrap: str, expected_total: int, timeout_s: float = 30.0) -> list[Any]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"test-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(list(ALL_TOPICS))
    messages: list[Any] = []
    deadline = time.monotonic() + timeout_s
    try:
        while len(messages) < expected_total and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            assert msg.error() is None, msg.error()
            messages.append(msg)
    finally:
        consumer.close()
    return messages


def test_replay_lands_in_redpanda(bootstrap: str, sample_session: Path) -> None:
    ensure_topics(bootstrap, partitions=3, replication_factor=1)
    ensure_topics(bootstrap, partitions=3, replication_factor=1)  # idempotent

    async def frames() -> list[Frame]:
        return [f async for f in ReplaySource(sample_session).frames()]

    sink = KafkaSink(bootstrap)
    for frame in asyncio.run(frames()):
        for record in route_frame(frame, "replay").records:
            sink.send(record)
    assert sink.flush(15) == 0
    assert sink.failed == 0

    messages = _consume_all(bootstrap, sum(EXPECTED_COUNTS.values()))
    counts = Counter(m.topic() for m in messages)
    assert dict(counts) == EXPECTED_COUNTS

    trades = [m for m in messages if m.topic() == "trades.raw"]
    for m in trades:
        body = json.loads(m.value())
        assert m.key().decode() == body["event"]["symbol"]
