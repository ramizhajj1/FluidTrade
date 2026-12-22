"""Replay the sample session into a real, throwaway Redpanda and read it back.

testcontainers starts a fresh Redpanda in Docker for this test and removes it afterwards,
so the test doesn't depend on (or change) the `make up` stack.
"""

import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Producer
from testcontainers.community.kafka import RedpandaContainer

from conftest import EXPECTED_DLQ, EXPECTED_TRADES
from fluidtrade.ingest import DLQ_TOPIC, TRADES_TOPIC, replay_messages, to_records

pytestmark = pytest.mark.integration

REDPANDA_IMAGE = "docker.redpanda.com/redpandadata/redpanda:v24.2.7"  # same as compose


def test_replay_lands_in_redpanda(sample_session: Path) -> None:
    with RedpandaContainer(REDPANDA_IMAGE) as redpanda:
        bootstrap = redpanda.get_bootstrap_server()

        producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
        for raw in replay_messages(sample_session):
            for record in to_records(raw, "replay", datetime.now(UTC)):
                producer.produce(record.topic, key=record.key, value=record.value)
        assert producer.flush(15) == 0

        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"test-{uuid.uuid4()}",
                "auto.offset.reset": "earliest",
            }
        )
        consumer.subscribe([TRADES_TOPIC, DLQ_TOPIC])
        received: list[tuple[str | None, bytes | None]] = []  # (topic, key) of each message
        deadline = time.monotonic() + 30
        while len(received) < EXPECTED_TRADES + EXPECTED_DLQ:
            assert time.monotonic() < deadline, f"timed out, got {received}"
            msg = consumer.poll(1.0)
            if msg is not None and msg.error() is None:
                received.append((msg.topic(), msg.key()))
        consumer.close()

    trade_keys = [key for topic, key in received if topic == TRADES_TOPIC]
    assert len(trade_keys) == EXPECTED_TRADES
    assert len(received) - len(trade_keys) == EXPECTED_DLQ
    assert set(trade_keys) == {b"AAPL", b"MSFT"}  # keyed by symbol
