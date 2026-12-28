"""Bar writer tests.

The unit tests check message -> row. The integration tests replay the sample session
through a throwaway Redpanda into a throwaway TimescaleDB (same images as compose).
"""

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
from confluent_kafka import Consumer, Message, Producer
from pydantic import ValidationError
from testcontainers.community.kafka import RedpandaContainer
from testcontainers.community.postgres import PostgresContainer

from conftest import EXPECTED_TRADES
from fluidtrade.bar_writer import run, to_row, write_batch
from fluidtrade.ingest import TRADES_TOPIC, replay_messages, to_records
from fluidtrade.models import TradeMessage

REDPANDA_IMAGE = "docker.redpanda.com/redpandadata/redpanda:v24.2.7"
TIMESCALE_IMAGE = "timescale/timescaledb:2.17.2-pg16"
SCHEMA = Path(__file__).parent.parent / "sql" / "schema.sql"


# ---------- unit tests (no Docker) ----------


def test_to_row_matches_insert_column_order() -> None:
    message = TradeMessage.model_validate(
        {
            "symbol": "AAPL",
            "trade_id": 1,
            "exchange": "V",
            "price": Decimal("234.81"),
            "size": 100,
            "conditions": ["@"],
            "timestamp": datetime(2024, 11, 26, 14, 30, tzinfo=UTC),
            "tape": "C",
            "received_at": datetime(2024, 11, 26, 14, 30, 1, tzinfo=UTC),
            "source": "replay",
        }
    )
    row = to_row(message.model_dump_json().encode())
    assert row == (
        datetime(2024, 11, 26, 14, 30, tzinfo=UTC),
        "AAPL",
        1,
        "V",
        Decimal("234.81"),  # still exact after the JSON round trip
        100,
        ["@"],
        "C",
        datetime(2024, 11, 26, 14, 30, 1, tzinfo=UTC),
        "replay",
    )


@pytest.mark.parametrize("value", [b"not json", b'{"symbol": "AAPL"}', None])
def test_to_row_rejects_bad_messages(value: bytes | None) -> None:
    with pytest.raises(ValidationError):
        to_row(value)


# ---------- integration tests (Docker) ----------


@pytest.fixture(scope="module")
def bootstrap() -> Iterator[str]:
    with RedpandaContainer(REDPANDA_IMAGE) as redpanda:
        yield redpanda.get_bootstrap_server()


@pytest.fixture(scope="module")
def database_url() -> Iterator[str]:
    with PostgresContainer(TIMESCALE_IMAGE, driver=None) as pg:
        url = pg.get_connection_url()
        # Autocommit: TimescaleDB won't create a continuous aggregate inside a
        # transaction. One statement at a time (schema.sql has no ";" in strings).
        with psycopg.connect(url, autocommit=True) as conn:
            for statement in SCHEMA.read_text().split(";"):
                if statement.strip():
                    conn.execute(statement)  # type: ignore[call-overload]
        yield url


@pytest.fixture
def topic(bootstrap: str, sample_session: Path) -> str:
    """A fresh topic holding the replayed sample session, so tests don't share data."""
    name = f"{TRADES_TOPIC}-{uuid.uuid4().hex[:8]}"
    producer = Producer({"bootstrap.servers": bootstrap})
    for raw in replay_messages(sample_session):
        for record in to_records(raw, "replay", datetime.now(UTC)):
            if record.topic == TRADES_TOPIC:
                producer.produce(name, key=record.key, value=record.value)
    assert producer.flush(15) == 0
    return name


@pytest.fixture
def conn(database_url: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(database_url) as conn:
        conn.execute("TRUNCATE trades")
        conn.commit()
        yield conn


def new_consumer(bootstrap: str, topic: str, group: str) -> Consumer:
    """Configured like the real bar writer (see bar_writer.main)."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    return consumer


def trade_count(conn: psycopg.Connection) -> int:
    row = conn.execute("SELECT count(*) FROM trades").fetchone()
    assert row is not None
    return int(row[0])


@pytest.mark.integration
def test_writes_trades_and_builds_bars(
    bootstrap: str, topic: str, conn: psycopg.Connection, database_url: str
) -> None:
    consumer = new_consumer(bootstrap, topic, group=f"test-{uuid.uuid4()}")
    run(consumer, conn, until_idle=True)
    consumer.close()

    assert trade_count(conn) == EXPECTED_TRADES

    # The refresh policy only covers the last hour and the fixture is from 2024, so
    # refresh by hand. (CALL can't run in a transaction, hence autocommit.)
    with psycopg.connect(database_url, autocommit=True) as admin:
        admin.execute("CALL refresh_continuous_aggregate('bars_1m', NULL, NULL)")
    bars = conn.execute(
        "SELECT bucket, symbol, open, high, low, close, volume, trade_count"
        " FROM bars_1m ORDER BY bucket, symbol"
    ).fetchall()
    t = datetime(2024, 11, 26, 14, 30, tzinfo=UTC)
    d = Decimal
    assert bars == [
        (t, "AAPL", d("234.81"), d("234.90"), d("234.81"), d("234.85"), 350, 3),
        (t, "MSFT", d("427.12"), d("427.12"), d("427.12"), d("427.12"), 25, 1),
        (t.replace(minute=31), "MSFT", d("427.20"), d("427.20"), d("427.20"), d("427.20"), 10, 1),
    ]


@pytest.mark.integration
def test_reading_everything_twice_adds_no_duplicates(
    bootstrap: str, topic: str, conn: psycopg.Connection
) -> None:
    for _ in range(2):  # a new group each time = read the whole topic from the start
        consumer = new_consumer(bootstrap, topic, group=f"test-{uuid.uuid4()}")
        run(consumer, conn, until_idle=True)
        consumer.close()

    assert trade_count(conn) == EXPECTED_TRADES


@pytest.mark.integration
def test_crash_before_offset_commit_loses_and_duplicates_nothing(
    bootstrap: str, topic: str, conn: psycopg.Connection
) -> None:
    group = f"test-{uuid.uuid4()}"

    # First run: write a batch to the DB, then "crash" before committing offsets.
    crashed = new_consumer(bootstrap, topic, group)
    messages: list[Message] = []
    while len(messages) < EXPECTED_TRADES:
        messages += crashed.consume(num_messages=EXPECTED_TRADES, timeout=1.0)
    assert write_batch(conn, messages) == (EXPECTED_TRADES, 0, 0)
    # Auto-commit is off and we never called commit(), so no position was saved
    # (a negative offset means "nothing committed").
    assert all(p.offset < 0 for p in crashed.committed(crashed.assignment()))
    crashed.close()

    # Restart with the same group: no saved position, so it re-reads the whole batch.
    restarted = new_consumer(bootstrap, topic, group)
    run(restarted, conn, until_idle=True)
    # It got through everything and saved its position this time...
    committed = restarted.committed(restarted.assignment())
    assert sum(p.offset for p in committed) == EXPECTED_TRADES
    restarted.close()
    # ...and the re-read trades hit the primary key, so nothing was doubled.
    assert trade_count(conn) == EXPECTED_TRADES
