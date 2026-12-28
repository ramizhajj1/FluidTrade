"""Fixtures shared by several test files."""

from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from testcontainers.community.postgres import PostgresContainer

SAMPLE_SESSION = Path(__file__).parent / "fixtures" / "sample_session.jsonl"
SCHEMA = Path(__file__).parent.parent / "sql" / "schema.sql"
TIMESCALE_IMAGE = "timescale/timescaledb:2.17.2-pg16"  # same as compose

# What sample_session.jsonl should produce. Keep in sync with the file.
EXPECTED_TRADES = 5  # valid trades (the quote and the correction are skipped)
EXPECTED_DLQ = 2  # one trade with a bad price + one line that isn't JSON


@pytest.fixture
def sample_session() -> Path:
    return SAMPLE_SESSION


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    """A throwaway TimescaleDB with sql/schema.sql applied, shared by the whole run."""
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
def conn(database_url: str) -> Iterator[psycopg.Connection]:
    """A connection to an empty `trades` table (each test starts clean)."""
    with psycopg.connect(database_url) as conn:
        conn.execute("TRUNCATE trades")
        conn.commit()
        yield conn
