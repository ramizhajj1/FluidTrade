"""API tests. They call the app in-process with FastAPI's TestClient (no server needed),
pointed at the throwaway TimescaleDB from conftest.py.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg
import pytest
from fastapi.testclient import TestClient

from fluidtrade.api import app, get_conn
from fluidtrade.bar_writer import INSERT_SQL

T0 = datetime(2024, 11, 26, 14, 30, tzinfo=UTC)


@pytest.fixture
def client(conn: psycopg.Connection) -> Iterator[TestClient]:
    """A client whose requests all use the test database connection."""
    app.dependency_overrides[get_conn] = lambda: conn
    yield TestClient(app)
    app.dependency_overrides.clear()


def insert_trade(
    conn: psycopg.Connection, symbol: str, trade_id: int, ts: datetime, price: str
) -> None:
    """Insert one trade the same way the bar writer does."""
    row = (ts, symbol, trade_id, "V", Decimal(price), 100, ["@"], "C", ts, "test")
    conn.execute(INSERT_SQL, row)
    conn.commit()


@pytest.mark.integration
def test_health_ok(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_health_503_when_database_is_down() -> None:
    def unreachable() -> Iterator[psycopg.Connection]:
        # Nothing listens on port 1, so this fails straight away.
        with psycopg.connect("postgresql://x:x@127.0.0.1:1/x", connect_timeout=1) as conn:
            yield conn

    app.dependency_overrides[get_conn] = unreachable
    try:
        response = TestClient(app).get("/health")
    finally:
        app.dependency_overrides.clear()
    assert response.status_code == 503
    assert response.json() == {"detail": "database unavailable"}


@pytest.mark.integration
def test_latest_trades_newest_first_and_limited(
    client: TestClient, conn: psycopg.Connection
) -> None:
    for i in range(5):
        insert_trade(conn, "AAPL", i, T0 + timedelta(seconds=i), f"234.8{i}")
    insert_trade(conn, "MSFT", 99, T0, "427.12")

    response = client.get("/trades/latest", params={"symbol": "aapl", "limit": 3})

    assert response.status_code == 200
    trades = response.json()
    assert [t["price"] for t in trades] == ["234.84", "234.83", "234.82"]  # newest first
    assert {t["symbol"] for t in trades} == {"AAPL"}  # lowercase input, no MSFT
    assert trades[0] == {
        "timestamp": "2024-11-26T14:30:04Z",
        "symbol": "AAPL",
        "price": "234.84",  # exact, as a string
        "size": 100,
        "exchange": "V",
        "conditions": ["@"],
    }


@pytest.mark.integration
def test_latest_trades_unknown_symbol_is_empty(client: TestClient) -> None:
    response = client.get("/trades/latest", params={"symbol": "NOPE"})
    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.parametrize(
    "params",
    [{}, {"symbol": ""}, {"symbol": "AAPL", "limit": 0}, {"symbol": "AAPL", "limit": 1001}],
)
def test_latest_trades_rejects_bad_params(params: dict[str, str | int]) -> None:
    # FastAPI checks the parameters before calling the endpoint (or opening a
    # connection), so this needs no database.
    response = TestClient(app).get("/trades/latest", params=params)
    assert response.status_code == 422
