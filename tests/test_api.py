"""API tests. They call the app in-process with FastAPI's TestClient (no server needed),
pointed at the throwaway TimescaleDB from conftest.py.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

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


@pytest.fixture
def offline_client() -> Iterator[TestClient]:
    """A client with no database, for requests that must be rejected before any query.

    FastAPI opens the connection (runs get_conn) before it checks the query parameters,
    so without this stub these tests would need a real database.
    """
    app.dependency_overrides[get_conn] = lambda: None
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
def test_latest_trades_rejects_bad_params(
    offline_client: TestClient, params: dict[str, str | int]
) -> None:
    response = offline_client.get("/trades/latest", params=params)
    assert response.status_code == 422


def refresh_bars(database_url: str) -> None:
    """Build bars_1m now. The refresh policy only covers the last hour and our test
    trades are from 2024. CALL can't run inside a transaction, hence autocommit."""
    with psycopg.connect(database_url, autocommit=True) as admin:
        admin.execute("CALL refresh_continuous_aggregate('bars_1m', NULL, NULL)")


@pytest.fixture
def five_minutes_of_bars(conn: psycopg.Connection, database_url: str) -> None:
    """Symbol BARS: two trades in each of the 5 minutes from 14:30 to 14:34."""
    for minute in range(5):
        t = T0 + timedelta(minutes=minute)
        insert_trade(conn, "BARS", minute * 10, t, f"10{minute}.00")  # open
        insert_trade(conn, "BARS", minute * 10 + 1, t + timedelta(seconds=30), f"10{minute}.50")
    insert_trade(conn, "OTHER", 999, T0, "1.00")
    refresh_bars(database_url)


def get_bars(client: TestClient, **params: str | int) -> dict:
    defaults = {"symbol": "bars", "start": "2024-11-26T14:30:00Z", "end": "2024-11-26T15:00:00Z"}
    response = client.get("/bars", params={**defaults, **params})
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.integration
@pytest.mark.usefixtures("five_minutes_of_bars")
def test_bars_in_range(client: TestClient) -> None:
    page = get_bars(client)

    assert page["symbol"] == "BARS"
    assert page["next_start"] is None  # everything fit on one page
    assert len(page["bars"]) == 5  # no OTHER bars mixed in
    assert page["bars"][0] == {
        "time": "2024-11-26T14:30:00Z",
        "open": "100.00",
        "high": "100.50",
        "low": "100.00",
        "close": "100.50",
        "volume": 200,
        "trade_count": 2,
    }


@pytest.mark.integration
@pytest.mark.usefixtures("five_minutes_of_bars")
def test_bars_end_is_exclusive(client: TestClient) -> None:
    page = get_bars(client, start="2024-11-26T14:31:00Z", end="2024-11-26T14:33:00Z")
    assert [b["time"] for b in page["bars"]] == ["2024-11-26T14:31:00Z", "2024-11-26T14:32:00Z"]


@pytest.mark.integration
@pytest.mark.usefixtures("five_minutes_of_bars")
def test_bars_pagination_walks_every_bar_once(client: TestClient) -> None:
    pages = [get_bars(client, limit=2)]
    while pages[-1]["next_start"]:
        pages.append(get_bars(client, limit=2, start=pages[-1]["next_start"]))

    assert [len(p["bars"]) for p in pages] == [2, 2, 1]
    times = [b["time"] for p in pages for b in p["bars"]]
    assert times == [b["time"] for b in get_bars(client)["bars"]]  # same as one big page


@pytest.mark.parametrize(
    "params",
    [
        {"start": "2024-11-26T14:30:00", "end": "2024-11-26T15:00:00Z"},  # no timezone
        {"start": "2024-11-26T15:00:00Z", "end": "2024-11-26T14:30:00Z"},  # end before start
        {"start": "yesterday", "end": "2024-11-26T15:00:00Z"},
        {"end": "2024-11-26T15:00:00Z"},  # start missing
    ],
)
def test_bars_rejects_bad_ranges(offline_client: TestClient, params: dict[str, str]) -> None:
    response = offline_client.get("/bars", params={"symbol": "AAPL", **params})
    assert response.status_code == 422


NEW_YORK = ZoneInfo("America/New_York")


def new_york(days_ago: int, hour: int, minute: int) -> datetime:
    """A recent time, given as New York wall-clock time (whatever the DST offset)."""
    day = datetime.now(NEW_YORK).date() - timedelta(days=days_ago)
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=NEW_YORK)


@pytest.fixture
def two_days_of_trades(conn: psycopg.Connection, database_url: str) -> None:
    """Symbol PROF over two recent days:
    day 1: 09:30 slot 100 -> 101 (+1%),  10:00 slot 101 -> 100
    day 2: 09:30 slot 100 ->  99 (-1%)
    plus trades before the open and at the close, which must be ignored.
    """
    trades = [
        (1, 9, 30, "100"),
        (1, 9, 45, "101"),
        (1, 10, 0, "101"),
        (1, 10, 15, "100"),
        (2, 9, 30, "100"),
        (2, 9, 45, "99"),
        (2, 9, 0, "500"),  # pre-market
        (2, 16, 0, "500"),  # after the close
    ]
    for trade_id, (days_ago, hour, minute, price) in enumerate(trades):
        insert_trade(conn, "PROF", trade_id, new_york(days_ago, hour, minute), price)
    refresh_bars(database_url)


@pytest.mark.integration
@pytest.mark.usefixtures("two_days_of_trades")
def test_profile_averages_each_slot_across_days(client: TestClient) -> None:
    response = client.get("/profile", params={"symbol": "prof", "days": 7})

    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["symbol"], body["slot_minutes"], body["timezone"]) == (
        "PROF",
        30,
        "America/New_York",
    )
    # Slots are New York times: the trades were at 9:30 local, whatever the UTC offset.
    # The 9:00 and 16:00 trades are outside regular hours, so they make no slot.
    first, second = body["slots"]
    assert first["slot"] == "09:30:00"
    assert first["days"] == 2
    assert first["avg_return_pct"] == pytest.approx(0.0)  # +1% and -1% cancel out...
    assert first["avg_abs_return_pct"] == pytest.approx(1.0)  # ...but it moved 1% a day
    assert first["avg_volume"] == pytest.approx(200)  # 2 trades x 100 shares
    assert second["slot"] == "10:00:00"
    assert second["days"] == 1
    assert second["avg_return_pct"] == pytest.approx(-100 / 101)


@pytest.mark.integration
@pytest.mark.usefixtures("two_days_of_trades")
def test_profile_hourly_slots_start_at_the_open(client: TestClient) -> None:
    response = client.get("/profile", params={"symbol": "PROF", "days": 7, "slot_minutes": 60})
    [slot] = response.json()["slots"]
    assert slot["slot"] == "09:30:00"  # 9:30-10:30, not 9:00-10:00
    assert slot["days"] == 2


@pytest.mark.parametrize(
    "params",
    [{"slot_minutes": 7}, {"slot_minutes": 120}, {"days": 0}, {"days": 366}],
)
def test_profile_rejects_bad_params(offline_client: TestClient, params: dict[str, int]) -> None:
    response = offline_client.get("/profile", params={"symbol": "AAPL", **params})
    assert response.status_code == 422
