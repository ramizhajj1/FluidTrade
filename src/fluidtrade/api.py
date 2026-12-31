"""Read API over TimescaleDB.

uvicorn fluidtrade.api:app --reload     # then open http://localhost:8000/docs
"""

from collections.abc import Iterator
from datetime import datetime
from decimal import Decimal
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row
from pydantic import AwareDatetime, BaseModel

from fluidtrade.config import Settings

settings = Settings()
app = FastAPI(title="FluidTrade", description="Trades and 1-minute bars from TimescaleDB.")


def get_conn() -> Iterator[psycopg.Connection]:
    """One database connection per request, closed when the request is done.

    Tests swap this out with `app.dependency_overrides` to point at a test database.
    """
    with psycopg.connect(settings.database_url, connect_timeout=3) as conn:
        yield conn


Conn = Annotated[psycopg.Connection, Depends(get_conn)]
Symbol = Annotated[str, Query(min_length=1, max_length=10, examples=["AAPL"])]


class TradeOut(BaseModel):
    """One trade, as the API returns it. Prices are exact decimals, sent as strings."""

    timestamp: datetime
    symbol: str
    price: Decimal
    size: int
    exchange: str
    conditions: list[str]


class BarOut(BaseModel):
    """One 1-minute bar. `time` is the start of the minute."""

    time: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    trade_count: int


class BarsPage(BaseModel):
    """One page of bars. If `next_start` is set, there are more: ask again with
    start=next_start (same end) to get the next page."""

    symbol: str
    bars: list[BarOut]
    next_start: datetime | None


@app.exception_handler(psycopg.OperationalError)
def database_unavailable(request: Request, exc: psycopg.OperationalError) -> JSONResponse:
    """Can't reach the database: answer 503 (try again later) instead of a generic 500."""
    return JSONResponse(status_code=503, content={"detail": "database unavailable"})


@app.get("/health")
def health(conn: Conn) -> dict[str, str]:
    """OK if the API is up and can query the database."""
    conn.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/trades/latest")
def latest_trades(
    conn: Conn, symbol: Symbol, limit: Annotated[int, Query(ge=1, le=1000)] = 10
) -> list[TradeOut]:
    """The most recent trades for a symbol, newest first. Empty if there are none."""
    # %s placeholders: psycopg sends the values separately from the SQL, so user input
    # can never change the query (no SQL injection).
    rows = conn.cursor(row_factory=dict_row).execute(
        """
        SELECT ts AS timestamp, symbol, price, size, exchange, conditions
        FROM trades
        WHERE symbol = %s
        ORDER BY ts DESC
        LIMIT %s
        """,
        (symbol.upper(), limit),
    )
    return [TradeOut(**row) for row in rows]


@app.get("/bars")
def bars(
    conn: Conn,
    symbol: Symbol,
    start: Annotated[AwareDatetime, Query(examples=["2024-11-26T14:30:00Z"])],
    end: Annotated[AwareDatetime, Query(examples=["2024-11-26T21:00:00Z"])],
    limit: Annotated[int, Query(ge=1, le=1000)] = 500,
) -> BarsPage:
    """1-minute bars with start <= time < end, oldest first, at most `limit` per page.

    Only finished minutes are included (bars run 1-2 minutes behind live trades).
    """
    if end <= start:
        raise HTTPException(status_code=422, detail="end must be after start")
    symbol = symbol.upper()
    # Ask for one extra row: if it comes back, there's another page, and it starts there.
    rows = (
        conn.cursor(row_factory=dict_row)
        .execute(
            """
        SELECT bucket AS time, open, high, low, close, volume, trade_count
        FROM bars_1m
        WHERE symbol = %s AND bucket >= %s AND bucket < %s
        ORDER BY bucket
        LIMIT %s
        """,
            (symbol, start, end, limit + 1),
        )
        .fetchall()
    )
    next_start = rows.pop()["time"] if len(rows) > limit else None
    return BarsPage(symbol=symbol, bars=[BarOut(**row) for row in rows], next_start=next_start)
