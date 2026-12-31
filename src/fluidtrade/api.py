"""Read API over TimescaleDB.

uvicorn fluidtrade.api:app --reload     # then open http://localhost:8000/docs
"""

from collections.abc import Iterator
from datetime import datetime
from decimal import Decimal
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, Query, Request
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row
from pydantic import BaseModel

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
