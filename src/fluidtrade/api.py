"""Read API over TimescaleDB.

uvicorn fluidtrade.api:app --reload     # then open http://localhost:8000/docs
"""

from collections.abc import Iterator
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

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


@app.exception_handler(psycopg.OperationalError)
def database_unavailable(request: Request, exc: psycopg.OperationalError) -> JSONResponse:
    """Can't reach the database: answer 503 (try again later) instead of a generic 500."""
    return JSONResponse(status_code=503, content={"detail": "database unavailable"})


@app.get("/health")
def health(conn: Conn) -> dict[str, str]:
    """OK if the API is up and can query the database."""
    conn.execute("SELECT 1")
    return {"status": "ok"}
