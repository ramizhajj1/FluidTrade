"""API tests. They call the app in-process with FastAPI's TestClient (no server needed),
pointed at the throwaway TimescaleDB from conftest.py.
"""

from collections.abc import Iterator

import psycopg
import pytest
from fastapi.testclient import TestClient

from fluidtrade.api import app, get_conn


@pytest.fixture
def client(conn: psycopg.Connection) -> Iterator[TestClient]:
    """A client whose requests all use the test database connection."""
    app.dependency_overrides[get_conn] = lambda: conn
    yield TestClient(app)
    app.dependency_overrides.clear()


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
