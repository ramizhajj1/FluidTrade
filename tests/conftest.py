from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE_SESSION = FIXTURES / "sample_session.jsonl"

# What sample_session.jsonl should route to. Keep in sync with the fixture.
EXPECTED_COUNTS = {
    "trades.raw": 4,  # 1 + 1 + 2 valid trades
    "quotes.raw": 3,
    "trades.corrections": 2,  # one correction ("c") + one cancel ("x")
    "ingest.dlq": 2,  # one invalid price + one non-JSON line
}


@pytest.fixture
def sample_session() -> Path:
    return SAMPLE_SESSION
