from pathlib import Path

import pytest

SAMPLE_SESSION = Path(__file__).parent / "fixtures" / "sample_session.jsonl"

# What sample_session.jsonl should produce. Keep in sync with the file.
EXPECTED_TRADES = 5  # valid trades (the quote and the correction are skipped)
EXPECTED_DLQ = 2  # one trade with a bad price + one line that isn't JSON


@pytest.fixture
def sample_session() -> Path:
    return SAMPLE_SESSION
