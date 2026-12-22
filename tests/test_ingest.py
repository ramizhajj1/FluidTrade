import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from conftest import EXPECTED_DLQ, EXPECTED_TRADES
from fluidtrade.ingest import (
    DLQ_TOPIC,
    TRADES_TOPIC,
    LoginError,
    Record,
    login,
    replay_messages,
    to_records,
)

NOW = datetime(2024, 11, 26, 14, 30, 1, tzinfo=UTC)


def records_from(path: Path) -> list[Record]:
    return [r for raw in replay_messages(path) for r in to_records(raw, "replay", NOW)]


def test_sample_session_routes_trades_and_dlq(sample_session: Path) -> None:
    topics = [r.topic for r in records_from(sample_session)]
    assert topics.count(TRADES_TOPIC) == EXPECTED_TRADES
    assert topics.count(DLQ_TOPIC) == EXPECTED_DLQ


def test_trade_record_is_keyed_by_symbol() -> None:
    raw = (
        '[{"T":"t","S":"AAPL","i":1,"x":"V","p":234.81,"s":100,"c":["@"],'
        '"t":"2024-11-26T14:30:00Z","z":"C"}]'
    )
    [record] = to_records(raw, "replay", NOW)

    assert (record.topic, record.key) == (TRADES_TOPIC, "AAPL")
    body = json.loads(record.value)
    assert body["price"] == "234.81"
    assert body["source"] == "replay"
    assert body["received_at"] == "2024-11-26T14:30:01Z"


def test_bad_trade_goes_to_dlq_without_losing_the_good_one() -> None:
    raw = (
        '[{"T":"t","S":"AAPL","p":"bad"},'
        '{"T":"t","S":"MSFT","i":2,"x":"V","p":1.5,"s":1,"t":"2024-11-26T14:30:00Z","z":"C"}]'
    )
    records = to_records(raw, "replay", NOW)

    assert [r.topic for r in records] == [DLQ_TOPIC, TRADES_TOPIC]
    assert records[0].key == "AAPL"
    assert json.loads(records[0].value)["payload"]["p"] == "bad"


def test_skips_non_trades_and_alpaca_errors() -> None:
    raw = '[{"T":"q","S":"AAPL"},{"T":"success","msg":"connected"},{"T":"error","code":406}]'
    assert to_records(raw, "x", NOW) == []


def test_non_json_goes_to_dlq() -> None:
    [record] = to_records("not json", "replay", NOW)
    assert (record.topic, record.key) == (DLQ_TOPIC, None)


def test_replay_skips_blank_lines(tmp_path: Path) -> None:
    path = tmp_path / "s.jsonl"
    path.write_text("[1]\n\n[2]\n")
    assert list(replay_messages(path)) == ["[1]", "[2]"]


class FakeWebSocket:
    """Plays back scripted server replies and remembers what we sent."""

    def __init__(self, replies: list[str]) -> None:
        self.replies = replies
        self.sent: list[dict[str, object]] = []

    def recv(self, timeout: float | None = None) -> str:
        return self.replies.pop(0)

    def send(self, message: str) -> None:
        self.sent.append(json.loads(message))


CONNECTED = '[{"T":"success","msg":"connected"}]'


def test_login_authenticates_then_subscribes() -> None:
    ws = FakeWebSocket(
        [CONNECTED, '[{"T":"success","msg":"authenticated"}]', '[{"T":"subscription"}]']
    )
    login(ws, "key", "secret", ["AAPL"])  # type: ignore[arg-type]
    assert ws.sent == [
        {"action": "auth", "key": "key", "secret": "secret"},
        {"action": "subscribe", "trades": ["AAPL"]},
    ]


def test_login_fails_on_bad_keys() -> None:
    ws = FakeWebSocket([CONNECTED, '[{"T":"error","code":402,"msg":"auth failed"}]'])
    with pytest.raises(LoginError, match="auth failed"):
        login(ws, "bad", "keys", ["AAPL"])  # type: ignore[arg-type]
