import json
from collections import Counter
from pathlib import Path

from conftest import EXPECTED_COUNTS
from ingest_prices.routing import TOPIC_DLQ, TOPIC_QUOTES, TOPIC_TRADES, route_frame
from ingest_prices.sources import Frame, ReplaySource, decode_frame


async def _all_frames(path: Path) -> list[Frame]:
    return [f async for f in ReplaySource(path).frames()]


async def test_fixture_routes_to_expected_topics(sample_session: Path) -> None:
    counts: Counter[str] = Counter()
    for frame in await _all_frames(sample_session):
        for record in route_frame(frame, "replay").records:
            counts[record.topic] += 1
    assert dict(counts) == EXPECTED_COUNTS


def test_trade_record_is_keyed_by_symbol_with_envelope() -> None:
    frame = decode_frame(
        '[{"T":"t","S":"AAPL","i":1,"x":"V","p":234.81,"s":100,"c":["@"],'
        '"t":"2024-11-26T14:30:00.012345678Z","z":"C"}]',
        received_at_ns=123,
    )
    [record] = route_frame(frame, "alpaca-test").records
    assert record.topic == TOPIC_TRADES
    assert record.key == b"AAPL"

    body = json.loads(record.value)
    assert body["source"] == "alpaca-test"
    assert body["received_at_ns"] == 123
    assert body["event"]["symbol"] == "AAPL"
    assert body["event"]["price"] == "234.81"  # exact decimal, as a string
    assert body["event"]["ts_ns"] == 1_732_631_400_012_345_678


def test_invalid_item_goes_to_dlq_without_dropping_siblings() -> None:
    frame = decode_frame(
        '[{"T":"t","S":"AAPL","p":"bad"},'
        '{"T":"q","S":"MSFT","bx":"V","bp":1.0,"bs":1,"ax":"V","ap":1.1,"as":1,'
        '"t":"2024-11-26T14:30:00Z","z":"C"}]'
    )
    records = route_frame(frame, "replay").records
    assert [r.topic for r in records] == [TOPIC_DLQ, TOPIC_QUOTES]

    dlq = json.loads(records[0].value)
    assert records[0].key == b"AAPL"
    assert dlq["reason"] == "validation_error"
    assert dlq["payload"]["S"] == "AAPL"
    assert dlq["errors"]


def test_non_json_frame_goes_to_dlq() -> None:
    [record] = route_frame(decode_frame("not json"), "replay").records
    assert record.topic == TOPIC_DLQ
    assert record.key is None
    assert json.loads(record.value)["reason"] == "invalid_json"


def test_control_messages_are_not_published() -> None:
    routed = route_frame(decode_frame('[{"T":"success","msg":"authenticated"}]'), "x")
    assert routed.records == []
    assert len(routed.controls) == 1
