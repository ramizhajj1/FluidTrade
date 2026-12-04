import asyncio
from pathlib import Path

import pytest

from ingest_prices.sources import Frame, Recorder, ReplaySource, decode_frame


async def _collect(source: ReplaySource) -> list[Frame]:
    return [frame async for frame in source.frames()]


async def test_replays_every_line(sample_session: Path) -> None:
    frames = await _collect(ReplaySource(sample_session))
    assert len(frames) == 8
    assert sum(f.items is None for f in frames) == 1  # the non-JSON line
    first = frames[0].items
    assert first is not None
    assert [m["T"] for m in first] == ["t", "q"]


async def test_speed_honours_original_gaps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "s.jsonl"
    path.write_text(
        '{"received_at_ns":0,"msgs":[]}\n{"received_at_ns":2000000000,"msgs":[]}\n'  # 2s later
    )
    sleeps: list[float] = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await _collect(ReplaySource(path, speed=4.0))
    assert sleeps == [0, 0.5]  # first frame: no wait; second: 2s / 4x


async def test_stop_event_ends_replay(sample_session: Path) -> None:
    stop = asyncio.Event()
    stop.set()
    assert await _collect(ReplaySource(sample_session, stop=stop)) == []


def test_negative_speed_rejected(sample_session: Path) -> None:
    with pytest.raises(ValueError, match="speed"):
        ReplaySource(sample_session, speed=-1)


async def test_record_then_replay_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "rec.jsonl"
    originals = [
        decode_frame('[{"T":"t","S":"AAPL","p":234.81}]', received_at_ns=1),
        decode_frame("garbage{", received_at_ns=2),
    ]
    recorder = Recorder(path)
    for frame in originals:
        recorder.write(frame)
    recorder.close()

    replayed = await _collect(ReplaySource(path))
    assert [f.items for f in replayed] == [f.items for f in originals]
    assert replayed[1].raw == "garbage{"


def test_decode_frame_shapes() -> None:
    assert decode_frame('{"T":"t"}').items == [{"T": "t"}]  # single object -> list
    assert decode_frame("[1, 2]").items is None  # array of non-objects
    assert decode_frame(b'[{"T":"q"}]').items == [{"T": "q"}]  # bytes are decoded
