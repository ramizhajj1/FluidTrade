"""Drive AlpacaSource's handshake and reconnect logic with a scripted fake websocket."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, aclosing, asynccontextmanager
from typing import Any

import pytest

from ingest_prices.backoff import Backoff
from ingest_prices.sources import AlpacaError, AlpacaSource, ConnState, Frame

CONNECTED = '[{"T":"success","msg":"connected"}]'
AUTHED = '[{"T":"success","msg":"authenticated"}]'
SUBSCRIBED = '[{"T":"subscription","trades":["FAKEPACA"],"quotes":["FAKEPACA"]}]'
TRADE = (
    '[{"T":"t","S":"FAKEPACA","i":1,"x":"V","p":10.5,"s":1,"c":[],'
    '"t":"2024-11-26T14:30:00Z","z":"C"}]'
)


class FakeWS:
    def __init__(self, incoming: list[str]) -> None:
        self.incoming = list(incoming)
        self.sent: list[dict[str, Any]] = []
        self.closed = False

    async def recv(self) -> str:
        return self.incoming.pop(0)

    async def send(self, message: str) -> None:
        self.sent.append(json.loads(message))

    async def close(self) -> None:
        self.closed = True

    async def __aiter__(self) -> AsyncIterator[str]:
        while self.incoming and not self.closed:
            yield self.incoming.pop(0)


def make_source(scripts: list[list[str]], stop: asyncio.Event) -> tuple[AlpacaSource, list[FakeWS]]:
    sockets: list[FakeWS] = []

    @asynccontextmanager
    async def fake_connect(url: str) -> AsyncIterator[FakeWS]:
        ws = FakeWS(scripts[len(sockets)])
        sockets.append(ws)
        yield ws

    def connect(url: str) -> AbstractAsyncContextManager[Any]:
        return fake_connect(url)

    source = AlpacaSource(
        url="wss://example.invalid/v2/test",
        key_id="key",
        secret_key="secret",
        symbols=["FAKEPACA"],
        name="alpaca-test",
        stop=stop,
        backoff=Backoff(base_s=0.0, cap_s=0.0),  # no real waiting in tests
        connect=connect,
    )
    return source, sockets


async def _take(source: AlpacaSource, n: int, stop: asyncio.Event) -> list[Frame]:
    out: list[Frame] = []
    async with aclosing(source.frames()) as frames:
        async for frame in frames:
            out.append(frame)
            if len(out) == n:
                stop.set()
                break
    return out


async def test_handshake_then_stream() -> None:
    stop = asyncio.Event()
    source, sockets = make_source([[CONNECTED, AUTHED, SUBSCRIBED, TRADE, TRADE]], stop)

    frames = await _take(source, 2, stop)

    assert len(frames) == 2
    assert frames[0].items is not None
    assert frames[0].items[0]["S"] == "FAKEPACA"
    auth, sub = sockets[0].sent
    assert auth == {"action": "auth", "key": "key", "secret": "secret"}
    assert sub == {"action": "subscribe", "trades": ["FAKEPACA"], "quotes": ["FAKEPACA"]}
    assert source.state is ConnState.STOPPED


async def test_fatal_auth_error_is_raised_not_retried() -> None:
    stop = asyncio.Event()
    bad_auth = '[{"T":"error","code":402,"msg":"auth failed"}]'
    source, sockets = make_source([[CONNECTED, bad_auth]], stop)

    with pytest.raises(AlpacaError) as excinfo:
        await _take(source, 1, stop)

    assert excinfo.value.code == 402
    assert excinfo.value.fatal
    assert len(sockets) == 1


async def test_retryable_error_reconnects() -> None:
    stop = asyncio.Event()
    conn_limit = '[{"T":"error","code":406,"msg":"connection limit exceeded"}]'
    source, sockets = make_source(
        [
            [CONNECTED, AUTHED, SUBSCRIBED, conn_limit],  # dropped mid-stream
            [CONNECTED, AUTHED, SUBSCRIBED, TRADE],  # second attempt succeeds
        ],
        stop,
    )

    frames = await _take(source, 1, stop)

    assert len(sockets) == 2
    assert frames[0].items is not None
    assert frames[0].items[0]["T"] == "t"


async def test_unexpected_handshake_reply_reconnects() -> None:
    stop = asyncio.Event()
    source, sockets = make_source(
        [
            [CONNECTED, '[{"T":"success","msg":"something else"}]'],
            [CONNECTED, AUTHED, SUBSCRIBED, TRADE],
        ],
        stop,
    )
    await _take(source, 1, stop)
    assert len(sockets) == 2
