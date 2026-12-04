"""Where frames come from: Alpaca's websocket (live or test feed) or a JSONL replay file.

All sources yield ``Frame`` objects, so the rest of the pipeline doesn't care which one
is running. That is what makes the market-closed workflow (replay or the test stream) use
exactly the same code path as production.
"""

import asyncio
import json
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
from contextlib import AbstractAsyncContextManager, aclosing, suppress
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol, TextIO

import structlog
from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI

from ingest_prices.backoff import Backoff

log = structlog.get_logger(__name__)

# ---------- frames ----------


@dataclass(frozen=True)
class Frame:
    received_at_ns: int
    raw: str
    items: list[dict[str, Any]] | None  # None => raw was not a JSON array of objects


def decode_frame(raw: str | bytes, received_at_ns: int | None = None) -> Frame:
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    ts = received_at_ns if received_at_ns is not None else time.time_ns()
    try:
        data = json.loads(text, parse_float=Decimal)
    except json.JSONDecodeError:
        return Frame(ts, text, None)
    return Frame(ts, text, _as_items(data))


def _as_items(data: object) -> list[dict[str, Any]] | None:
    if isinstance(data, dict):
        data = [data]
    if isinstance(data, list) and all(isinstance(i, dict) for i in data):
        return data
    return None


class Source(Protocol):
    name: str

    def frames(self) -> AsyncGenerator[Frame, None]: ...


# ---------- record / replay ----------


class Recorder:
    """Appends frames to JSONL in the exact format ReplaySource reads.

    Valid frames are spliced in verbatim ({"received_at_ns": N, "msgs": <raw>}) so
    recordings keep Alpaca's original bytes (no float round-trip). Invalid frames are
    stored as a JSON string under "raw" so the replay can feed them to the DLQ.
    """

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._fh: TextIO = path.open("a", encoding="utf-8", buffering=1)  # line-buffered

    def write(self, frame: Frame) -> None:
        if frame.items is not None:
            # Newlines in valid JSON can only be whitespace, so this is safe.
            msgs = frame.raw.replace("\n", " ").replace("\r", " ")
            line = f'{{"received_at_ns":{frame.received_at_ns},"msgs":{msgs}}}'
        else:
            line = json.dumps({"received_at_ns": frame.received_at_ns, "raw": frame.raw})
        self._fh.write(line + "\n")

    def close(self) -> None:
        self._fh.close()


def _read_lines(path: Path) -> Iterator[str]:
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if stripped:
                yield stripped


class ReplaySource:
    """Replays a JSONL recording.

    speed=0 replays as fast as possible. speed=N honours the original gaps between
    frames, played N times faster (1.0 = real time).
    """

    def __init__(self, path: Path, *, speed: float = 0.0, stop: asyncio.Event | None = None):
        if speed < 0:
            raise ValueError("speed must be >= 0")
        self.name = "replay"
        self._path = path
        self._speed = speed
        self._stop = stop or asyncio.Event()

    async def frames(self) -> AsyncGenerator[Frame, None]:
        prev_ts: int | None = None
        for line in _read_lines(self._path):
            if self._stop.is_set():
                return
            try:
                record = json.loads(line, parse_float=Decimal)
            except json.JSONDecodeError:
                record = None

            if not isinstance(record, dict):
                yield Frame(time.time_ns(), line, None)
                await asyncio.sleep(0)
                continue

            orig_ts = record.get("received_at_ns")
            if self._speed > 0 and isinstance(orig_ts, int) and prev_ts is not None:
                await asyncio.sleep(max(0.0, (orig_ts - prev_ts) / 1e9 / self._speed))
            else:
                await asyncio.sleep(0)  # yield to the event loop so signals are handled
            if isinstance(orig_ts, int):
                prev_ts = orig_ts

            if "msgs" in record:
                yield Frame(time.time_ns(), line, _as_items(record["msgs"]))
            else:
                raw = record.get("raw")
                yield decode_frame(raw if isinstance(raw, str) else line)


# ---------- Alpaca websocket ----------

# Error codes from https://docs.alpaca.markets/docs/streaming-market-data
# Fatal = retrying can't help (bad credentials, bad request, plan limits).
FATAL_ERROR_CODES = frozenset({400, 401, 402, 403, 405, 409, 410})


class AlpacaError(Exception):
    def __init__(self, code: int, msg: str) -> None:
        super().__init__(f"alpaca error {code}: {msg}")
        self.code = code
        self.msg = msg

    @property
    def fatal(self) -> bool:
        return self.code in FATAL_ERROR_CODES


class HandshakeError(Exception):
    """Server replied with something unexpected during connect/auth/subscribe."""


class ConnState(StrEnum):
    CONNECTING = "connecting"
    AUTHENTICATING = "authenticating"
    SUBSCRIBING = "subscribing"
    STREAMING = "streaming"
    BACKOFF = "backoff"
    STOPPED = "stopped"


class WebSocketLike(Protocol):
    async def recv(self) -> str | bytes: ...
    async def send(self, message: str) -> None: ...
    async def close(self) -> None: ...
    def __aiter__(self) -> AsyncIterator[str | bytes]: ...


ConnectFn = Callable[[str], AbstractAsyncContextManager[Any]]


def default_connect(url: str) -> AbstractAsyncContextManager[Any]:
    # websockets sends pings every 20s and drops the connection if no pong in 20s,
    # which catches half-open TCP connections that would otherwise hang forever.
    return ws_connect(url, ping_interval=20, ping_timeout=20, max_size=2**22)


_RETRYABLE_ERRORS = (OSError, TimeoutError, ConnectionClosed, InvalidHandshake, HandshakeError)


class AlpacaSource:
    HANDSHAKE_TIMEOUT_S = 10.0

    def __init__(
        self,
        *,
        url: str,
        key_id: str,
        secret_key: str,
        symbols: list[str],
        name: str,
        stop: asyncio.Event,
        backoff: Backoff | None = None,
        connect: ConnectFn = default_connect,
        stable_after_s: float = 30.0,
    ) -> None:
        self.name = name
        self._url = url
        self._key_id = key_id
        self._secret_key = secret_key
        self._symbols = symbols
        self._stop = stop
        self._backoff = backoff or Backoff()
        self._connect = connect
        self._stable_after_s = stable_after_s
        self._state: ConnState | None = None
        self._log = log.bind(source=name, url=url)

    @property
    def state(self) -> ConnState | None:
        return self._state

    def _set_state(self, state: ConnState, **kw: Any) -> None:
        if state != self._state:
            self._log.info("connection_state", state=state.value, prev=self._state, **kw)
        self._state = state

    async def frames(self) -> AsyncGenerator[Frame, None]:
        try:
            while not self._stop.is_set():
                try:
                    async with aclosing(self._one_connection()) as conn_frames:
                        async for frame in conn_frames:
                            yield frame
                except AlpacaError as exc:
                    if exc.fatal:
                        self._log.error("alpaca_fatal_error", code=exc.code, msg=exc.msg)
                        raise
                    self._log.warning("alpaca_error", code=exc.code, msg=exc.msg)
                except InvalidURI:
                    raise
                except _RETRYABLE_ERRORS as exc:
                    self._log.warning("connection_lost", error=repr(exc))

                if self._stop.is_set():
                    break
                delay = self._backoff.next_delay()
                self._set_state(ConnState.BACKOFF, delay_s=round(delay, 2))
                with suppress(TimeoutError):  # woken early if a shutdown is requested
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
        finally:
            self._set_state(ConnState.STOPPED)

    async def _one_connection(self) -> AsyncGenerator[Frame, None]:
        self._set_state(ConnState.CONNECTING, attempt=self._backoff.attempt)
        async with self._connect(self._url) as conn:
            ws: WebSocketLike = conn
            closer = asyncio.create_task(self._close_on_stop(ws))
            try:
                await self._handshake(ws)
                self._set_state(ConnState.STREAMING, symbols=len(self._symbols))
                connected_at = time.monotonic()
                async for raw in ws:  # ends cleanly when the socket closes normally
                    frame = decode_frame(raw)
                    self._raise_on_error(frame.items)
                    if (
                        self._backoff.attempt
                        and time.monotonic() - connected_at > self._stable_after_s
                    ):
                        self._backoff.reset()
                    yield frame
            finally:
                closer.cancel()

    async def _close_on_stop(self, ws: WebSocketLike) -> None:
        await self._stop.wait()
        await ws.close()

    async def _handshake(self, ws: WebSocketLike) -> None:
        await self._expect(ws, "success", "connected")

        self._set_state(ConnState.AUTHENTICATING)
        await ws.send(
            json.dumps({"action": "auth", "key": self._key_id, "secret": self._secret_key})
        )
        await self._expect(ws, "success", "authenticated")

        self._set_state(ConnState.SUBSCRIBING)
        await ws.send(
            json.dumps({"action": "subscribe", "trades": self._symbols, "quotes": self._symbols})
        )
        sub = await self._expect(ws, "subscription", None)
        self._log.info(
            "subscribed",
            trades=sub.get("trades"),
            quotes=sub.get("quotes"),
            corrections=sub.get("corrections"),
            cancel_errors=sub.get("cancelErrors"),
        )

    async def _expect(self, ws: WebSocketLike, kind: str, msg: str | None) -> dict[str, Any]:
        raw = await asyncio.wait_for(ws.recv(), timeout=self.HANDSHAKE_TIMEOUT_S)
        items = decode_frame(raw).items
        self._raise_on_error(items)
        if not items:
            raise HandshakeError(f"expected {kind}, got unparseable frame")
        first = items[0]
        if first.get("T") != kind or (msg is not None and first.get("msg") != msg):
            raise HandshakeError(f"expected {kind}/{msg}, got {first}")
        return first

    @staticmethod
    def _raise_on_error(items: list[dict[str, Any]] | None) -> None:
        for item in items or ():
            if item.get("T") == "error":
                raise AlpacaError(int(item.get("code", 0)), str(item.get("msg", "")))
