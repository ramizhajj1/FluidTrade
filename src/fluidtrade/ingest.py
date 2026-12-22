"""Read trades from Alpaca (or a replay file) and publish them to Redpanda.

python -m fluidtrade.ingest --feed test                  # Alpaca's 24/7 fake stream
python -m fluidtrade.ingest --feed iex                   # live trades (market hours)
python -m fluidtrade.ingest --feed iex --record FILE     # ...and save every message
python -m fluidtrade.ingest --replay FILE                # play a saved file back
"""

import argparse
import json
import logging
import signal
import time
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, NamedTuple

from confluent_kafka import Producer
from pydantic import ValidationError
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import ClientConnection, connect

from fluidtrade.config import Settings
from fluidtrade.models import Trade, TradeMessage

log = logging.getLogger("ingest")

TRADES_TOPIC = "trades.raw"
DLQ_TOPIC = "ingest.dlq"  # dead-letter queue: messages we couldn't parse, kept for debugging
ALPACA_URL = "wss://stream.data.alpaca.markets/v2/{feed}"
TEST_SYMBOL = "FAKEPACA"  # the only symbol on Alpaca's test stream


class LoginError(Exception):
    """Alpaca refused the login or subscription (bad keys, too many symbols...)."""


class Record(NamedTuple):
    topic: str
    key: str | None
    value: str


# ---------- where messages come from ----------


def alpaca_messages(feed: str, key_id: str, secret: str, symbols: list[str]) -> Iterator[str]:
    """Yield raw messages from Alpaca's websocket forever, reconnecting when it drops."""
    attempt = 0
    while True:
        try:
            with connect(ALPACA_URL.format(feed=feed)) as ws:
                login(ws, key_id, secret, symbols)
                attempt = 0  # connected fine, so the next drop starts the backoff again
                for message in ws:  # blocks until the next message arrives
                    yield message if isinstance(message, str) else message.decode()
        except (OSError, ConnectionClosed) as exc:  # network trouble: wait, then retry
            delay = min(2**attempt, 60)  # 1, 2, 4, ... 60 seconds
            log.warning("connection lost (%s), reconnecting in %ss", exc, delay)
            time.sleep(delay)
            attempt += 1


def login(ws: ClientConnection, key_id: str, secret: str, symbols: list[str]) -> None:
    """Alpaca's handshake: connected -> authenticate -> subscribe to trades."""
    expect(ws, "connected")
    ws.send(json.dumps({"action": "auth", "key": key_id, "secret": secret}))
    expect(ws, "authenticated")
    ws.send(json.dumps({"action": "subscribe", "trades": symbols}))
    log.info("subscribed: %s", ws.recv(timeout=10))


def expect(ws: ClientConnection, msg: str) -> None:
    reply = json.loads(ws.recv(timeout=10))[0]
    if reply.get("T") != "success" or reply.get("msg") != msg:
        raise LoginError(f"expected {msg!r}, got {reply}")


def replay_messages(path: Path) -> Iterator[str]:
    """Yield the messages saved by --record, one per line."""
    with path.open() as f:
        for line in f:
            if line.strip():
                yield line.strip()


# ---------- turning a message into records ----------


def to_records(raw: str, source: str, received_at: datetime) -> list[Record]:
    """Turn one raw Alpaca message into the records to publish.

    Alpaca sends a JSON list that can hold several items. Valid trades go to trades.raw,
    keyed by symbol so each symbol's trades stay in order. Anything we can't parse goes to
    the DLQ. Other item types (status messages, trade corrections and cancels) are skipped.
    """
    try:
        items = json.loads(raw, parse_float=Decimal)  # Decimal: keep prices exact
    except json.JSONDecodeError:
        return [dlq_record(raw, "not valid JSON", source)]
    if not isinstance(items, list):
        return [dlq_record(raw, "expected a JSON list", source)]

    records = []
    for item in items:
        if not isinstance(item, dict):
            records.append(dlq_record(item, "expected a JSON object", source))
            continue
        if item.get("T") == "error":
            log.warning("error from Alpaca: %s", item)
            continue
        if item.get("T") != "t":
            continue  # not a trade
        try:
            trade = Trade.model_validate(item)
        except ValidationError as exc:
            records.append(dlq_record(item, str(exc), source))
            continue
        message = TradeMessage(**trade.model_dump(), received_at=received_at, source=source)
        records.append(Record(TRADES_TOPIC, trade.symbol, message.model_dump_json()))
    return records


def dlq_record(payload: Any, error: str, source: str) -> Record:
    symbol = payload.get("S") if isinstance(payload, dict) else None
    value = json.dumps({"error": error, "payload": payload, "source": source}, default=str)
    return Record(DLQ_TOPIC, symbol, value)


# ---------- main loop ----------


def on_delivery(err: Any, msg: Any) -> None:
    if err is not None:
        log.error("failed to deliver to %s: %s", msg.topic(), err)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Alpaca trades -> Redpanda")
    parser.add_argument("--feed", choices=["iex", "test"], default="iex")
    parser.add_argument("--replay", type=Path, help="replay a file saved with --record")
    parser.add_argument("--record", type=Path, help="also save every raw message to this file")
    args = parser.parse_args(argv)

    settings = Settings()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, signal.default_int_handler)  # `kill` stops us like Ctrl-C

    if args.replay:
        source, messages = "replay", replay_messages(args.replay)
    else:
        symbols = [TEST_SYMBOL] if args.feed == "test" else settings.symbols.split(",")
        source = f"alpaca-{args.feed}"
        messages = alpaca_messages(
            args.feed,
            settings.alpaca_key_id.get_secret_value(),
            settings.alpaca_secret_key.get_secret_value(),
            symbols,
        )

    # Idempotence: if the producer retries a send, Redpanda drops the duplicate.
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap, "enable.idempotence": True})
    record_file = args.record.open("a") if args.record else None
    sent: Counter[str] = Counter()
    exit_code = 0
    try:
        for raw in messages:
            if record_file:
                record_file.write(raw + "\n")
            for record in to_records(raw, source, datetime.now(UTC)):
                producer.produce(
                    record.topic, key=record.key, value=record.value, on_delivery=on_delivery
                )
                sent[record.topic] += 1
            producer.poll(0)  # handle delivery reports without waiting
    except KeyboardInterrupt:
        log.info("stopping")
    except LoginError as exc:
        log.error("%s", exc)
        exit_code = 1
    finally:
        unsent = producer.flush(10)  # wait for everything queued to be delivered
        if record_file:
            record_file.close()
        log.info("sent %s, %d undelivered", dict(sent), unsent)
    return 1 if unsent else exit_code


if __name__ == "__main__":
    raise SystemExit(main())
