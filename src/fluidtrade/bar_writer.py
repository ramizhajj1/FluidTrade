"""Read trades from Redpanda (trades.raw) and write them to TimescaleDB.

python -m fluidtrade.bar_writer               # run until Ctrl-C
python -m fluidtrade.bar_writer --until-idle  # stop once there's nothing left to read

Bars are not built here: the `bars_1m` continuous aggregate in sql/schema.sql turns
the `trades` table into 1-minute bars inside the database.

Delivery: at least once. Offsets are committed to Redpanda only after the batch is
committed to the database, so a crash in between means the batch is read again on
restart. The primary key + ON CONFLICT DO NOTHING turns those repeats into no-ops.
"""

import argparse
import logging
import signal

import psycopg
from confluent_kafka import Consumer, Message
from pydantic import ValidationError

from fluidtrade.config import Settings
from fluidtrade.ingest import TRADES_TOPIC
from fluidtrade.models import TradeMessage

log = logging.getLogger("bar_writer")

GROUP_ID = "bar-writer"  # Redpanda remembers our position (offsets) under this name
BATCH_SIZE = 500  # max messages per database transaction

INSERT_SQL = """
    INSERT INTO trades
        (ts, symbol, trade_id, exchange, price, size, conditions, tape, received_at, source)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT DO NOTHING
"""

Row = tuple[object, ...]


def to_row(value: bytes | None) -> Row:
    """Turn one trades.raw message into a row for INSERT_SQL. Raises ValidationError."""
    t = TradeMessage.model_validate_json(value or b"")
    return (
        t.timestamp,
        t.symbol,
        t.trade_id,
        t.exchange,
        t.price,
        t.size,
        t.conditions,
        t.tape,
        t.received_at,
        t.source,
    )


def write_batch(conn: psycopg.Connection, messages: list[Message]) -> tuple[int, int, int]:
    """Insert one batch in one transaction. Returns (inserted, duplicates, skipped)."""
    rows = []
    skipped = 0
    for msg in messages:
        if msg.error():
            log.warning("consumer error: %s", msg.error())
            skipped += 1
            continue
        try:
            rows.append(to_row(msg.value()))
        except ValidationError as exc:
            # The ingester only sends valid trades, so this means a bug, not bad market
            # data. Log where it is so it can be inspected, and keep going.
            log.warning(
                "skipping bad message %s[%d]@%d: %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                exc.errors()[0]["msg"],
            )
            skipped += 1
    if not rows:
        return 0, 0, skipped
    with conn.cursor() as cur:
        cur.executemany(INSERT_SQL, rows)
        inserted = cur.rowcount  # rows actually written; conflicts count as 0
    conn.commit()
    return inserted, len(rows) - inserted, skipped


def run(consumer: Consumer, conn: psycopg.Connection, until_idle: bool = False) -> None:
    """Poll -> write to the DB -> commit offsets, forever (or until caught up)."""
    while True:
        messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
        if not messages:
            # An empty poll before we've joined the group just means "not ready yet".
            if until_idle and consumer.assignment():
                return
            continue
        inserted, duplicates, skipped = write_batch(conn, messages)
        # Only now tell Redpanda we're done with these messages.
        consumer.commit(asynchronous=False)
        log.info("batch: %d inserted, %d duplicates, %d skipped", inserted, duplicates, skipped)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Redpanda trades.raw -> TimescaleDB")
    parser.add_argument("--until-idle", action="store_true", help="exit when caught up")
    args = parser.parse_args(argv)

    settings = Settings()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, signal.default_int_handler)  # `kill` stops us like Ctrl-C

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",  # first run: start from the oldest message
            "enable.auto.commit": False,  # we commit ourselves, after the DB write
        }
    )
    consumer.subscribe([TRADES_TOPIC])
    try:
        with psycopg.connect(settings.database_url) as conn:
            run(consumer, conn, until_idle=args.until_idle)
    except KeyboardInterrupt:
        # A batch interrupted mid-write was neither committed to the DB nor to Redpanda,
        # so it will simply be read again next time.
        log.info("stopping")
    finally:
        consumer.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
