"""Stream processor entrypoint: python -m stream_processor.

Step 1 of Milestone 2: join the consumer group, read trades.raw, parse each record and
log it. Later steps turn these trades into bars and write them to TimescaleDB.
"""

import signal
from types import FrameType

import structlog
from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from pydantic import ValidationError

from ingest_prices.log import configure_logging
from ingest_prices.models import Envelope, Trade
from ingest_prices.routing import TOPIC_TRADES
from stream_processor.config import Settings

log = structlog.get_logger("stream_processor")

POLL_TIMEOUT_S = 1.0


class ShutdownFlag:
    """Flips to True on SIGINT (Ctrl-C) or SIGTERM (docker stop / Kubernetes).

    The poll loop checks it between messages, so we always stop at a clean point
    instead of being killed halfway through handling a record.
    """

    def __init__(self) -> None:
        self.requested = False
        signal.signal(signal.SIGINT, self._handle)
        signal.signal(signal.SIGTERM, self._handle)

    def _handle(self, signum: int, frame: FrameType | None) -> None:
        log.info("shutdown_requested", signal=signal.Signals(signum).name)
        self.requested = True


def build_consumer(settings: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": settings.consumer_group,
            # A brand-new group (no committed offsets yet) starts from the oldest message.
            "auto.offset.reset": "earliest",
            # We commit offsets ourselves, and only after the data is safely written
            # (Step 6). Auto-commit could mark a message "done" before we processed it.
            "enable.auto.commit": False,
            "client.id": "stream-processor",
        }
    )


def _on_assign(consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info("partitions_assigned", partitions=[f"{p.topic}[{p.partition}]" for p in partitions])


def _on_revoke(consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info("partitions_revoked", partitions=[f"{p.topic}[{p.partition}]" for p in partitions])


def parse_trade(value: bytes | None) -> Trade | None:
    """Decode one trades.raw record. Returns None (and logs) if it isn't a valid trade."""
    if value is None:
        log.warning("empty_record")
        return None
    try:
        envelope = Envelope.model_validate_json(value)
    except ValidationError as exc:
        log.warning("invalid_record", errors=exc.error_count())
        return None
    if not isinstance(envelope.event, Trade):
        log.warning("unexpected_event_type", type=envelope.event.type)
        return None
    return envelope.event


def handle_message(msg: Message) -> None:
    trade = parse_trade(msg.value())
    if trade is None:
        return
    log.info(
        "trade",
        symbol=trade.symbol,
        price=str(trade.price),  # str keeps the exact Decimal in the JSON log
        size=trade.size,
        ts_ns=trade.ts_ns,
        partition=msg.partition(),
        offset=msg.offset(),
    )


def run(consumer: Consumer, shutdown: ShutdownFlag) -> None:
    consumer.subscribe([TOPIC_TRADES], on_assign=_on_assign, on_revoke=_on_revoke)
    try:
        while not shutdown.requested:
            msg = consumer.poll(POLL_TIMEOUT_S)  # None after 1s with nothing new
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if err.fatal():
                    raise KafkaException(err)
                log.warning("consumer_error", error=str(err))  # transient; client retries
                continue
            handle_message(msg)
    finally:
        # Leave the group cleanly so its partitions are reassigned right away,
        # instead of after the broker's session timeout (~45s).
        consumer.close()
        log.info("consumer_closed")


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    shutdown = ShutdownFlag()
    log.info("stream_processor_starting", group=settings.consumer_group, topic=TOPIC_TRADES)
    run(build_consumer(settings), shutdown)


if __name__ == "__main__":
    main()
