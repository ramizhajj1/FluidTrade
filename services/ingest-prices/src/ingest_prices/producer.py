"""Idempotent Kafka (Redpanda) producer and topic bootstrap."""

from typing import Any

import structlog
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[attr-defined]  # stub gap

from ingest_prices.routing import DATA_TOPICS, TOPIC_DLQ, OutboundRecord

log = structlog.get_logger(__name__)


def ensure_topics(bootstrap: str, *, partitions: int, replication_factor: int) -> None:
    """Create our topics if missing. Safe to call on every start.

    Topics are declared in code, not in a compose init script, so partition counts are
    versioned with the code that relies on them, and the integration test gets them too.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap})
    specs = [
        NewTopic(t, num_partitions=partitions, replication_factor=replication_factor)
        for t in DATA_TOPICS
    ]
    # The DLQ is low-volume and ordering doesn't matter, so one partition is enough.
    specs.append(NewTopic(TOPIC_DLQ, num_partitions=1, replication_factor=replication_factor))

    for topic, future in admin.create_topics(specs, operation_timeout=10).items():
        try:
            future.result(timeout=15)
            log.info("topic_created", topic=topic)
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                log.debug("topic_exists", topic=topic)
                continue
            raise


class KafkaSink:
    """Thin wrapper over confluent_kafka.Producer.

    enable.idempotence=true makes the broker dedupe the producer's internal retries, so a
    network blip can't write the same message twice or reorder a partition. It implies
    acks=all and retries; we set acks explicitly so the intent is obvious.
    """

    def __init__(self, bootstrap: str, *, client_id: str = "ingest-prices") -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "client.id": client_id,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 5,  # small batching window: tiny latency cost, big throughput win
                "compression.type": "zstd",
            }
        )
        self.delivered = 0
        self.failed = 0

    def send(self, record: OutboundRecord) -> None:
        while True:
            try:
                self._producer.produce(
                    record.topic, value=record.value, key=record.key, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                # Local queue full = broker can't keep up. Block briefly to apply
                # backpressure instead of dropping data or growing memory without bound.
                log.warning("producer_queue_full", topic=record.topic)
                self._producer.poll(0.5)
        self._producer.poll(0)  # serve delivery callbacks without blocking

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.failed += 1
            log.error("delivery_failed", topic=msg.topic(), error=str(err))
        else:
            self.delivered += 1

    def flush(self, timeout_s: float = 10.0) -> int:
        """Block until queued messages are delivered. Returns how many are still queued."""
        remaining: int = self._producer.flush(timeout_s)
        return remaining
