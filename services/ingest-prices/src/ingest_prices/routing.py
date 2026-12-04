"""Turn a raw frame into Kafka records: pure logic, no I/O, so it's easy to unit test."""

import json
from dataclasses import dataclass, field
from typing import Any

from pydantic import ValidationError

from ingest_prices.models import (
    ControlMsg,
    DataEvent,
    Envelope,
    ErrorMsg,
    Quote,
    SubscriptionMsg,
    SuccessMsg,
    Trade,
    TradeCancel,
    TradeCorrection,
    parse_message,
)
from ingest_prices.sources import Frame

TOPIC_TRADES = "trades.raw"
TOPIC_QUOTES = "quotes.raw"
TOPIC_CORRECTIONS = "trades.corrections"
TOPIC_DLQ = "ingest.dlq"

DATA_TOPICS = (TOPIC_TRADES, TOPIC_QUOTES, TOPIC_CORRECTIONS)
ALL_TOPICS = (*DATA_TOPICS, TOPIC_DLQ)


@dataclass(frozen=True)
class OutboundRecord:
    topic: str
    key: bytes | None
    value: bytes


@dataclass
class RoutedFrame:
    records: list[OutboundRecord] = field(default_factory=list)
    controls: list[ControlMsg] = field(default_factory=list)


def topic_for(event: DataEvent) -> str:
    if isinstance(event, Trade):
        return TOPIC_TRADES
    if isinstance(event, Quote):
        return TOPIC_QUOTES
    if isinstance(event, TradeCorrection | TradeCancel):
        return TOPIC_CORRECTIONS
    raise TypeError(f"no topic for {type(event).__name__}")  # pragma: no cover


def _dlq_record(
    *, source: str, received_at_ns: int, reason: str, payload: Any, errors: Any = None
) -> OutboundRecord:
    symbol = payload.get("S") if isinstance(payload, dict) else None
    body = {
        "source": source,
        "received_at_ns": received_at_ns,
        "reason": reason,
        "errors": errors,
        "payload": payload,
    }
    return OutboundRecord(
        topic=TOPIC_DLQ,
        key=symbol.encode() if isinstance(symbol, str) else None,
        value=json.dumps(body, default=str).encode(),
    )


def route_frame(frame: Frame, source: str) -> RoutedFrame:
    """Split a frame into data records, DLQ records, and control messages."""
    routed = RoutedFrame()
    if frame.items is None:
        routed.records.append(
            _dlq_record(
                source=source,
                received_at_ns=frame.received_at_ns,
                reason="invalid_json",
                payload=frame.raw,
            )
        )
        return routed

    for item in frame.items:
        try:
            msg = parse_message(item)
        except ValidationError as exc:
            routed.records.append(
                _dlq_record(
                    source=source,
                    received_at_ns=frame.received_at_ns,
                    reason="validation_error",
                    payload=item,
                    errors=exc.errors(include_url=False, include_context=False),
                )
            )
            continue

        if isinstance(msg, SuccessMsg | ErrorMsg | SubscriptionMsg):
            routed.controls.append(msg)
            continue

        envelope = Envelope(source=source, received_at_ns=frame.received_at_ns, event=msg)
        routed.records.append(
            OutboundRecord(
                topic=topic_for(msg),
                # Keying by symbol keeps each symbol's events on one partition and in order.
                key=msg.symbol.encode(),
                value=envelope.model_dump_json().encode(),
            )
        )
    return routed
