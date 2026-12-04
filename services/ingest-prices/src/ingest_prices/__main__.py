"""CLI entrypoint: python -m ingest_prices --source {iex,sip,test,replay}."""

import argparse
import asyncio
import signal
import sys
from collections import Counter
from contextlib import aclosing
from pathlib import Path

import structlog

from ingest_prices.backoff import Backoff
from ingest_prices.config import Feed, Settings
from ingest_prices.log import configure_logging
from ingest_prices.producer import KafkaSink, ensure_topics
from ingest_prices.routing import route_frame
from ingest_prices.sources import AlpacaError, AlpacaSource, Recorder, ReplaySource, Source

log = structlog.get_logger("ingest_prices")

EXIT_OK = 0
EXIT_UNDELIVERED = 1
EXIT_FATAL = 2
PROGRESS_EVERY = 1000


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="ingest-prices", description=__doc__)
    p.add_argument(
        "--source",
        choices=[f.value for f in Feed] + ["replay"],
        help="Data source (default: FEED env var)",
    )
    p.add_argument("--replay-file", type=Path, help="JSONL file for --source replay")
    p.add_argument(
        "--speed",
        type=float,
        default=0.0,
        help="Replay speed multiplier; 0 = as fast as possible (default), 1 = real time",
    )
    p.add_argument("--record", type=Path, help="Append raw live frames to this JSONL file")
    args = p.parse_args(argv)
    if args.source == "replay":
        if args.replay_file is None:
            p.error("--source replay requires --replay-file")
        if args.record is not None:
            p.error("--record only applies to live sources")
    return args


def build_source(args: argparse.Namespace, settings: Settings, stop: asyncio.Event) -> Source:
    if args.source == "replay":
        return ReplaySource(args.replay_file, speed=args.speed, stop=stop)

    feed = Feed(args.source) if args.source else settings.feed
    if settings.alpaca_key_id is None or settings.alpaca_secret_key is None:
        raise SystemExit("ALPACA_KEY_ID and ALPACA_SECRET_KEY must be set (see .env.example)")
    return AlpacaSource(
        url=settings.stream_url(feed),
        key_id=settings.alpaca_key_id.get_secret_value(),
        secret_key=settings.alpaca_secret_key.get_secret_value(),
        symbols=settings.symbols_for(feed),
        name=f"alpaca-{feed.value}",
        stop=stop,
        backoff=Backoff(base_s=1.0, cap_s=60.0),
    )


async def run(args: argparse.Namespace, settings: Settings) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    ensure_topics(
        settings.kafka_bootstrap,
        partitions=settings.topic_partitions,
        replication_factor=settings.topic_replication_factor,
    )
    sink = KafkaSink(settings.kafka_bootstrap)
    source = build_source(args, settings, stop)
    recorder = Recorder(args.record) if args.record else None
    counts: Counter[str] = Counter()
    exit_code = EXIT_OK

    log.info("ingest_starting", source=source.name, bootstrap=settings.kafka_bootstrap)
    try:
        async with aclosing(source.frames()) as frames:
            async for frame in frames:
                if recorder is not None:
                    recorder.write(frame)
                routed = route_frame(frame, source.name)
                for control in routed.controls:
                    log.info("control_message", message=control.model_dump())
                for record in routed.records:
                    sink.send(record)
                    counts[record.topic] += 1
                    if counts.total() % PROGRESS_EVERY == 0:
                        log.info("progress", produced=dict(counts))
                if stop.is_set():
                    break
    except AlpacaError as exc:
        log.error("ingest_aborted", code=exc.code, msg=exc.msg)
        exit_code = EXIT_FATAL
    finally:
        log.info("shutdown_flushing")
        remaining = sink.flush(10.0)
        if recorder is not None:
            recorder.close()
        log.info(
            "ingest_stopped",
            produced=dict(counts),
            delivered=sink.delivered,
            failed=sink.failed,
            undelivered=remaining,
        )
    if exit_code == EXIT_OK and (remaining or sink.failed):
        exit_code = EXIT_UNDELIVERED
    return exit_code


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    settings = Settings()
    configure_logging(settings.log_level)
    sys.exit(asyncio.run(run(args, settings)))


if __name__ == "__main__":
    main()
