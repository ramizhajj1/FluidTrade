# FluidTrade

A real-time and historical US equities market data platform. It streams Alpaca IEX trades
and quotes through Redpanda, builds 1-minute bars into TimescaleDB, keeps the latest
quotes in Redis, and serves them through a FastAPI gateway.

It's infrastructure only, not a trading bot.

## Architecture

```
Alpaca websocket (IEX / test stream / replay)
   → ingest-prices          validate, normalize, key by symbol
   → Redpanda               trades.raw · quotes.raw · trades.corrections · ingest.dlq
   → stream-processor       1-min OHLCV bars, dedupe, late data        (Milestone 2)
   → TimescaleDB + Redis    bars history + latest quote                 (Milestone 2)
   → FastAPI gateway        API keys, rate limiting, caching            (Milestone 3)
Airflow + dbt               historical backfill to Parquet/TimescaleDB  (Milestone 4)
Prometheus + Grafana        metrics, dashboards, latency numbers        (Milestone 5)
```

**Stack:** Python 3.12 · uv · Redpanda (Kafka API) · TimescaleDB · Redis · FastAPI ·
Docker Compose · GitHub Actions · pydantic · structlog · pytest · ruff · mypy (strict)

## Progress

| # | Milestone | Status |
|---|-----------|--------|
| 1 | Scaffold + ingestion | ✅ Done |
| 2 | Stream processor → 1-min bars, latest quote | ⏭️ Next |
| 3 | FastAPI read API with API keys + rate limiting | Planned |
| 4 | Airflow + dbt historical backfill | Planned |
| 5 | Observability, load test, latency numbers | Planned |
| — | Phase 2: SEC EDGAR point-in-time fundamentals | Later |

### ✅ Milestone 1: Scaffold + ingestion

**What it does:** connects to Alpaca's market data websocket, validates every message, and
publishes trades, quotes and trade corrections to Redpanda.

```
Alpaca websocket → ingest-prices → trades.raw · quotes.raw · trades.corrections · ingest.dlq
```

**Highlights**
- **Resilient connection:** the client authenticates, subscribes, then moves through
  explicit, logged connection states.
  - It reconnects with exponential backoff and full jitter, and resets once the
    connection has been stable.
  - It exits immediately on errors retrying can't fix, like bad credentials or the
    symbol limit, instead of looping forever.
  - SIGINT/SIGTERM shut it down gracefully: the producer flushes before the process exits.
- **No data loss or duplication on the way in:** the Kafka producer is idempotent
  (`acks=all`), so its retries can't write a message twice or reorder a partition.
- **Bad data is visible, not fatal:** messages that fail validation go to `ingest.dlq` with
  the error and the original payload. The other messages in the same frame still go through.
- **Precision:**
  - Prices are decoded straight to `Decimal`, never binary floats, and serialized as strings.
  - Timestamps keep Alpaca's full nanosecond precision as integers (`ts_ns`).
- **Ordering:** records are keyed by symbol, so each symbol's events stay in order within
  one partition.
- **Latency-ready:** every record carries `received_at_ns` in its envelope, used in
  Milestone 5 to measure the time from exchange, to ingestion, to bar.
- **Works when the market is closed:**
  - Alpaca's 24/7 test stream works with the same code path as live data.
  - Replay mode plays a JSONL recording back, as fast as possible or at real-time speed.
  - `--record` captures live sessions in the replay format.
- **Engineering hygiene:**
  - Config comes from env vars only; secrets are never logged.
  - Docker images are pinned to exact versions, and the ingester image runs as a
    non-root user.
  - Logs are structured JSON.

**Topics**

| Topic | Contents | Partitions |
|---|---|---|
| `trades.raw` | Validated trades | 6, keyed by symbol |
| `quotes.raw` | Validated quotes (bid/ask) | 6, keyed by symbol |
| `trades.corrections` | Trade corrections and cancels, which Milestone 2 applies to bars | 6, keyed by symbol |
| `ingest.dlq` | Messages that failed validation, with the reason | 1 |

**Testing and CI**
- 41 unit tests cover parsing, backoff, replay/record, routing, and the websocket
  handshake and reconnects against a scripted fake socket.
- An integration test replays a sample session into a throwaway Redpanda (testcontainers)
  and reads it back.
- GitHub Actions runs ruff, mypy (strict) and pytest, plus `pip-audit` for dependency CVEs
  and Trivy for the container image.

**Design decisions**
- **`confluent-kafka` over `aiokafka`:** it has the most mature idempotent producer. It
  isn't asyncio-native, so the event loop calls `poll(0)` and a flush runs on shutdown.
- **JSON over Avro/Protobuf, for now:** it's easier to debug while there's only one
  consumer. Moving to Redpanda's built-in Schema Registry is planned.
- **Topics are created in code, not in an init script:** partition counts are versioned
  with the code that depends on them, and the tests use the same setup.
- **testcontainers over the compose stack for integration tests:** every run gets a fresh
  broker, so the tests are hermetic and behave the same on a laptop and in CI.

### ⏭️ Milestone 2: Stream processor (next)

**Goal:** turn the raw trade stream into 1-minute OHLCV bars in TimescaleDB, and keep the
latest quote per symbol in Redis.

```
trades.raw + trades.corrections → stream-processor → TimescaleDB (bars_1m)
quotes.raw                      → stream-processor → Redis (latest quote per symbol)
```

**Planned**
- **Deduplication** on `(symbol, trade_id)`, so a reconnect or replay can't double-count
  volume.
- **Event-time windows** with a watermark, built on the trade's own timestamp rather than
  its arrival time. A late trade updates a bar that has already closed.
- **Corrections and cancels** applied to the affected bar.
- **Exactly-once results:** offsets are committed only after the database write, and the
  writes are idempotent upserts.
- **TimescaleDB:** a `bars_1m` hypertable, plus continuous aggregates for 5-minute and
  1-hour bars.
- **Redis:** the latest quote per symbol, with a TTL.

## Quick start

Prerequisites: [uv](https://docs.astral.sh/uv/) and Docker (Docker Desktop or OrbStack).

```bash
cp .env.example .env          # add your Alpaca paper-account keys
make setup                    # Python 3.12 + deps
make up                       # Redpanda, Console, TimescaleDB, Redis
make replay                   # push the sample session into Redpanda
make consume TOPIC=trades.raw
```

Redpanda Console: http://localhost:8080

## Common commands

| Command | What it does |
|---|---|
| `make up` / `make down` | Start / stop the local stack (`make nuke` also deletes volumes) |
| `make lint` | ruff lint + format check + mypy strict |
| `make test` / `make test-all` | Unit tests / unit + integration (needs Docker) |
| `make replay` | Replay `tests/fixtures/sample_session.jsonl` into Redpanda |
| `make ingest-test` | Stream Alpaca's 24/7 test feed (symbol `FAKEPACA`) |
| `make ingest-iex` | Stream live IEX data for `SYMBOLS` (market hours) |
| `make record-iex` | Same as above, and save the session for replay |
| `make consume TOPIC=… N=…` | Print messages from a topic |

## Repo layout

```
services/ingest-prices/   Alpaca → Redpanda ingester
infra/                    docker-compose stack
tests/unit/               fast tests, no Docker
tests/integration/        testcontainers tests (need Docker)
tests/fixtures/           sample replay session
docs/ROADMAP.md           detailed roadmap and deferred decisions
.github/workflows/        CI
```

See [docs/ROADMAP.md](docs/ROADMAP.md) for the full plan, including Phase 2.
