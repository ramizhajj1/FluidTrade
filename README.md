# FluidTrade

A small, real-time US equities market data pipeline. It streams Alpaca IEX trades through
Redpanda into TimescaleDB, builds 1-minute bars, and serves them through a FastAPI API.

It's infrastructure only, not a trading bot.

## Architecture

```
Alpaca websocket (IEX / test stream / replay file)
   → ingest-prices     validate, normalize, key by symbol
   → Redpanda          trades.raw (+ ingest.dlq for invalid messages)
   → bar-writer        plain Python consumer, inserts trades       (Milestone 2)
   → TimescaleDB       trades hypertable → bars_1m continuous agg   (Milestone 2)
   → FastAPI           /bars, /trades/latest, /health               (Milestone 3)
Backfill script        Alpaca historical bars → TimescaleDB         (Milestone 4)
```

**Stack:** Python 3.12 · uv · Redpanda (Kafka API) · TimescaleDB · FastAPI ·
Docker Compose · GitHub Actions · pydantic · pytest · ruff · mypy

## Progress

| # | Milestone | Status |
|---|-----------|--------|
| — | Ingestion service (`ingest-prices`) | ✅ Built |
| 0 | Run and understand the ingestion service end to end | 🔄 In progress |
| 1 | Simplify the repo to the current scope | ✅ Done |
| 2 | Bar writer: consumer → `trades` hypertable → `bars_1m` | ⏭️ Next |
| 3 | FastAPI read API | Planned |
| 4 | Historical backfill script | Planned |
| 5 | Polish: diagram, design decisions, measured numbers, demo | Planned |

Details for each milestone are in [docs/ROADMAP.md](docs/ROADMAP.md).

### ✅ Ingestion service (`ingest-prices`)

Connects to Alpaca's market data websocket, validates every message, and publishes it to
Redpanda.

- **Sources:** live IEX data, Alpaca's 24/7 test stream (symbol `FAKEPACA`), or a JSONL
  replay file. `--record` saves a live session in the replay format, so development
  doesn't depend on market hours.
- **Connection handling:** reconnects with exponential backoff and jitter, exits on errors
  that retrying can't fix (bad credentials, symbol limit), and flushes pending messages
  on Ctrl-C or SIGTERM.
- **Validation:** pydantic models for every message type. Invalid messages go to
  `ingest.dlq` with the error, instead of crashing the service or being dropped.
- **Data types:** prices are exact `Decimal`s (sent as strings); timestamps are integer
  epoch nanoseconds (`ts_ns`). Each record also carries `received_at_ns` for latency
  measurement.
- **Ordering and delivery:** records are keyed by symbol, so each symbol's trades stay in
  order within one partition. The producer is idempotent, so its retries can't create
  duplicates.

**Topics**

| Topic | Contents | Used downstream? |
|---|---|---|
| `trades.raw` | Validated trades | Yes, by the bar writer |
| `quotes.raw` | Validated quotes (bid/ask) | Not yet |
| `trades.corrections` | Trade corrections and cancels | No (see limitations) |
| `ingest.dlq` | Messages that failed validation, with the reason | For debugging |

**Tests:** unit tests for parsing, backoff, replay/record, routing and the websocket
handshake; one integration test that replays a sample session into a throwaway Redpanda
(testcontainers) and reads it back. CI runs ruff, mypy and pytest, plus `pip-audit` and a
Trivy image scan.

## Known limitations

These are deliberate scope cuts, not oversights:

- **Trade corrections and cancels are not applied.** The ingester publishes them to
  `trades.corrections`, but nothing consumes that topic, so a corrected or cancelled
  trade still counts in its bar.
- **All trades count toward bars.** Real bar builders exclude some trade condition codes
  (for example, odd lots don't set the high, low or last price).
- **Single-node, dev-mode Redpanda** with a replication factor of 1. Not durable against
  disk or node loss.
- **JSON messages with no schema registry.** The producer and consumer share Python models
  instead of a versioned schema.
- **Free-tier data only:** IEX trades, not the full consolidated (SIP) feed, and at most
  30 symbols.

## Quick start

Prerequisites: [uv](https://docs.astral.sh/uv/) and Docker (Docker Desktop or OrbStack).

```bash
cp .env.example .env          # add your Alpaca paper-account keys
make setup                    # Python 3.12 + deps
make up                       # Redpanda, Console, TimescaleDB
make replay                   # push the sample session into Redpanda
make consume TOPIC=trades.raw
```

Redpanda Console: http://localhost:8080

## Common commands

| Command | What it does |
|---|---|
| `make up` / `make down` | Start / stop the local stack (`make nuke` also deletes volumes) |
| `make lint` | ruff lint + format check + mypy |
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
docs/ROADMAP.md           milestones and scope decisions
.github/workflows/        CI
```
