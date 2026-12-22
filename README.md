# FluidTrade

A small, real-time US equities market data pipeline. It streams Alpaca IEX trades through
Redpanda into TimescaleDB, builds 1-minute bars, and serves them through a FastAPI API.

It's infrastructure only, not a trading bot.

## Architecture

```
Alpaca websocket (IEX / test stream / replay file)
   → ingest            validate, normalize, key by symbol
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
| — | Ingestion (`fluidtrade.ingest`) | ✅ Built and simplified |
| 0 | Run and understand the ingestion end to end | 🔄 In progress |
| 1 | Simplify the repo to the current scope | ✅ Done |
| 2 | Bar writer: consumer → `trades` hypertable → `bars_1m` | ⏭️ Next |
| 3 | FastAPI read API | Planned |
| 4 | Historical backfill script | Planned |
| 5 | Polish: diagram, design decisions, measured numbers, demo | Planned |

Details for each milestone are in [docs/ROADMAP.md](docs/ROADMAP.md).

### ✅ Ingestion (`src/fluidtrade/ingest.py`)

Reads trades from Alpaca's market data websocket (or a saved file), validates them, and
publishes them to Redpanda. It's one file of plain synchronous Python.

- **Sources:** live IEX trades, Alpaca's 24/7 test stream (symbol `FAKEPACA`), or a replay
  file. `--record` saves every raw message, one per line, so development doesn't depend
  on market hours.
- **Connection handling:** logs in, subscribes to trades, and reconnects after a dropped
  connection, waiting 1, 2, 4… up to 60 seconds. A rejected login (bad keys, too many
  symbols) stops the program instead of retrying forever. Ctrl-C or `kill` flushes
  pending messages before exiting.
- **Validation:** a pydantic `Trade` model. Messages that fail validation go to
  `ingest.dlq` with the error, instead of crashing the program or being dropped.
- **Message format:** one flat JSON object per trade, for example
  `{"symbol": "AAPL", "price": "234.85", "size": 200, "timestamp": "…", "received_at": "…", …}`.
  Prices are exact `Decimal`s, sent as strings. `received_at` minus `timestamp` gives the
  pipeline's latency.
- **Ordering and delivery:** records are keyed by symbol, so each symbol's trades stay in
  order within one partition. The producer is idempotent, so its retries can't create
  duplicates.

**Topics** (created by `make up`)

| Topic | Contents |
|---|---|
| `trades.raw` | Validated trades, 3 partitions, keyed by symbol |
| `ingest.dlq` | Messages that failed validation, with the error |

**Tests:** unit tests for the trade model, message routing, replay and the login
handshake; one integration test that replays the sample session into a throwaway Redpanda
(testcontainers) and reads it back. CI runs ruff and pytest; mypy runs locally with
`make lint`.

## Known limitations

These are deliberate scope cuts, not oversights:

- **Trade corrections and cancels are ignored.** Alpaca sends them alongside trades, but
  the ingester skips them, so a corrected or cancelled trade still counts in its bar.
- **All trades count toward bars.** Real bar builders exclude some trade condition codes
  (for example, odd lots don't set the high, low or last price).
- **Single-node, dev-mode Redpanda** with a replication factor of 1. Not durable against
  disk or node loss.
- **JSON messages with no schema registry.** Every part of the pipeline shares one Python
  `Trade` model instead of a versioned schema.
- **Timestamps are stored to the microsecond.** Alpaca sends nanoseconds, but PostgreSQL
  stores microseconds, so the extra digits are dropped when parsing.
- **Free-tier data only:** IEX trades, not the full consolidated (SIP) feed, and at most
  30 symbols.

## Quick start

Prerequisites: [uv](https://docs.astral.sh/uv/) and Docker (Docker Desktop or OrbStack).

```bash
cp .env.example .env          # add your Alpaca paper-account keys
make setup                    # Python 3.12 + deps
make up                       # Redpanda, Console, TimescaleDB + topics
make replay                   # push the sample session into Redpanda
make consume TOPIC=trades.raw
```

Redpanda Console: http://localhost:8080

## Common commands

| Command | What it does |
|---|---|
| `make up` / `make down` | Start the local stack and create topics / stop it (`make nuke` also deletes data) |
| `make lint` | ruff lint + format check + mypy |
| `make test` / `make test-all` | Unit tests / unit + integration (needs Docker) |
| `make replay` | Replay `tests/fixtures/sample_session.jsonl` into Redpanda |
| `make ingest-test` | Stream Alpaca's 24/7 test feed (symbol `FAKEPACA`) |
| `make ingest-iex` | Stream live IEX trades for `SYMBOLS` (market hours) |
| `make record-iex` | Same as above, and save every message to `data/` for replay |
| `make consume TOPIC=… N=…` | Print messages from a topic |

## Repo layout

```
src/fluidtrade/
  config.py               settings from env vars / .env
  models.py               the Trade model shared by the whole pipeline
  ingest.py               Alpaca (or replay file) → Redpanda
infra/                    docker-compose stack
tests/                    pytest (test_redpanda.py needs Docker)
tests/fixtures/           sample replay session
docs/ROADMAP.md           milestones and scope decisions
.github/workflows/        CI
```
