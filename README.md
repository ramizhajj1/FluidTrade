# FluidTrade

A small, real-time US equities market data pipeline. It streams Alpaca IEX trades through
Redpanda into TimescaleDB, builds 1-minute bars, and serves them through a FastAPI API.

It's infrastructure only, not a trading bot.

## Architecture

```
Alpaca websocket (IEX / test stream / replay file)
   → ingest            validate, normalize, key by symbol
   → Redpanda          trades.raw (+ ingest.dlq for invalid messages)
   → bar-writer        plain Python consumer, inserts trades
   → TimescaleDB       trades hypertable → bars_1m continuous aggregate
   → FastAPI           /health, /trades/latest, /bars, /profile
Backfill script        Alpaca historical bars → TimescaleDB         (Milestone 4)
```

**Stack:** Python 3.12 · uv · Redpanda (Kafka API) · TimescaleDB · FastAPI ·
Docker Compose · GitHub Actions · pydantic · pytest · ruff · mypy

## Progress

| # | Milestone | Status |
|---|-----------|--------|
| — | Ingestion (`fluidtrade.ingest`) | ✅ Built and simplified |
| 0 | Run and understand the ingestion end to end | ✅ Done |
| 1 | Simplify the repo to the current scope | ✅ Done |
| 2 | Bar writer: consumer → `trades` hypertable → `bars_1m` | ✅ Done |
| 3 | FastAPI read API | ✅ Done |
| 4 | Historical backfill script | ⏭️ Next |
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

### ✅ Bar writer (`src/fluidtrade/bar_writer.py`, `sql/schema.sql`)

Reads `trades.raw` and writes each trade into TimescaleDB. The database builds the bars.

- **Schema:** a `trades` hypertable (chunked by trade time) with primary key
  `(symbol, trade_id, ts)`. TimescaleDB requires the time column in every unique key,
  because uniqueness can only be checked within one time chunk.
- **Batches:** up to 500 messages per poll, inserted in one transaction with
  `INSERT … ON CONFLICT DO NOTHING`.
- **Delivery: at least once, with no duplicates.** Auto-commit is off; offsets are
  committed to Redpanda only after the database commit. A crash between the two means
  the batch is read again on restart, and the primary key turns the repeats into no-ops.
- **Bars:** `bars_1m` is a continuous aggregate (open, high, low, close, volume and trade
  count per symbol per minute). A refresh policy recomputes the last hour every minute,
  skipping the minute still in progress, so bars run 1–2 minutes behind live trades.
- **Bad messages** are logged with their topic, partition and offset, then skipped. The
  ingester already validated them, so one here means a bug rather than bad data.

**Tests:** unit tests for message → row; integration tests with a throwaway Redpanda and
TimescaleDB that check the rows and bars from the sample session, that reading everything
twice adds no duplicates, and that a crash before the offset commit loses and doubles
nothing.

### ✅ Read API (`src/fluidtrade/api.py`)

FastAPI over TimescaleDB. `make api`, then open http://localhost:8000/docs to try every
endpoint in the browser.

| Endpoint | Returns |
|---|---|
| `GET /health` | `{"status": "ok"}` if the API can query the database, otherwise 503 |
| `GET /trades/latest?symbol=AAPL&limit=10` | The newest trades for a symbol, newest first (limit 1–1000) |
| `GET /bars?symbol=AAPL&start=…&end=…&limit=500` | 1-minute bars with `start <= time < end`, oldest first, paginated |
| `GET /profile?symbol=AAPL&days=90&slot_minutes=30` | How the symbol typically moves in each time-of-day slot |

- **One connection per request** through a FastAPI dependency (`get_conn`), so tests can
  swap in a test database. No connection pool: the API is local and single-user.
- **Database down → 503** (try again later) instead of a generic 500.
- **Validation:** symbols are 1–10 characters (case-insensitive), limits are capped, and
  `start`/`end` must include a timezone. Bad input gets a 422 explaining what's wrong.
  All SQL uses `%s` placeholders, so input can't change a query.
- **Pagination is keyset, not `OFFSET`:** each `/bars` page returns `next_start`; ask
  again with `start=next_start` until it's `null`. Every page uses the `(symbol, bucket)`
  index, so page 100 is as fast as page 1, and new bars can't shift pages.
- **`/profile`** converts bars to New York time (so 9:30 is the open all year, through
  daylight saving), keeps regular hours (9:30–16:00), finds each day's open, close and
  volume per slot, then averages across days. It returns the average return (drift),
  the average absolute return (how much it moves either way) and the average volume,
  plus how many days each slot is based on. Slots line up with the 9:30 open.
- Prices are exact decimals sent as strings; profile statistics are floats.

**Tests:** in-process with FastAPI's `TestClient` against the throwaway TimescaleDB:
newest-first and limits, symbol filtering, exact JSON, the exclusive `end`, walking every
page of bars exactly once, profile averages, regular-hours filtering and slot alignment,
503 when the database is down, and 422s for bad parameters (with no database needed).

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
- **Bars lag live trades by 1–2 minutes,** because the refresh policy only stores
  finished minutes. `/trades/latest` covers "right now".
- **Profiles need history.** `/profile` only has the days the ingester was running during
  market hours, until the backfill (Milestone 4) loads older bars. A few days of data
  gives noisy averages; each slot reports how many days it's based on.
- **The API has no authentication or rate limiting.** It's meant to run locally.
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
make db                       # create the tables (safe to re-run)
make bar-writer-once          # write the trades into TimescaleDB, then exit
make psql                     # then: SELECT * FROM trades;
make api                      # then open http://localhost:8000/docs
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
| `make db` | Apply `sql/schema.sql` to TimescaleDB (safe to re-run) |
| `make bar-writer` / `make bar-writer-once` | Write `trades.raw` into TimescaleDB, until Ctrl-C / until caught up |
| `make psql` | Open a SQL shell on TimescaleDB |
| `make api` | Run the read API on http://localhost:8000 (reloads on code changes) |

## Repo layout

```
src/fluidtrade/
  config.py               settings from env vars / .env
  models.py               the Trade model shared by the whole pipeline
  ingest.py               Alpaca (or replay file) → Redpanda
  bar_writer.py           Redpanda → TimescaleDB
  api.py                  FastAPI read API
sql/schema.sql            trades hypertable, bars_1m continuous aggregate
infra/                    docker-compose stack
tests/                    pytest (integration tests need Docker)
tests/fixtures/           sample replay session
docs/ROADMAP.md           milestones and scope decisions
.github/workflows/        CI
```
