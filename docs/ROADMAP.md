# FluidTrade roadmap

Goal: a small pipeline I fully understand and can defend, not the biggest possible stack.
Before adding any tool, write down the problem it solves and the simpler alternative,
and default to the simpler one.

## Pipeline

```
Alpaca websocket (or replay) → ingest → Redpanda (trades.raw)
  → bar-writer (plain Python consumer) → TimescaleDB → FastAPI
```

## Milestones

### 0. Run and understand the ingestion ✅
- `make up`, `make replay`, `make consume` working end to end.
- Walk through `src/fluidtrade/` (config, models, ingest) until I can explain every line.

### 1. Simplify the repo ✅
- Removed Redis and the Schema Registry from the compose stack.
- Updated the README and this roadmap to the current scope.
- CI trimmed to ruff + pytest; mypy runs locally in normal (non-strict) mode.
- Rewrote the ingester as one small synchronous file (`src/fluidtrade/ingest.py`):
  trades only, a flat JSON message, a simple reconnect loop, raw-line record/replay,
  standard-library logging, topics created by `make up`.
- One Python package (`src/fluidtrade/`) instead of a uv workspace of services; removed
  the Dockerfile and the ingester's Docker service (it runs with `uv run`).

### 2. Bar writer ✅
- `src/fluidtrade/bar_writer.py`: a plain Python consumer reads `trades.raw` in batches
  of up to 500 and inserts them into the `trades` hypertable (`sql/schema.sql`,
  applied with `make db`).
- **Dedupe in the database:** primary key `(symbol, trade_id, ts)` plus
  `ON CONFLICT DO NOTHING`, so a redelivered or replayed trade is ignored.
  TimescaleDB only allows unique keys that include the time column, since uniqueness is
  checked within one time chunk.
- **Commit offsets only after the DB write** (auto-commit off). A crash can cause a
  re-read but never a lost trade, and the dedupe makes the re-read harmless.
- **`bars_1m` is a TimescaleDB continuous aggregate** over `trades` (open, high, low,
  close, volume per symbol per minute), with a refresh policy. Late trades are picked up
  the next time the aggregate refreshes that minute. The policy refreshes the last hour
  every minute and skips the current minute, so bars lag live trades by 1–2 minutes.
- Tests (`tests/test_bar_writer.py`) replay the fixture through throwaway Redpanda and
  TimescaleDB containers: rows and bars are correct, re-reading adds no duplicates, and a
  crash before the offset commit loses and doubles nothing.

### 3. FastAPI read API ✅
- `src/fluidtrade/api.py`: `GET /health` (checks the database, 503 if it's down),
  `GET /trades/latest?symbol&limit`, `GET /bars?symbol&start&end&limit` with keyset
  pagination (`next_start`), and the auto-generated `/docs` page.
- `GET /profile?symbol&days&slot_minutes`: average return, average absolute return and
  average volume per time-of-day slot, in New York time, regular hours only. This is
  for looking at how the stocks in `SYMBOLS` (my portfolio) move at different times of
  day.
- One connection per request through a FastAPI dependency; tests override it to use a
  throwaway TimescaleDB (`tests/test_api.py`, fixtures shared in `tests/conftest.py`).

### 4. Historical backfill ⏭️
- One Python script, run by hand or by cron, that pulls Alpaca historical bars into
  TimescaleDB.
- Respects the free tier's rate limit (200 requests per minute).
- Gives `/profile` months of history instead of only the days the ingester ran.

### 5. Polish
- README with an architecture diagram and a "Design decisions" section in my own words.
- Measured numbers: messages per second, end-to-end latency (from `timestamp` and
  `received_at`), and API p95 latency.
- A short demo GIF.
- Optional: a Grafana or Streamlit chart of the bars.

## Cut from scope

Each of these solves a real problem, just not one this project has yet:

| Cut | Problem it solves | Why not now |
|---|---|---|
| Redis | Fast latest-value cache in front of the DB | TimescaleDB answers "latest trade" fast enough at this volume |
| Trade-corrections handling | Bars stay correct when the exchange revises a trade | Adds update logic for already-written trades; documented as a known limitation |
| Airflow + dbt | Scheduling and modeling many batch jobs | There's one backfill job; a script plus cron is enough |
| Parquet history | Cheap columnar storage for large history | TimescaleDB holds this much data comfortably |
| Schema Registry (Avro/Protobuf) | Schema evolution across many producers and consumers | One producer, one consumer, shared Python models |
| API key hashing + rate limiting | Protecting a public, multi-user API | The API is local and single-user |
| Prometheus + k6 | Continuous metrics and load testing | Numbers will be measured once with simple scripts in Milestone 5 |
| Phase 2: SEC EDGAR fundamentals | Point-in-time financial data | A separate project's worth of work |

## Known limitations
- Trade corrections and cancels are skipped by the ingester, so they don't affect bars.
- Timestamps are stored to the microsecond (PostgreSQL's precision), not Alpaca's nanoseconds.
- Every trade counts toward bars, including condition codes real bar builders exclude.
- Single-node, dev-mode Redpanda with a replication factor of 1.
- Bars lag live trades by 1–2 minutes (only finished minutes are stored).
- JSON messages and shared Python models instead of a schema registry.
- Free-tier IEX data only (not the consolidated SIP feed), at most 30 symbols.
- The API has no authentication or rate limiting; it's meant to run locally.
- The sample replay fixture is hand-built from Alpaca's documented formats; replace it
  with a real `make record-iex` capture once one exists.
