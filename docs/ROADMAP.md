# FluidTrade roadmap

## Phase 1: market data platform

### Milestone 1: scaffold + ingestion ✅ (built, pending first run)
- uv workspace, ruff/mypy/pytest, CI (lint, types, tests, pip-audit, Trivy)
- Compose stack: Redpanda (+ Console), TimescaleDB, Redis, all pinned and healthchecked
- `ingest-prices`: Alpaca websocket (iex / sip / test) or JSONL replay -> pydantic validation
  -> idempotent producer -> `trades.raw`, `quotes.raw`, `trades.corrections`, `ingest.dlq`
- Reconnect with full-jitter exponential backoff; fatal Alpaca errors exit non-zero
- `--record` captures real sessions in the replay format

### Milestone 2: stream processor
- Consume `trades.raw` + `trades.corrections`, build 1-min OHLCV bars per symbol
- Dedupe on `(symbol, trade_id)`; apply corrections (`c`) and cancels (`x`) to the affected bar
- Late/out-of-order trades: event-time windows with an allowed-lateness watermark;
  re-emit (upsert) a bar when a late trade lands in an already-closed window
- TimescaleDB hypertable `bars_1m` (upsert on `(symbol, bucket)`), continuous aggregates for 5m/1h
- Latest quote per symbol in Redis (hash or JSON), with a TTL
- Exactly-once-ish: commit offsets only after the DB write; idempotent upserts make replays safe
- Decision to make: plain Python consumer vs Bytewax/Quix Streams vs Flink (likely plain
  Python first, to show the fundamentals)

### Milestone 3: API gateway
- FastAPI: `/bars`, `/quotes/latest`; pagination; OpenAPI docs
- API keys stored hashed (argon2/sha256 + pepper); per-key token bucket in Redis (Lua script)
- Response caching in Redis; later HMAC-signed webhooks

### Milestone 4: historical backfill
- Airflow DAG pulls Alpaca historical bars (respecting 200 req/min on the free tier)
- Land as partitioned Parquet (symbol/date), dbt models for cleaning + loading into TimescaleDB
- Reconcile streamed bars vs historical bars (data quality check)

### Milestone 5: observability + performance
- Prometheus metrics: messages/sec, DLQ rate, consumer lag, exchange->ingest->bar latency
  (uses `received_at_ns` and `ts_ns` from the envelope)
- Grafana dashboard, k6 load test against the API, README with diagram + measured numbers

## Phase 2: SEC EDGAR fundamentals (not started)
- `services/ingest-edgar/`: bulk `companyfacts` + filing feed + Form 4 insider trades
- Bitemporal facts: valid time (fiscal period) × transaction time (`filed_at`)
- `/fundamentals?as_of=` returns what was known at that time (no look-ahead bias)
- SEC fair access: ≤10 req/s, declared User-Agent with contact info

## Deferred decisions / tech debt
- **Schemas:** JSON now for debuggability. Move to Avro/Protobuf with Redpanda's built-in
  Schema Registry once there are multiple consumers (schema evolution + smaller payloads).
- **Shared message models:** `stream-processor` imports `Envelope`/`Trade` from
  `ingest-prices`, coupling the two services. Extract a shared schema package (or use the
  schema registry) once a third consumer appears.
- **Trade conditions in bars:** every trade counts toward OHLCV today. Real bar builders
  exclude some condition codes (e.g. odd lots don't set high/low/last under CTA/UTP rules).
- **Replication factor 1:** dev only. Prod would use 3 replicas with `min.insync.replicas=2`.
- **Backpressure:** the producer blocks the event loop briefly when its local queue is full.
  Fine at IEX volumes; at SIP volumes move production to a dedicated thread.
- **CI hardening:** pin GitHub Actions by commit SHA; add Dependabot/Renovate.
- **Sample fixture** is hand-built from documented formats; replace it with a real
  `make record-iex` capture once one exists.
