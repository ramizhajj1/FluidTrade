-- TimescaleDB schema for FluidTrade. Safe to run more than once (`make db`).

-- One row per trade read from trades.raw.
CREATE TABLE IF NOT EXISTS trades (
    ts          TIMESTAMPTZ NOT NULL,  -- exchange time of the trade
    symbol      TEXT        NOT NULL,
    trade_id    BIGINT      NOT NULL,
    exchange    TEXT        NOT NULL,
    price       NUMERIC     NOT NULL,  -- exact, like Decimal in Python
    size        BIGINT      NOT NULL,
    conditions  TEXT[]      NOT NULL DEFAULT '{}',
    tape        TEXT        NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,  -- when the ingester got it
    source      TEXT        NOT NULL,
    -- Identifies a trade, so a re-delivered message hits ON CONFLICT DO NOTHING.
    -- TimescaleDB requires the time column in every unique key.
    PRIMARY KEY (symbol, trade_id, ts)
);

SELECT create_hypertable('trades', by_range('ts'), if_not_exists => TRUE);

-- For "latest trades for a symbol" and "a symbol between two times".
CREATE INDEX IF NOT EXISTS trades_symbol_ts_idx ON trades (symbol, ts DESC);

-- 1-minute OHLCV bars, kept up to date by TimescaleDB.
CREATE MATERIALIZED VIEW IF NOT EXISTS bars_1m
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', ts) AS bucket,
    symbol,
    first(price, ts) AS open,
    max(price)       AS high,
    min(price)       AS low,
    last(price, ts)  AS close,
    sum(size)        AS volume,
    count(*)         AS trade_count
FROM trades
GROUP BY bucket, symbol;

-- Every minute, recompute the last hour of bars, except the current minute,
-- which is still filling up.
SELECT add_continuous_aggregate_policy('bars_1m',
    start_offset      => INTERVAL '1 hour',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE);
