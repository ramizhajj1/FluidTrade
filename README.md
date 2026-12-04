# FluidTrade

Real-time and historical US equities market data platform. It streams Alpaca IEX
trades and quotes through Redpanda into TimescaleDB and Redis, and serves them through
a FastAPI gateway. It's infrastructure only, not a trading bot.

> 🚧 Work in progress. Milestone 1 (ingestion) is done. Architecture diagram and measured
> latency numbers arrive in Milestone 5. See [docs/ROADMAP.md](docs/ROADMAP.md).

## Quick start
Prerequisites: [uv](https://docs.astral.sh/uv/) and Docker.

```bash
cp .env.example .env          # add your Alpaca keys
make setup                    # Python 3.12 + deps
make up                       # Redpanda, Console, TimescaleDB, Redis
make replay                   # push the sample session into Redpanda
make consume TOPIC=trades.raw
```
Redpanda Console: http://localhost:8080
