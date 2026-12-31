COMPOSE := docker compose -f infra/docker-compose.yml
RPK     := $(COMPOSE) exec redpanda rpk
INGEST  := uv run python -m fluidtrade.ingest
TOPIC   ?= trades.raw
N       ?= 10
STAMP   := $(shell date +%Y%m%d-%H%M%S)

.DEFAULT_GOAL := help
.PHONY: help setup up down nuke ps logs topics db psql test test-all lint fmt \
        replay ingest-test ingest-iex record-iex consume \
        bar-writer bar-writer-once api

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

setup: ## Install Python 3.12 + all deps into .venv
	uv sync

up: ## Start Redpanda, Console, TimescaleDB, wait until healthy, create topics
	$(COMPOSE) up -d --wait
	$(MAKE) topics

down: ## Stop the stack (keeps data volumes)
	$(COMPOSE) down

nuke: ## Stop the stack AND delete its data volumes
	$(COMPOSE) down -v

ps: ## Show container status
	$(COMPOSE) ps

logs: ## Tail stack logs
	$(COMPOSE) logs -f --tail=100

# The leading "-" lets make carry on if the topics already exist.
topics: ## Create the topics (safe to re-run) and list them
	-$(RPK) topic create trades.raw --partitions 3
	-$(RPK) topic create ingest.dlq --partitions 1
	$(RPK) topic list

db: ## Apply sql/schema.sql to TimescaleDB (safe to re-run)
	$(COMPOSE) exec -T timescaledb psql -U fluidtrade -d marketdata -v ON_ERROR_STOP=1 < sql/schema.sql

psql: ## Open a psql shell on TimescaleDB
	$(COMPOSE) exec timescaledb psql -U fluidtrade -d marketdata

test: ## Unit tests (no Docker needed)
	uv run pytest -m "not integration"

test-all: ## Unit + integration tests (needs Docker)
	uv run pytest

lint: ## ruff lint, format check, mypy
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

fmt: ## Auto-format and fix lint where possible
	uv run ruff format .
	uv run ruff check --fix .

replay: ## Replay the sample session into Redpanda
	$(INGEST) --replay tests/fixtures/sample_session.jsonl

ingest-test: ## Stream Alpaca's 24/7 test feed (FAKEPACA); needs keys in .env
	$(INGEST) --feed test

ingest-iex: ## Stream live IEX trades for SYMBOLS; needs keys in .env, market hours
	$(INGEST) --feed iex

record-iex: ## Like ingest-iex, and also save every message to data/
	$(INGEST) --feed iex --record data/iex-$(STAMP).jsonl

bar-writer: ## Write trades.raw into TimescaleDB (run `make db` first; Ctrl-C to stop)
	uv run python -m fluidtrade.bar_writer

bar-writer-once: ## Same, but exit once caught up
	uv run python -m fluidtrade.bar_writer --until-idle

api: ## Run the read API on http://localhost:8000 (docs at /docs), reloads on code changes
	uv run uvicorn fluidtrade.api:app --reload

consume: ## Print N messages from TOPIC (e.g. make consume TOPIC=ingest.dlq N=5)
	$(RPK) topic consume $(TOPIC) --offset start --num $(N)
