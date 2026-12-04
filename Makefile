COMPOSE := docker compose -f infra/docker-compose.yml
RPK     := $(COMPOSE) exec redpanda rpk
INGEST  := uv run python -m ingest_prices
TOPIC   ?= trades.raw
N       ?= 10
STAMP   := $(shell date +%Y%m%d-%H%M%S)

.DEFAULT_GOAL := help
.PHONY: help setup up down nuke ps logs test test-all lint fmt replay ingest-test ingest-iex \
        record-test record-iex consume topics docker-build

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

setup: ## Install Python 3.12 + all deps into .venv
	uv sync

up: ## Start Redpanda, Console, TimescaleDB, Redis and wait until healthy
	$(COMPOSE) up -d --wait

down: ## Stop the stack (keeps data volumes)
	$(COMPOSE) down

nuke: ## Stop the stack AND delete its data volumes
	$(COMPOSE) down -v

ps: ## Show container status
	$(COMPOSE) ps

logs: ## Tail stack logs
	$(COMPOSE) logs -f --tail=100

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

replay: ## Replay the sample fixture into the running stack
	$(INGEST) --source replay --replay-file tests/fixtures/sample_session.jsonl

ingest-test: ## Stream Alpaca's 24/7 test feed (FAKEPACA); needs keys in .env
	$(INGEST) --source test

ingest-iex: ## Stream live IEX data for SYMBOLS; needs keys in .env, market hours
	$(INGEST) --source iex

record-test: ## Like ingest-test, and also save raw frames to data/recordings/
	$(INGEST) --source test --record data/recordings/test-$(STAMP).jsonl

record-iex: ## Like ingest-iex, and also save raw frames to data/recordings/
	$(INGEST) --source iex --record data/recordings/iex-$(STAMP).jsonl

consume: ## Print N messages from TOPIC (e.g. make consume TOPIC=ingest.dlq N=5)
	$(RPK) topic consume $(TOPIC) --offset start --num $(N)

topics: ## List topics and partition counts
	$(RPK) topic list

docker-build: ## Build the ingester image
	docker build -f services/ingest-prices/Dockerfile -t fluidtrade/ingest-prices:dev .
