# Build context is the repo root (it's a uv workspace):
#   docker build -f services/ingest-prices/Dockerfile .

# ---- build stage: resolve deps into a venv with uv ----
FROM ghcr.io/astral-sh/uv:0.5.11-python3.12-bookworm-slim AS builder
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0
WORKDIR /app

# Dependencies first, so this layer is cached until the lockfile changes.
COPY pyproject.toml uv.lock ./
COPY services/ingest-prices/pyproject.toml services/ingest-prices/pyproject.toml
RUN uv sync --frozen --no-dev --package ingest-prices --no-install-workspace

# Then the code itself.
COPY services/ingest-prices services/ingest-prices
RUN uv sync --frozen --no-dev --package ingest-prices --no-editable

# ---- runtime stage: just Python and the venv, as a non-root user ----
FROM python:3.12.8-slim-bookworm
RUN useradd --create-home --uid 10001 app
COPY --from=builder --chown=app:app /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1
USER app
WORKDIR /app
ENTRYPOINT ["python", "-m", "ingest_prices"]
