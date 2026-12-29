FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /usr/local/bin/uv

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/workspace/.venv/bin:$PATH" \
    FORUP_CONFIG_PATH=/workspace/apps/massive-ingest/config/pipeline.yaml

WORKDIR /workspace

COPY pyproject.toml uv.lock ./
COPY packages/forup-lake/pyproject.toml packages/forup-lake/README.md ./packages/forup-lake/
COPY packages/forup-web/pyproject.toml packages/forup-web/README.md ./packages/forup-web/
COPY apps/backtest-engine/pyproject.toml apps/backtest-engine/README.md ./apps/backtest-engine/
COPY apps/derived-market-data/pyproject.toml apps/derived-market-data/README.md ./apps/derived-market-data/
COPY apps/forup-hub/pyproject.toml apps/forup-hub/README.md ./apps/forup-hub/
COPY apps/massive-ingest/pyproject.toml apps/massive-ingest/README.md ./apps/massive-ingest/
COPY apps/refdata/pyproject.toml apps/refdata/README.md ./apps/refdata/
COPY apps/signals/pyproject.toml apps/signals/README.md ./apps/signals/
COPY packages/forup-lake/src ./packages/forup-lake/src
COPY packages/forup-web/src ./packages/forup-web/src
COPY apps/massive-ingest/src ./apps/massive-ingest/src
COPY apps/massive-ingest/config ./apps/massive-ingest/config

RUN uv sync --frozen --no-cache --no-dev --package forup-massive-ingest --extra gcs \
    && useradd --create-home --shell /bin/sh app

USER app
RUN python3 -c "import duckdb; duckdb.sql('INSTALL httpfs')"

WORKDIR /workspace/apps/massive-ingest

ENTRYPOINT ["massive-ingest"]
CMD ["--config", "/workspace/apps/massive-ingest/config/pipeline.yaml", "sync"]
