FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    FORUP_CONFIG_PATH=/app/config/pipeline.yaml

WORKDIR /app

# Install package with GCS support for Cloud Run Job execution.
COPY pyproject.toml README.md ./
COPY src ./src
COPY config ./config

RUN pip install --upgrade pip && pip install ".[gcs]" \
    && python3 -c "import duckdb; duckdb.sql('INSTALL httpfs')"

# Default command runs the daily incremental sync.
# Override args in Cloud Run Jobs (e.g. `backfill --start ... --end ... --universes SP500`).
ENTRYPOINT ["massive-ingest"]
CMD ["--config", "/app/config/pipeline.yaml", "sync"]
