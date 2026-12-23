FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install package with GCS support for Cloud Run Job execution.
COPY pyproject.toml README.md ./
COPY src ./src
COPY config ./config

RUN pip install --upgrade pip && pip install ".[gcs]"

# Default command runs the daily incremental sync.
# Override args in Cloud Run Jobs (e.g. `backfill --start ... --end ...`) when needed.
ENTRYPOINT ["flatfile-ingest"]
CMD ["sync", "--config", "/app/config/pipeline.yaml"]
