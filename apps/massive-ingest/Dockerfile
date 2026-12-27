FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    FORUP_CONFIG_PATH=/workspace/apps/massive-ingest/config/pipeline.yaml

WORKDIR /workspace

COPY packages/forup-lake ./packages/forup-lake
COPY packages/forup-web ./packages/forup-web
COPY apps/massive-ingest ./apps/massive-ingest

RUN pip install --upgrade pip \
    && pip install "./packages/forup-lake[gcs]" "./packages/forup-web" "./apps/massive-ingest[gcs]" \
    && python3 -c "import duckdb; duckdb.sql('INSTALL httpfs')"

WORKDIR /workspace/apps/massive-ingest

ENTRYPOINT ["massive-ingest"]
CMD ["--config", "/workspace/apps/massive-ingest/config/pipeline.yaml", "sync"]
