FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /workspace

COPY packages/forup-lake ./packages/forup-lake
COPY packages/forup-web ./packages/forup-web
COPY apps/market-metadata ./apps/market-metadata

RUN pip install --upgrade pip \
    && pip install "./packages/forup-lake[gcs]" "./packages/forup-web" "./apps/market-metadata[gcs]"

WORKDIR /workspace/apps/market-metadata

ENTRYPOINT ["python3", "main.py"]
