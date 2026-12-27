FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /workspace

COPY packages/forup-lake ./packages/forup-lake
COPY packages/forup-web ./packages/forup-web
COPY apps/refdata ./apps/refdata

RUN pip install --upgrade pip \
    && pip install "./packages/forup-lake[gcs]" "./packages/forup-web" "./apps/refdata[gcs]"

WORKDIR /workspace/apps/refdata

ENTRYPOINT ["python3", "main.py"]
