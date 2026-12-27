FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /workspace

COPY packages/forup-lake ./packages/forup-lake
COPY apps/derived-market-data ./apps/derived-market-data

RUN pip install --upgrade pip \
    && pip install "./packages/forup-lake[gcs]" "./apps/derived-market-data[gcs]"

WORKDIR /workspace/apps/derived-market-data

ENTRYPOINT ["derived-market-data"]
CMD ["status"]
