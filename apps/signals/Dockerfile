FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /workspace

COPY packages/forup-lake ./packages/forup-lake
COPY apps/signals ./apps/signals

RUN pip install --upgrade pip \
    && pip install "./packages/forup-lake[gcs]" "./apps/signals[gcs]"

WORKDIR /workspace/apps/signals

ENTRYPOINT ["signals"]
CMD ["status"]
