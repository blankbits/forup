FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /workspace

COPY packages/forup-lake ./packages/forup-lake
COPY apps/candidate-pipeline ./apps/candidate-pipeline

RUN pip install --upgrade pip \
    && pip install "./packages/forup-lake[gcs]" "./apps/candidate-pipeline[gcs]"

WORKDIR /workspace/apps/candidate-pipeline

ENTRYPOINT ["candidate-pipeline"]
CMD ["status"]
