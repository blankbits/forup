FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /workspace

COPY packages/forup-web ./packages/forup-web
COPY apps/forup-hub ./apps/forup-hub

RUN pip install --upgrade pip \
    && pip install "./packages/forup-web" "./apps/forup-hub"

WORKDIR /workspace/apps/forup-hub

ENTRYPOINT ["forup-hub"]
CMD ["--host", "0.0.0.0", "--port", "8080"]
