# forup Hub (`apps/forup-hub`)

Minimal app index Web UX for deployed `forup` services on Google Cloud Run (`blankbits`, `us-east1`), hosted at **https://forup-hub.cloud.run**.

- **Zero external runtime dependencies:** Pure Python 3 stdlib HTTP server (`main.py` / `forup-hub`).
- **Matches the `forup` dark trading-desk visual style:** Shares the exact palette, typography, compact top toolbar, and dense table layout used by `apps/market-metadata` and `apps/massive-ingest`.
- **Clean scale-to-zero:** Server-side rendered HTML with zero client JS, zero background polling, and graceful `SIGTERM` shutdown.

## Adding or Updating Apps

Edit [`src/forup_hub/apps.json`](src/forup_hub/apps.json) to add, rename, or update deployed web app entries:

```json
[
  {
    "name": "App Name",
    "url": "https://example.cloud.run",
    "description": "Concise one-line description."
  }
]
```

## Quickstart

```bash
cd apps/forup-hub
uv venv .venv && source .venv/bin/activate
uv pip install -e ".[dev]"

# Run locally (http://127.0.0.1:8080)
forup-hub

# Lint & test
ruff check src tests
pytest -v
```

## HTTP Endpoints

| Endpoint | Description |
| :--- | :--- |
| `GET /` | Server-rendered app index (`APP` and `DESCRIPTION` columns) |
| `GET /assets/app.css` | Stylesheet |
| `GET /api/apps` | JSON list of indexed apps |
| `GET /api/health` | Health check (`status`, `service`, `app_count`) |

## Cloud Run Deployment (`blankbits`, `us-east1`)

```bash
cd apps/forup-hub
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud alpha run deploy forup-hub \
  --project="blankbits" \
  --billing-project="blankbits" \
  --source . --no-build --base-image=python313 --run-upload \
  --region="us-east1" \
  --cpu=1 --memory=512Mi \
  --allow-unauthenticated \
  --labels=managed-by=antigravity \
  --domain="forup-hub.cloud.run" \
  --quiet
```
