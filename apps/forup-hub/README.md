# forup Hub (`apps/forup-hub`)

Minimal app index Web UX for deployed `forup` services on Google Cloud Run (`blankbits`, `us-east1`), hosted at **https://forup-hub.cloud.run**.

- **Zero external runtime dependencies:** Pure Python 3 stdlib HTTP server (`forup-hub`).
- **Matches the `forup` dark trading-desk visual style:** Shares the exact palette, typography, compact top toolbar, and dense table layout used by `apps/refdata` and `apps/massive-ingest`.
- **Clean scale-to-zero:** Server-side rendered HTML with a minimal row-click helper (`app.js`), zero background polling, and graceful `SIGTERM` shutdown.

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
uv sync --frozen --package forup-hub --extra dev
source .venv/bin/activate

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
| `GET /assets/app.js` | Minimal row-click navigation helper |
| `GET /favicon.svg` | Shared `forup` SVG favicon |
| `GET /api/apps` | JSON list of indexed apps |
| `GET /api/health` | Health check (`status`, `service`, `app_count`) |

## Cloud Run Deployment (`blankbits`, `us-east1`)

Deploys run automatically via Cloud Build (`forup-cd-forup-hub`) on pushes to `main` touching `apps/forup-hub/**` or `packages/forup-web/**`. Manual deploys must build from the **repo root** so the shared `packages/forup-web` workspace dependency is bundled:

```bash
./apps/forup-hub/deploy/gcp/deploy.sh
```
