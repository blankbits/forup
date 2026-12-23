# forup

AI-powered quantitative finance exploration.

`forup` is organized as a multi-app monorepo where each runnable service, pipeline, or UI lives as a self-contained app under `apps/`.

## Repository Structure

```text
forup/
├── apps/
│   ├── flatfile-ingest/            # Daily Massive S3 flat-files -> Bronze/Silver Parquet pipeline
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (ruff + pytest)
│   └── price-ladder/               # Low-latency browser MD Trader-style price ladder viewer
│       └── cloudbuild.yaml         # Path-filtered Cloud Build CI (bun test + build)
├── .gcloudignore
├── .gitignore
└── README.md
```

## Apps

| App | Runtime / Stack | Purpose | Docs |
| :--- | :--- | :--- | :--- |
| [`apps/flatfile-ingest`](apps/flatfile-ingest) | Python 3.11+, DuckDB, boto3, GCS | Daily S3 Flat Files ingestion (`files.massive.com`) into Bronze `.csv.gz` and sorted ZSTD Silver Parquet with idempotent ETag manifests | [README](apps/flatfile-ingest/README.md) |
| [`apps/price-ladder`](apps/price-ladder) | Node.js, Bun, React, TypeScript, Vite, Canvas 2D | Provider-agnostic, responsive cross-asset static price ladder viewer with Web Worker, pluggable feed adapters (`/ws/feed`), and REST snapshot bootstrap (`/api/bootstrap`) | [README](apps/price-ladder/README.md) |

## Quickstart

### Flat-File Ingestion (`apps/flatfile-ingest`)

```bash
cd apps/flatfile-ingest
uv venv .venv && source .venv/bin/activate
uv pip install -e ".[gcs,research,dev]"
cp .env.example .env
flatfile-ingest sync --dry-run
```

### Live Price Ladder (`apps/price-ladder`)

```bash
cd apps/price-ladder
bun install && bun run test && bun run build
MASSIVE_API_KEY=your_key npm start
```

## Monorepo Conventions (Adding New Apps)

- **Self-contained apps under `apps/<kebab-case-name>/`:** Each app owns its own dependency manifest (`pyproject.toml` or `package.json`), `.env.example`, `.gitignore`, `.gcloudignore`, tests, `README.md`, and optional `Dockerfile` / `deploy/` scripts.
- **Scoped package names:** Keep Python package names scoped to the app (e.g., `flatfile_ingest`, not top-level `forup`) so multiple Python apps can coexist without import collisions.
- **Extract shared code only when reused:** Create a `packages/<pkg-name>/` directory only once logic is genuinely shared by two or more apps.
- **Shared cloud data & secret conventions:**
  - Market-data lake on GCS: `gs://<bucket>/massive/{bronze,silver,_meta}/`
  - GCP Secret Manager names: `massive-api-key`, `massive-s3-access-key-id`, `massive-s3-secret-access-key`
  - Environment overrides: `FORUP_*` (e.g. `FORUP_STORAGE_URI`, `FORUP_LOG_LEVEL`)
- **Path-filtered CI (Google Cloud Build):** Add a dedicated `apps/<app-name>/cloudbuild.yaml` and wire a Cloud Build trigger filtered to `apps/<app-name>/**`. You can also run any app's CI manually from the repo root:
  ```bash
  gcloud builds submit --project=<PROJECT_ID> --config=apps/<app-name>/cloudbuild.yaml .
  ```
