---
name: new-forup-app
description: >-
  Use this skill when scaffolding, adding, wiring CI for, or deploying a new app
  in the blankbits/forup monorepo so it matches all shared layout, Cloud Build,
  Cloud Run scale-to-zero, favicon/UI, forup-hub registration, and documentation
  conventions.
---

# Adding a New App to `forup`

Follow this runbook whenever creating or deploying an app under `apps/` in `blankbits/forup`.

## 1. Scope & Boundary Check

1. Read [`docs/architecture.md`](../../../docs/architecture.md) to verify the new app's responsibility does not overlap existing apps and follows the 3-layer separation (Candidate Generation vs. Backtesting & Validation Engine vs. Strategy Definitions).
2. If the app touches backtesting, cross-validation, execution simulation, or strategy evaluation, read [`docs/research-methodology.md`](../../../docs/research-methodology.md) first (especially the strict `2025` OOS lockbox and `select_cpcv_params()` spec).
3. Choose a `<kebab-case-name>` for `apps/<kebab-case-name>/` and a matching `<snake_case>` Python package name under `src/<snake_case>/` (never use top-level `forup`).
4. Do **not** prematurely extract code into `packages/`—only promote shared helpers once a second app reuses them.

## 2. Standard Directory Skeleton

```text
apps/<kebab-case-name>/
├── src/<snake_case>/          # Scoped Python package (or src/ for Node/TS)
│   └── static/favicon.svg     # Web apps only: copied from ./assets/favicon.svg
├── tests/                     # Unit & integration tests
├── cloudbuild.yaml            # Path-filtered Google Cloud Build CI
├── pyproject.toml             # Or package.json (+ bun.lock) for Node/TS
├── .gitignore
├── .gcloudignore
├── .env.example               # Optional: document FORUP_* overrides (no real secrets)
├── README.md                  # Quickstart, CLI/API, deployment, tests
├── Procfile                   # Optional: Cloud Run buildpack/source web server
├── Dockerfile                 # Required for Cloud Run Jobs / custom runtime images
└── deploy/gcp/                # Optional: setup_job.sh / schedule scripts
```

## 3. Cloud Build CI (`apps/<kebab-case-name>/cloudbuild.yaml`)

Do **not** add GitHub Actions workflows (`blankbits` has a GitHub Actions billing lock).

**Python template:**

```yaml
# Cloud Build CI config for apps/<kebab-case-name>.
# Triggered on changes to `apps/<kebab-case-name>/**`, or run manually from repo root:
#   gcloud builds submit . \
#     --config=apps/<kebab-case-name>/cloudbuild.yaml \
#     --region=us-east1 \
#     --default-buckets-behavior=regional-user-owned-bucket \
#     --project=blankbits

steps:
  - id: install
    name: ghcr.io/astral-sh/uv:python3.12-bookworm-slim
    dir: apps/<kebab-case-name>
    entrypoint: bash
    args:
      - -ceu
      - |
        uv venv .venv
        uv pip install --python .venv/bin/python -e ".[dev]"

  - id: lint
    name: ghcr.io/astral-sh/uv:python3.12-bookworm-slim
    dir: apps/<kebab-case-name>
    entrypoint: .venv/bin/ruff
    args: ["check", "src", "tests"]

  - id: test
    name: ghcr.io/astral-sh/uv:python3.12-bookworm-slim
    dir: apps/<kebab-case-name>
    entrypoint: .venv/bin/pytest
    args: ["-v"]

options:
  logging: CLOUD_LOGGING_ONLY
```

**Node / TypeScript template:** Mirror `apps/price-ladder-viewer/cloudbuild.yaml` using `oven/bun:1` with `bun install --frozen-lockfile`, `bun run test`, and `bun run build`.

Run CI manually from the repo root to verify:

```bash
gcloud builds submit . \
  --config=apps/<kebab-case-name>/cloudbuild.yaml \
  --region=us-east1 \
  --default-buckets-behavior=regional-user-owned-bucket \
  --project=blankbits
```

## 4. Web Service Checklist (Cloud Run Service)

Apply all of the following when the app serves HTTP/WebSockets:

- **Visual parity:** Match the dark trading-desk theme from `apps/forup-hub` / `apps/market-metadata` / `apps/massive-ingest` (`#0b1017` background, `#38bdf8` cyan accent, `#2c3b52` borders).
- **Shared favicon:** Copy [`./assets/favicon.svg`](./assets/favicon.svg) to `static/favicon.svg` (or `public/favicon.svg` for Vite/Node), serve it at `GET /favicon.svg` with `image/svg+xml`, and include:
  ```html
  <link rel="icon" type="image/svg+xml" href="/favicon.svg" />
  ```
- **Scale-to-zero lifecycle:**
  - `min-instances=0`, request-based CPU billing, `startup-cpu-boost`.
  - Handle `SIGTERM` cleanly so the server drains and exits quickly.
  - Client polling dashboards pause background fetches immediately when the tab is hidden; WebSocket apps pause after a `30s` hidden-tab grace period; sleep after `10m` idle when no active jobs exist; auto-resume on user interaction or tab focus.
  - WebSocket relays enforce `30s` ping/pong dead-client reaping, `15s` unauthenticated-socket timeout, and `15s` upstream idle close.
- **Custom `.cloud.run` domain:** Subdomains must be **6–63 characters** (e.g., `forup-<short>.cloud.run`). Note that 5-character `forup.cloud.run` is rejected by Cloud Run (`INVALID_ARGUMENT`).
- **Deploy command template** (reference `apps/forup-hub/README.md` for live source-deploy flags):
  ```bash
  CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud alpha run deploy <service-name> \
    --project="blankbits" \
    --billing-project="blankbits" \
    --source . --no-build --base-image=python313 --run-upload \
    --region="us-east1" \
    --cpu=1 --memory=512Mi \
    --allow-unauthenticated \
    --labels=managed-by=antigravity \
    --domain="forup-<short>.cloud.run" \
    --quiet
  ```
- **Register in `forup-hub`:** Add an entry to [`apps/forup-hub/src/forup_hub/apps.json`](../../../apps/forup-hub/src/forup_hub/apps.json) with a concise, high-level use-case description (avoid implementation details like specific index names or file formats), run `forup-hub` tests, commit/push, and redeploy `forup-hub`.

## 5. Batch Pipeline Checklist (Cloud Run Job)

Apply when the app runs finite/scheduled compute (similar to `apps/candidate-pipeline` and `apps/massive-ingest`):

- Include a `Dockerfile` and `deploy/gcp/setup_job.sh` targeting `PROJECT_ID=blankbits` and region `us-east1` (never touch `vibe-card` in `us-west1`).
- Keep writes idempotent and emit per-day/run metadata receipts (e.g., `derived/_meta/<stage>/days/{YYYY}/{MM}/{YYYY-MM-DD}.json` or `derived/experiments/_ledger/` for backtests).
- Read `massive/` and `refdata/` strictly read-only.

## 6. Sync Docs, Push & Verify

1. Run local lint and tests (`ruff check src tests && pytest -v`, or `bun run test && bun run build`).
2. Update in the same commit:
   - Root [`README.md`](../../../README.md) (directory tree, Apps table, Quickstart).
   - [`docs/architecture.md`](../../../docs/architecture.md) (app inventory, Cloud Run service/job, any new GCS prefix).
   - [`AGENTS.md`](../../../AGENTS.md) if any shared convention changed.
3. Commit and push to `main`.
4. Deploy the affected Cloud Run Service(s) or Job(s) to `blankbits` / `us-east1` (unless the user asked not to).
5. Verify live state:
   - For web services: confirm `Ready: True` and HTTP `200` on `/` and `/favicon.svg` (with `image/svg+xml`). Also verify `forup-hub` if registered.
   - For jobs: verify the Cloud Build image succeeded and run a targeted smoke execution (respecting the `2025` OOS lockbox for research data).
