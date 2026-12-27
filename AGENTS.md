# forup Agent Guidelines

`forup` (`blankbits/forup`) is a multi-app quantitative finance monorepo. Each runnable service, pipeline, or UI lives as a self-contained app under `apps/<kebab-case-name>/`.

These instructions are always active for conversations working in this repository. Read the linked docs and workspace skill on demand when relevant:

- Adding, wiring CI for, or deploying an app: [`.agents/skills/new-forup-app/SKILL.md`](.agents/skills/new-forup-app/SKILL.md)
- Data lake inventory, live Cloud Run services/jobs, and 3-layer architecture: [`docs/architecture.md`](docs/architecture.md)
- Backtesting, execution, detrending, CPCV, and statistical rigor decisions: [`docs/research-methodology.md`](docs/research-methodology.md)

## Keep Repo Context in Sync (Definition of Done)

Whenever a change in this repository:
- adds, renames, or removes an app under `apps/`;
- creates, removes, or changes a Cloud Run Service, Cloud Run Job, or custom domain;
- adds or modifies a GCS data lake dataset, prefix, or schema contract; or
- changes a shared convention (CI/CD, scale-to-zero, UI/favicon, Secrets, env vars) or research methodology decision,

update the affected files among `AGENTS.md`, `.agents/skills/new-forup-app/SKILL.md`, `docs/architecture.md`, `docs/research-methodology.md`, and `README.md` **in the same commit**.

To prevent drift, do not copy volatile facts (revision IDs, exact file counts, per-command CLI flags) into multiple docs—point to the source of truth in code instead (e.g., `apps/forup-hub/src/forup_hub/apps.json`, `apps/*/cloudbuild.yaml`, `apps/*/README.md`).

## Monorepo & Code Conventions

- **Self-contained apps:** Place every app under `apps/<kebab-case-name>/` with its own dependency manifest (`pyproject.toml` or `package.json`), `.gitignore`, `.gcloudignore`, `cloudbuild.yaml`, `tests/`, `README.md`, and (when applicable) `.env.example`, `Procfile`, `Dockerfile`, and `deploy/gcp/`.
- **Scoped Python packages:** Use `src/<snake_case>/` matching the app name (never top-level `forup`) so Python apps coexist without import collisions.
- **Shared code extraction:** Keep vendor-agnostic helpers cleanly decoupled inside an app first; promote code into `packages/<pkg-name>/` only once a second app actually needs it.
- **Configuration & secrets:** Prefix app environment overrides with `FORUP_*` (e.g., `FORUP_STORAGE_URI`, `FORUP_LOG_LEVEL`). Never commit `.env` files, credentials, or data artifacts (`*.parquet`, `*.csv.gz`, `*.duckdb`).

## GCP, CI/CD & Deployment Rules

- **Target environment:** GCP project `blankbits`, region `us-east1`, GCS bucket `gs://blankbits-forup-market-data/`. Pass `--project="blankbits"` and `--region="us-east1"` (plus `--billing-project="blankbits"` where applicable) and `--quiet`.
- **Do not touch unrelated resources:** Never modify, stop, or delete `vibe-card` in `us-west1`.
- **No GitHub Actions:** `blankbits` has a GitHub Actions billing lock. Use path-filtered Google Cloud Build configs (`apps/<app>/cloudbuild.yaml`) with `options: { logging: CLOUD_LOGGING_ONLY }`. For manual runs from repo root:
  ```bash
  gcloud builds submit . \
    --config=apps/<app>/cloudbuild.yaml \
    --region=us-east1 \
    --default-buckets-behavior=regional-user-owned-bucket \
    --project=blankbits
  ```
- **Deploy after git push:** Whenever changes to an app under `apps/` are committed and pushed to `main`, deploy the affected Cloud Run Service or Job (unless the user explicitly asks not to). Docs-only commits do not trigger deployments.
- **Cloud Run scale-to-zero standard:** Web services use `min-instances=0`, request-based CPU billing, `startup-cpu-boost`, graceful `SIGTERM` shutdown, and client visibility/idle pause (pause HTTP polling immediately when hidden; pause WebSockets after `30s` hidden grace; sleep after `10m` idle when no jobs are active; auto-resume on interaction/focus). Offload batch work to Cloud Run Jobs.
- **Custom `.cloud.run` domains:** Subdomains must be 6–63 characters (e.g., `forup-<short>.cloud.run`).

## Web UX & Hub Standards

- **Visual parity:** Match the dark trading-desk aesthetic used by `apps/forup-hub`, `apps/market-metadata`, and `apps/massive-ingest` (`#0b1017` background, `#38bdf8` cyan accent, `#2c3b52` borders).
- **Shared favicon:** Serve the canonical double-chevron SVG at `/favicon.svg` (copied from [`.agents/skills/new-forup-app/assets/favicon.svg`](.agents/skills/new-forup-app/assets/favicon.svg)) and reference `<link rel="icon" type="image/svg+xml" href="/favicon.svg" />`.
- **Hub registration:** When deploying a new web UX app, add it to [`apps/forup-hub/src/forup_hub/apps.json`](apps/forup-hub/src/forup_hub/apps.json) with a concise, high-level use-case description (avoid implementation details such as specific index names or storage formats), then redeploy `forup-hub`.

## Shared Data Lake & Secrets

- **GCS layout:** `gs://blankbits-forup-market-data/{massive,refdata,derived}/`
  - `massive/` — Vendor-raw Massive Silver Parquet (read-only downstream; owned by `apps/massive-ingest`).
  - `refdata/` — Canonical point-in-time memberships and splits (owned by `apps/market-metadata`).
  - `derived/` — Rebuildable, `composite_figi`-keyed bars, benchmarks, baselines, candidates, features, and metadata receipts (owned by `apps/candidate-pipeline`; future `experiments/_ledger/` owned by the backtesting app).
- **GCP Secret Manager names:** `massive-api-key`, `massive-s3-access-key-id`, `massive-s3-secret-access-key`.

## Quant Research & Statistical Rigor Guardrails

- **Strict `2025` single-use OOS lockbox:** Research, exploration, audits, and cross-validation use **`2021–2024` only**. Never read, inspect, summarize, or tune on `2025` candidate, NBBO, or return data. Enforce a default date ceiling (`<= 2024-12-31`) in backtesting code with an explicit, audited unlock gate.
- **Terminology:** Always use `td` for trading-day windows (`1td`, `5td`, `20td`, `60td`) and `s` for intraday seconds (`10s`, `60s`, `300s`). Use explicit execution labels (`quote-based NBBO execution`, `sub-second raw tick replay`) rather than ad-hoc shorthand.
- **3-layer separation:** Keep **Candidate Generation** (`apps/candidate-pipeline`, strictly causal `<= signal_ts_ns`), **Backtesting & Validation Engine** (strategy-agnostic simulation, benchmarks, CV, stats, ledger), and **Strategy Definitions** (rules, filters, exits, sizing, concurrency) cleanly separated.

See [`docs/research-methodology.md`](docs/research-methodology.md) for the full locked-in specification and `select_cpcv_params()` reference implementation.
