# forup

AI-powered quantitative finance exploration.

`forup` is organized as a multi-app monorepo where each runnable service, pipeline, or UI lives as a self-contained app under `apps/`.

## Repository Structure

```text
forup/
├── apps/
│   ├── backtest-engine/            # Strategy-agnostic backtester, purged CV, stats & read-only ledger UX
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (ruff + pytest)
│   ├── derived-market-data/        # Foundational causal 1s bars, daily rollups, EW benchmark & PIT session levels
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (ruff + pytest)
│   ├── forup-hub/                  # Lightweight app index Web UX (forup-hub.cloud.run)
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (ruff + pytest)
│   ├── refdata/            # Point-in-time refdata + splits (DuckDB + ZSTD Parquet + FIGIs)
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (ruff + pytest)
│   ├── massive-ingest/             # Daily Massive S3 flat-files -> Bronze/Silver Parquet pipeline
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (ruff + pytest)
│   ├── price-chart/                # Live (Massive) and historical (GCS) price & volume chart viewer
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (bun test + build)
│   ├── price-ladder-viewer/        # Low-latency browser MD Trader-style price ladder viewer
│   │   └── cloudbuild.yaml         # Path-filtered Cloud Build CI (bun test + build)
│   └── signals/                    # Modular, versioned trading signal & candidate detectors
│       └── cloudbuild.yaml         # Path-filtered Cloud Build CI (ruff + pytest)
├── packages/
│   ├── forup-lake/                 # Shared storage, catalog (datasets.yaml), paths, DuckDB utils, refdata, mini-lake
│   ├── forup-node-lake/            # Zero-dependency Node ESM lake URI, SQL/date helpers & DuckDB/GCS client
│   └── forup-web/                  # Shared dark theme.css, canonical favicon.svg, HTTP/SIGTERM helpers
├── checks/
│   ├── ci_code_review.py           # Thin CLI entrypoint for mandatory Vertex AI PR code review gate
│   ├── review/                     # Modular review engine (policy, git_tools, context, vertex, github, render, agent)
│   ├── review_policy.json          # Declarative models, size/delta caps, risk & lockbox globs
│   ├── eval_code_review.py         # Offline, --smoke & --live golden-diff eval harness (Py3.11+ stdlib-only)
│   ├── eval_cases.json             # 14 synthetic forup PR evaluation fixtures
│   ├── test_ci_code_review.py      # Unit, contract & offline eval tests for the review agent
│   └── test_repo_invariants.py     # Mechanical CI guardrails (catalog sync, no dup storage, 2025 lint)
├── .agents/skills/
│   ├── code-review/                # Canonical RUBRIC.md (CI) + SKILL.md (local) review guides
│   └── new-forup-app/              # On-demand skill for adding and deploying apps
├── docs/
│   ├── architecture.md             # App inventory, packages, GCS data lake, 4-layer separation
│   ├── data-catalog.md             # Auto-generated GCS dataset & schema catalog (do not edit manually)
│   └── research-methodology.md     # Backtesting, execution, detrending, CPCV, and lockbox rules
├── AGENTS.md                       # Lean repo-wide invariants & parallel-agent rules
├── cloudbuild.code-review.yaml     # Fallback reference config matching inline `forup-pr-code-review` trigger
├── cloudbuild.review-smoke.yaml    # Zero-secret live multi-turn Vertex AI smoke test (`forup-pr-review-smoke`)
├── cloudbuild.yaml                 # Root Cloud Build CI (ci-python:3.12 /opt/ci-venv + ci-biome:2.6.12)
├── .dockerignore
├── .gcloudignore
├── .gitignore
└── README.md
```

## Project Context & Documentation

- **[`AGENTS.md`](AGENTS.md)** — Repo-wide invariants (`FORUP_STORAGE_URI` lake root, shared packages, `2025` lockbox, parallel-agent discipline).
- **[`docs/architecture.md`](docs/architecture.md)** — App inventory, shared packages, GCS layout, and Cloud Run/CI standards.
- **[`docs/data-catalog.md`](docs/data-catalog.md)** — Auto-generated source-of-truth dataset catalog from [`datasets.yaml`](packages/forup-lake/src/forup_lake/catalog/datasets.yaml).
- **[`docs/research-methodology.md`](docs/research-methodology.md)** — Locked-in backtesting, execution, detrending, `2025` OOS lockbox, and `select_cpcv_params()` spec.
- **[`.agents/skills/new-forup-app/SKILL.md`](.agents/skills/new-forup-app/SKILL.md)** — Runbook for scaffolding and deploying new apps.

## Apps

| App | Runtime / Stack | Purpose | Docs |
| :--- | :--- | :--- | :--- |
| [`apps/backtest-engine`](apps/backtest-engine) | Python 3.11+, DuckDB, NumPy, SciPy | Strategy-agnostic backtesting engine with RTH-only T+1s NBBO execution, 3-view `ew_sp500_1s` benchmarking, generalized CPCV/walk-forward, PBO/DSR/SPA/Romano-Wolf stats, immutable experiment ledger, hard 2025 lockbox, and read-only Web UX (`forup-be.cloud.run`) | [README](apps/backtest-engine/README.md) |
| [`apps/derived-market-data`](apps/derived-market-data) | Python 3.11+, DuckDB, Parquet, `exchange-calendars` | Strategy-agnostic foundational derived data: causal 1s trade bars (`bars/trades_1s/v=3`), daily rollups (`rollups/{rth_daily_summary,tod_10s_daily}/v=1`), causal 1s `benchmarks/ew_sp500_1s/v=1`, and PIT split-adjusted `baselines/session_levels/v=1` | [README](apps/derived-market-data/README.md) |
| [`apps/forup-hub`](apps/forup-hub) | Python 3.11+ (stdlib) | Lightweight two-column app index Web UX linking to all deployed `forup` web services (`https://forup-hub.cloud.run`) | [README](apps/forup-hub/README.md) |
| [`apps/refdata`](apps/refdata) | Python 3.11+, DuckDB, Parquet, OpenFIGI | Point-in-time universe constituents (`SP500` 2015–2026) and validated splits (`refdata/silver/splits.parquet`) stored as ZSTD Parquet with `composite_figi`/`cik` identifiers, Massive daily-bar validators, TSV export, and web viewer (`forup-r.cloud.run`) | [README](apps/refdata/README.md) |
| [`apps/massive-ingest`](apps/massive-ingest) | Python 3.11+, DuckDB, boto3, GCS | Daily Massive S3 Flat Files ingestion (`files.massive.com`) into Bronze `.csv.gz` and sorted ZSTD Silver Parquet with idempotent ETag manifests | [README](apps/massive-ingest/README.md) |
| [`apps/price-chart`](apps/price-chart) | Node.js, Bun, React, TypeScript, Vite, Canvas 2D, DuckDB | Minimalist live (Massive REST/WS) and historical (GCS Silver Parquet) price and volume chart with auto bar scaling and optional H/L lines (`forup-pc.cloud.run`) | [README](apps/price-chart/README.md) |
| [`apps/price-ladder-viewer`](apps/price-ladder-viewer) | Node.js, Bun, React, TypeScript, Vite, Canvas 2D | Provider-agnostic, responsive cross-asset static price ladder viewer with Web Worker, pluggable feed adapters (`/ws/feed`), and REST snapshot bootstrap (`/api/bootstrap`) | [README](apps/price-ladder-viewer/README.md) |
| [`apps/signals`](apps/signals) | Python 3.11+, DuckDB, Parquet, `exchange-calendars` | Modular plugin/registry app owning versioned signal and feature detectors: `signals/level_touches/v=1` (with lossless on-demand TOD scoring) and `signals/features/level_touches_nbbo/v=1` (`forup-signals` Cloud Run Job) | [README](apps/signals/README.md) |

## Quickstart

### Backtest Engine (`apps/backtest-engine`)

```bash
uv sync --frozen --package forup-backtest-engine --extra gcs --extra dev
source .venv/bin/activate
backtest-engine plan-cv --total-td 1004 --max-lookback-td 60 --mode rules
backtest-engine serve
```

### forup Hub (`apps/forup-hub`)

```bash
uv sync --frozen --package forup-hub --extra dev
source .venv/bin/activate
forup-hub
```

### Derived Market Data (`apps/derived-market-data`)

```bash
uv sync --frozen --package forup-derived-market-data --extra gcs --extra dev
source .venv/bin/activate
derived-market-data run --start 2024-06-10 --end 2024-06-14 --stages bars,benchmark,baselines
derived-market-data validate --start 2024-06-13 --end 2024-06-14
```

### Signals (`apps/signals`)

```bash
uv sync --frozen --package forup-signals --extra gcs --extra dev
source .venv/bin/activate
signals list-detectors
signals run --start 2024-06-13 --end 2024-06-14 --dry-run
signals validate --start 2024-06-13 --end 2024-06-14
```

### Refdata (`apps/refdata`)

```bash
uv sync --frozen --package forup-refdata --extra dev
source .venv/bin/activate
refdata build
refdata sync-splits
refdata members SP500 --date 2026-12-22
refdata export SP500 --date 2026-12-22
refdata serve
```

### Massive Flat-File Ingestion (`apps/massive-ingest`)

```bash
uv sync --frozen --package forup-massive-ingest --extra gcs --extra dev
source .venv/bin/activate
cp apps/massive-ingest/.env.example apps/massive-ingest/.env
massive-ingest sync --dry-run
```

### Price Chart (`apps/price-chart`)

```bash
cd apps/price-chart
bun install && bun run test && bun run build
MASSIVE_API_KEY=your_key npm start
```

### Price Ladder Viewer (`apps/price-ladder-viewer`)

```bash
cd apps/price-ladder-viewer
bun install && bun run test && bun run build
MASSIVE_API_KEY=your_key npm start
```

## Monorepo Conventions (Adding New Apps)

- **Self-contained apps under `apps/<kebab-case-name>/`:** Each app owns its own dependency manifest (`pyproject.toml` or `package.json`), `.env.example`, `.gitignore`, tests, `README.md`, and root-context `Dockerfile` / `cloudbuild.yaml` (using the root `.dockerignore` and `.gcloudignore`). Vendor-specific ingestion apps (like `apps/massive-ingest`) are encouraged.
- **Scoped package names:** Keep Python package names scoped to the app (e.g., `massive_ingest`, not top-level `forup`) so multiple Python apps can coexist without import collisions.
- **Extract shared code only when reused:** Keep vendor-agnostic helpers cleanly decoupled inside an app (for example, `manifest.py`, `convert.py`, and `dates.py` in `apps/massive-ingest`) and promote them into `packages/<pkg-name>/` only once a second app needs them (as done with `forup-lake`, `forup-web`, and `forup-node-lake`).
- **Shared cloud data & secret conventions:**
  - Market-data lake on GCS: `gs://<bucket>/{massive,refdata,derived,signals,experiments}/`
  - GCP Secret Manager names: `massive-api-key`, `massive-s3-access-key-id`, `massive-s3-secret-access-key`
  - Environment overrides: `FORUP_*` (e.g. `FORUP_STORAGE_URI`, `FORUP_LOG_LEVEL`)
- **Cloud Run scale-to-zero standard:** All web services share consistent infrastructure defaults (`min-instances=0`, request-based CPU billing, `startup-cpu-boost`) and offload batch work to Cloud Run Jobs. Apps follow a unified lifecycle:
  - **Client idle & visibility discipline:** Pause background polling immediately when a tab is hidden (HTTP dashboards like `massive-ingest`), pause live WebSockets after a `30s` hidden-tab grace period (`price-ladder-viewer`), sleep after `10m` of inactivity when no jobs are active, and auto-resume on user interaction or tab focus.
  - **Graceful server hygiene:** All Python/Node servers handle `SIGTERM` for clean shutdown; WebSocket relays enforce `30s` ping/pong dead-client reaping, a `15s` unauthenticated-socket timeout, and a `15s` upstream idle close.
- **Path-filtered CI (Google Cloud Build):** Add a dedicated `apps/<app-name>/cloudbuild.yaml` and wire a Cloud Build trigger filtered to `apps/<app-name>/**`. You can also run any app's CI manually from the repo root:
  ```bash
  gcloud builds submit . \
    --config=apps/<app-name>/cloudbuild.yaml \
    --region=us-east1 \
    --default-buckets-behavior=regional-user-owned-bucket \
    --project=<PROJECT_ID>
  ```
