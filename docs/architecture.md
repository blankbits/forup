# `forup` Architecture

This document is the durable reference for `forup`'s app inventory, shared packages, GCS data lake model, system boundaries, and Cloud Run / CI/CD standards.

- **Live web URLs:** [`apps/forup-hub/src/forup_hub/apps.json`](../apps/forup-hub/src/forup_hub/apps.json) is the source of truth.
- **Exact GCS dataset schemas & versions:** [`docs/data-catalog.md`](data-catalog.md) (auto-generated from [`packages/forup-lake/src/forup_lake/catalog/datasets.yaml`](../packages/forup-lake/src/forup_lake/catalog/datasets.yaml)).
- **Per-app CLI & local guides:** `apps/<app>/README.md` and `apps/<app>/AGENTS.md`.

## Shared Packages (`packages/`)

| Package | Purpose |
| :--- | :--- |
| `packages/forup-lake` | Declarative data catalog (`datasets.yaml`), unified lake-root `FORUP_STORAGE_URI` resolver (`resolve_lake_uris`), `LocalStorage`/`GCSStorage`, DuckDB helpers, `StageManifest`/`StageReceipt`, PIT `RefdataSnapshot`, and synthetic `2024` mini-lake test fixture (`build_mini_lake`). |
| `packages/forup-node-lake` | Zero-dependency ESM package shared by Node.js viewers (`price-chart`, `price-ladder-viewer`): lake-root `FORUP_STORAGE_URI` resolver, SQL/date/path helpers, cached OAuth bearer-token GCS listing, and dependency-injected serialized DuckDB `httpfs` client. |
| `packages/forup-web` | Zero-dependency shared dark trading-desk CSS tokens (`theme.css`), canonical double-chevron `/favicon.svg`, `compose_app_css()`, HTTP helpers, and graceful `SIGTERM` shutdown. |

## App Inventory & Cloud Run Targets

All Cloud Run Services and Jobs run in GCP project `blankbits`, region `us-east1`. (Never modify unrelated resources such as `vibe-card` in `us-west1`.)

| App | Runtime / Stack | Deployment Type | Custom Domain / Job Names | Role |
| :--- | :--- | :--- | :--- | :--- |
| `apps/backtest-engine` | Python 3.11+, DuckDB, NumPy, SciPy | Cloud Run Service + Job | `https://forup-be.cloud.run`; job `forup-backtest-engine` | Strategy-agnostic backtesting, purged CV, statistical validation, immutable experiment ledger, and read-only Ledger Web UX |
| `apps/derived-market-data` | Python 3.11+, DuckDB, Parquet, `exchange-calendars` | Cloud Run Jobs | `forup-derived-market-data`, `forup-derived-market-data-lite` | Strategy-agnostic foundational derived data: causal 1s bars (`bars/trades_1s/v=3`), daily rollups (`rollups/*/v=1`), `benchmarks/ew_sp500_1s/v=1`, and PIT split-adjusted `baselines/session_levels/v=1` |
| `apps/forup-hub` | Python 3.11+ (stdlib) | Cloud Run Service | `https://forup-hub.cloud.run` | Minimal two-column app index linking to all deployed `forup` web services |
| `apps/refdata` | Python 3.11+, DuckDB, Parquet, OpenFIGI | Cloud Run Service | `https://forup-r.cloud.run` | Point-in-time universe memberships and offline-validated corporate splits (`refdata/`) plus web viewer |
| `apps/massive-ingest` | Python 3.11+, DuckDB, boto3, GCS | Cloud Run Service + Jobs | `https://forup-mi.cloud.run`; jobs `forup-massive-ingest`, `forup-massive-ingest-queue` | Sole writer of `massive/` (`bronze/reference/*.json` + sorted ZSTD Silver Parquet) with idempotent manifests and Monitor Web UX |
| `apps/price-chart` | Node.js, Bun, React, TypeScript, Vite, Canvas 2D | Cloud Run Service | `https://forup-pc.cloud.run` | Live Massive and historical GCS price/volume charting SPA across flexible trading-day windows |
| `apps/price-ladder-viewer` | Node.js, Bun, React, TypeScript, Vite, Canvas 2D | Cloud Run Service | `https://forup-plv.cloud.run` | Low-latency browser MD Trader-style static price ladder viewer with Web Worker and pluggable feed adapters |
| `apps/signals` | Python 3.11+, DuckDB, Parquet, `exchange-calendars` | Cloud Run Job | `forup-signals` | Modular plugin/registry trading signal and candidate detectors (`level_touches`, `level_touches_nbbo`) with lossless on-demand TOD scoring |

## GCS Data Lake Layout

Root bucket: `gs://blankbits-forup-market-data/` (`us-east1`, Autoclass → `ARCHIVE`). **`FORUP_STORAGE_URI` always points to the lake root.**

```text
gs://blankbits-forup-market-data/
├── massive/                                                    # Owned by apps/massive-ingest (read-only downstream)
│   ├── bronze/reference/{splits,tickers}.json                  # Untouched Massive REST reference JSON envelopes
│   ├── silver/us_stocks_sip/{trades,quotes,minute_aggs,day_aggs}_v1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
│   └── _meta/                                                  # Ingestion receipts & ETag manifests
├── refdata/                                                    # Owned by apps/refdata (read-only downstream)
│   ├── silver/{universe_memberships,splits}.parquet
│   └── _meta/manifest.json
├── derived/                                                    # Owned by apps/derived-market-data (rebuildable)
│   ├── bars/trades_1s/v=3/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
│   ├── rollups/{rth_daily_summary,tod_10s_daily}/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
│   ├── benchmarks/ew_sp500_1s/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
│   ├── baselines/session_levels/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
│   └── _meta/{trades_1s,ew_sp500_1s,session_levels}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json
├── signals/                                                    # Owned by apps/signals (rebuildable)
│   ├── level_touches/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
│   ├── features/level_touches_nbbo/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
│   └── _meta/{level_touches,level_touches_nbbo}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json
└── experiments/                                                # Owned by apps/backtest-engine (append-only immutable)
    ├── _ledger/{runs,lockbox_2025}/
    └── runs/{run_id}/
```

## Target 4-Layer Quant System Separation

1. **Foundational Derived Market Data** (`apps/derived-market-data`, writes `derived/`) — Strategy-agnostic causal `bars/trades_1s`, `rollups/*`, `benchmarks/ew_sp500_1s`, and `baselines/session_levels`.
2. **Signals / Candidate Generation** (`apps/signals`, writes `signals/`) — Modular, versioned signal detectors (`level_touches/v=1`, `features/level_touches_nbbo/v=1`).
3. **Backtesting & Statistical Validation** (`apps/backtest-engine`, writes `experiments/`) — Strategy-agnostic execution simulation, 3-view `ew_sp500_1s` reporting, CPCV/walk-forward, PBO/DSR/SPA/Romano-Wolf, immutable ledger, and `2025` OOS lockbox.
4. **Strategy Definitions** *(future separate app/modules)* — Declarative rules, time filters, `gapped_beyond` policy, exits, directionality, sizing, and concurrency limits.

## Cloud Run Scale-to-Zero, Branding & CI/CD

- **Scale-to-zero:** Web services use `min-instances=0`, request-based CPU billing, `startup-cpu-boost`, graceful `SIGTERM` drain, and hidden-tab/idle pausing. Batch jobs run on Cloud Run Jobs.
- **CI/CD (Cloud Build only):** GitHub Actions is disabled on `blankbits`. The repo is linked via Cloud Build 2nd-gen connection `github-blankbits` (`us-east1`) running as least-privilege SA `forup-ci-deployer@blankbits.iam.gserviceaccount.com` (scoped strictly to `forup` Artifact Registry, Cloud Run services/jobs, and runtime SAs):
  - **Required PR Gate (GitHub Ruleset on `main`, zero bypasses):** Direct pushes, force pushes, and deletions on `main` are blocked. Merging requires PRs targeting `main` with green `forup-pr-invariants (blankbits)` and `forup-pr-code-review (blankbits)` checks.
  - **PR Code Review (1 trigger):** `forup-pr-code-review` uses an inline Cloud Build spec (fallback reference: [`cloudbuild.code-review.yaml`](../cloudbuild.code-review.yaml)) on regional image `us-east1-docker.pkg.dev/blankbits/forup/ci-review:3.12` extracting `checks/` and `.agents/` **from `origin/main`** via `git archive` and running [`checks/ci_code_review.py`](../checks/ci_code_review.py) (thin CLI with `--preflight` JSON mode over modular `checks/review/{policy,git_tools,context,vertex,github,render,agent}.py`, stdlib-only Python 3.11+), [`checks/review_policy.json`](../checks/review_policy.json), and [`.agents/skills/code-review/RUBRIC.md`](../.agents/skills/code-review/RUBRIC.md) (plus all ancestor-directory `AGENTS.md` files) as least-privilege SA `forup-code-reviewer@blankbits.iam.gserviceaccount.com` (`roles/aiplatform.user`, `roles/logging.logWriter`, `roles/artifactregistry.reader` on `forup`, `roles/secretmanager.secretAccessor` on `forup-code-review-github-token`). Deterministically short-circuits generated/lockfile-only PRs (`PASS`, 0 LLM calls) and hard-fails oversized PRs (`> 1,200` added non-generated lines or `> 30` files), superseded PR heads (exit `1`), and secret/`2025` OOS lockbox paths **before calling Vertex AI**. Runs parallel pre-LLM GitHub/token I/O, pre-packs changed files (deduping fully pre-packed new files from inline `-U3` diff) plus zero-LLM sibling tests with `--attr-source` trusted gitattributes, streams via Vertex AI SSE, routes diffs with single-pass `weighted_churn` and constant-`thinkingLevel` tiers to preserve the implicit prefix cache (`fast`: `gemini-helium` `LOW` docs-only / `MEDIUM` small code, 4 turns; `standard`: `gemini-helium` `MEDIUM`, 5 turns; `deep`: `gemini-4-neon` `HIGH` for small gate edits / `MEDIUM` for larger `deep` PRs, 4–5 turns; `delta`: `MEDIUM`, 4 turns), enforces structured findings (`severity`, `lens` enum, `path`, `start_line`, `end_line`, `issue`, `fix`) with in-loop blob-length/path/contradiction grounding validation, posts a sticky summary comment with a collapsed machine-readable JSON block and author-bound HMAC-v2 delta re-review state (`GITHUB_REVIEW_TOKEN`; requires trusted `author_association` or optional env-pinned `FORUP_REVIEW_TRUSTED_APP_ID` / `FORUP_REVIEW_BOT_LOGIN`, picking the earliest trusted sticky match to prevent copy-paste replay) plus best-effort native GitHub inline PR review comments (`event: COMMENT`, diff-hunk validated), emits structured Cloud Logging JSON telemetry (tokens, cache hit ratio, estimated USD cost, latency), and fails closed on any `[Blocker]` finding or execution error (`[Warning]`/`[Cleanup]` are non-blocking). Regressions are covered by [`checks/eval_code_review.py`](../checks/eval_code_review.py) and [`checks/eval_cases.json`](../checks/eval_cases.json) (14 cases; offline in `pytest`, `--smoke` live canary, parallel `--live` with `expected_lens` checking).
  - **PR Review Smoke (1 path-filtered trigger):** `forup-pr-review-smoke` runs [`cloudbuild.review-smoke.yaml`](../cloudbuild.review-smoke.yaml) on PRs touching review-engine files (`checks/ci_code_review.py`, `checks/review/**`, `checks/review_policy.json`, `checks/eval_code_review.py`, `checks/eval_cases.json`, `.agents/skills/code-review/RUBRIC.md`, `cloudbuild.review-smoke.yaml`) using **zero secrets** and the PR's **own** code against real Vertex AI (`gemini-helium` & `gemini-4-neon` multi-turn `read_file` → `_append_user_nudge` → `submit_review` wire checks plus 2 canary eval cases) so wire-format bugs are caught before merging to `main`.
  - **PR CI (12 path-filtered triggers):** Run root `cloudbuild.yaml` (using pre-synced `ci-python:3.12` with `/opt/ci-venv` for workspace-wide `ruff` on `apps packages checks`, `pyright` on `checks/`, and `pytest -v checks`, plus parallel Alpine `ci-biome:2.6.12` for Biome lint), package `packages/*/cloudbuild.yaml`, and app `apps/*/cloudbuild.yaml` on PRs targeting `main`.
  - **Main CI (4 triggers):** Run `cloudbuild.yaml` and `packages/*/cloudbuild.yaml` on pushes to `main`.
  - **Main CD (8 path-filtered triggers):** Test-gated auto-deploy via root [`cloudbuild.cd-python.yaml`](../cloudbuild.cd-python.yaml) and [`cloudbuild.cd-node.yaml`](../cloudbuild.cd-node.yaml) (ignoring `**/*.md`), updating each app's Artifact Registry image and Cloud Run Service(s)/Job(s).
- **Docker deploys:** All services and jobs (Python and Node/Vite) build from the **repo root** so shared packages (`packages/forup-lake`, `packages/forup-node-lake`, `packages/forup-web`) and `theme.css` are bundled cleanly into Artifact Registry images.
- **Secrets:** GCP Secret Manager names `massive-api-key`, `massive-s3-access-key-id`, `massive-s3-secret-access-key`, `forup-code-review-github-token`.
