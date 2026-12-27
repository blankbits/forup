# `forup` Architecture

This document is the durable reference for `forup`'s app inventory, GCS data lake layout, 3-layer quant system separation, and shared Cloud Run / CI/CD standards.

For live web URLs, treat [`apps/forup-hub/src/forup_hub/apps.json`](../apps/forup-hub/src/forup_hub/apps.json) as the source of truth. For per-app CLI flags and setup commands, see each app's `README.md`.

## App Inventory & Cloud Run Targets

All Cloud Run Services and Jobs run in GCP project `blankbits`, region `us-east1`. (Never modify unrelated resources such as `vibe-card` in `us-west1`.)

| App | Runtime / Stack | Deployment Type | Custom Domain / Job Names | Role | Docs |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `apps/backtest-engine` | Python 3.11+, DuckDB, NumPy, SciPy | Cloud Run Service + Job | `https://forup-be.cloud.run`; job `forup-backtest-engine` | Strategy-agnostic backtesting engine with RTH-only T+1s NBBO execution, 3-view `ew_sp500_1s` benchmarking, generalized CPCV/walk-forward, PBO/DSR/SPA/Romano-Wolf stats, immutable ledger, hard 2025 lockbox, and read-only Web UX | [`README.md`](../apps/backtest-engine/README.md) |
| `apps/candidate-pipeline` | Python 3.11+, DuckDB, Parquet, `exchange-calendars` | Cloud Run Jobs | `forup-candidate-pipeline`, `forup-candidate-pipeline-lite` | Strictly causal (`<= signal_ts_ns`) 1s bars, `ew_sp500_1s` benchmark, PIT baselines, level-touch candidates, and NBBO features | [`README.md`](../apps/candidate-pipeline/README.md) |
| `apps/forup-hub` | Python 3.11+ (stdlib) | Cloud Run Service | `https://forup-hub.cloud.run` | Minimal two-column app index linking to all deployed `forup` web services | [`README.md`](../apps/forup-hub/README.md) |
| `apps/market-metadata` | Python 3.11+, DuckDB, Parquet, OpenFIGI | Cloud Run Service | `https://forup-mm.cloud.run` | Point-in-time universe memberships and validated corporate splits stored as ZSTD Parquet, plus web viewer | [`README.md`](../apps/market-metadata/README.md) |
| `apps/massive-ingest` | Python 3.11+, DuckDB, boto3, GCS | Cloud Run Service + Jobs | `https://forup-mi.cloud.run`; jobs `forup-massive-ingest`, `forup-massive-ingest-queue` | Daily Massive S3 flat-files ingestion into Bronze `.csv.gz` and sorted ZSTD Silver Parquet with idempotent manifests | [`README.md`](../apps/massive-ingest/README.md) |
| `apps/price-chart` | Node.js, Bun, React, TypeScript, Vite, Canvas 2D, DuckDB | Cloud Run Service | `https://forup-pc.cloud.run` | Minimalist live (Massive API) and historical (GCS Silver Parquet) price and volume chart with auto bar scaling and H/L markers | [`README.md`](../apps/price-chart/README.md) |
| `apps/price-ladder-viewer` | Node.js, Bun, React, TypeScript, Vite, Canvas 2D | Cloud Run Service | `https://forup-plv.cloud.run` | Low-latency browser MD Trader-style price ladder viewer with Web Worker and pluggable feed adapters | [`README.md`](../apps/price-ladder-viewer/README.md) |

## GCS Data Lake Layout

Root bucket: `gs://blankbits-forup-market-data/` (`us-east1`, Autoclass → `ARCHIVE`).

```text
gs://blankbits-forup-market-data/
├── massive/                                                    # Owned by apps/massive-ingest (read-only downstream)
│   └── silver/us_stocks_sip/
│       ├── trades_v1/
│       ├── quotes_v1/
│       ├── minute_aggs_v1/
│       └── day_aggs_v1/
├── refdata/                                                    # Owned by apps/market-metadata (read-only downstream)
│   └── silver/
│       ├── universe_memberships.parquet
│       └── splits.parquet
└── derived/                                                    # Rebuildable, composite_figi-keyed research tables
    ├── bars_1s/                                                # Owned by apps/candidate-pipeline
    │   ├── trades_1s/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    │   ├── rth_daily_summary/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    │   └── tod_10s_daily/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── benchmarks/                                             # Owned by apps/candidate-pipeline
    │   └── ew_sp500_1s/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── baselines/                                              # Owned by apps/candidate-pipeline
    │   ├── session_levels/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    │   └── tod_volume_profiles/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── candidates/                                             # Owned by apps/candidate-pipeline
    │   └── level_touches/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── features/                                               # Owned by apps/candidate-pipeline
    │   └── level_touches_nbbo/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── _meta/{stage}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json        # Idempotent per-day stage receipts
    └── experiments/                                            # Owned by apps/backtest-engine
        ├── _ledger/{runs,lockbox_2025}/                        # Append-only immutable run & lockbox logs
        └── runs/{run_id}/                                      # report.json, trades/daily_returns/cv_paths Parquet
```

Data ownership rules:
- Vendor-raw data stays grouped under its vendor prefix (`massive/`) near the bucket root.
- Downstream apps read `massive/` and `refdata/` strictly read-only.
- Everything under `derived/` is rebuildable from `massive/` + `refdata/`.

## 3-Layer Quant System Separation

Keep responsibilities strictly separated across three layers so research infrastructure never couples to any single trading hypothesis:

```text
[1. Candidate Generation]          apps/candidate-pipeline (built)
    Strictly causal (<= signal_ts_ns) bars, benchmarks, baselines,
    level-touch candidates, and NBBO snapshot features.
                 │
                 ▼
[2. Backtesting & Validation]      apps/backtest-engine (built, strategy-agnostic)
    Strategy protocol, quote-based NBBO execution simulation,
    3-view return/benchmark reporting (ew_sp500_1s), CV splitting
    (CPCV + walk-forward), PBO/DSR/SPA/Romano-Wolf, immutable run
    ledger, tape-correction sensitivity audit, and 2025 OOS lockbox.
                 │
                 ▼
[3. Strategy Definitions]          Future separate app/modules
    Declarative entry rules (v1) / optional ML meta-labeling (v2),
    session time filters, gapped_beyond policy, re-trigger rules,
    exit criteria, directionality, sizing, and concurrency limits.
```

See [`research-methodology.md`](research-methodology.md) for the exact contract and locked-in statistical rules.

## Cloud Run Scale-to-Zero & CI/CD Standard

- **Compute separation:** Web UX services scale to zero (`min-instances=0`, request-based CPU billing, `startup-cpu-boost`) and offload long-running batch work to Cloud Run Jobs.
- **Client visibility & idle discipline:**
  - HTTP polling dashboards (e.g., `massive-ingest`) pause background polling immediately when a browser tab is hidden.
  - WebSocket UIs (e.g., `price-ladder-viewer`) pause live sockets after a `30s` hidden-tab grace period.
  - Active clients sleep after `10m` of inactivity when no jobs are running and auto-resume on user interaction or focus.
- **Graceful server hygiene:**
  - Python and Node servers handle `SIGTERM` for clean shutdown.
  - WebSocket relays enforce `30s` ping/pong dead-client reaping, `15s` unauthenticated-socket timeout, and `15s` upstream idle close.
- **Path-filtered CI (Cloud Build only):**
  - GitHub Actions is disabled due to a billing lock on `blankbits`.
  - Every app provides `apps/<app>/cloudbuild.yaml` (`options: { logging: CLOUD_LOGGING_ONLY }`), executed via Cloud Build triggers filtered to `apps/<app>/**` or submitted manually from the repo root.
- **Shared branding:**
  - Deployed web apps share the dark trading-desk theme (`#0b1017` background, `#38bdf8` cyan accent, `#2c3b52` borders) and serve the canonical double-chevron SVG favicon at `/favicon.svg` ([`.agents/skills/new-forup-app/assets/favicon.svg`](../.agents/skills/new-forup-app/assets/favicon.svg)).
  - `.cloud.run` custom subdomains must be 6–63 characters.

## Secrets & Environment Variables

- **GCP Secret Manager:** `massive-api-key`, `massive-s3-access-key-id`, `massive-s3-secret-access-key`.
- **Environment variable prefix:** `FORUP_*` (e.g., `FORUP_STORAGE_URI`, `FORUP_LOG_LEVEL`).
