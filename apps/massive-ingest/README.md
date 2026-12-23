# Massive Flat-File Ingest (`apps/massive-ingest`)

A standalone, daily-runnable Python/DuckDB pipeline that pulls bulk historical tick and bar data from **Massive** (`files.massive.com` S3 Flat Files) into a **Bronze → Silver** layout on local disk or **Google Cloud Storage (GCS)**.

## Storage Architecture

```text
<FORUP_STORAGE_URI>/
├── bronze/                                        # Immutable raw vendor .csv.gz (optional, Archive-tier friendly)
│   └── us_stocks_sip/trades_v1/2026/12/2026-12-21.csv.gz
├── silver/                                        # Lossless ZSTD Parquet, Hive-partitioned by date
│   └── us_stocks_sip/trades_v1/year=2026/month=12/date=2026-12-21/data.parquet
└── _meta/                                         # Idempotent per-dataset manifests (ETags, row counts, schema versions)
    └── us_stocks_sip/trades_v1/manifest.json
```

### Module Layout & Vendor Boundary

This app is intentionally Massive-specific and self-contained (for simple Docker/Cloud Build packaging), while keeping vendor-agnostic lake primitives decoupled internally so they can be promoted into `packages/` later if a second Python app needs them:

- **Massive-specific:** `massive_s3.py`, `datasets.py`, `config.py`, `pipeline.py`, `cli.py`
- **Vendor-agnostic lake primitives:** `storage.py`, `manifest.py`, `convert.py`, `query.py`

### Design Principles
- **Prefix-driven daily sync (no hardcoded trading calendars):** Lists Massive's `{dataset}/{YYYY}/{MM}/` S3 prefix over a trailing `lookback_days` window (default 7 calendar days), naturally skipping weekends/holidays and automatically catching late drops or vendor restatements via ETag comparison.
- **Lossless Silver Parquet:** Preserves raw unadjusted prices, condition code strings (e.g. `"12,37"`), and all nanosecond UTC timestamps as `BIGINT` (`int64`, never `float64`). Corporate action adjustments belong in a separate reference/derived layer.
- **Sorted for fast queries:** Each daily Parquet file is sorted out-of-core by `(ticker, sip_timestamp, ...)` (or `(ticker, window_start)` for aggregates) via DuckDB with ZSTD compression. Filtering on `date` and `ticker` uses both Hive partition pruning and Parquet row-group min/max pruning.
- **Zero-secret git repo:** Massive credentials come strictly from environment variables (`.env` locally, GCP Secret Manager in Cloud Run Jobs).

## Quickstart (Local)

```bash
cd apps/massive-ingest

# 1. Install package (with optional gcs/research/dev extras)
uv venv .venv && source .venv/bin/activate
uv pip install -e ".[gcs,research,dev]"

# 2. Configure Massive credentials locally (gitignored)
cp .env.example .env
# Edit .env with MASSIVE_S3_ACCESS_KEY_ID and MASSIVE_S3_SECRET_ACCESS_KEY

# 3. Preview what a daily sync will pull
massive-ingest sync --dry-run

# 4. Run daily incremental sync (default: last 7 calendar days)
massive-ingest sync

# 5. Backfill a specific historical range
massive-ingest backfill --start 2026-12-01 --end 2026-12-21 \
  --datasets us_stocks_sip/day_aggs_v1 us_stocks_sip/trades_v1

# 6. Check manifest status
massive-ingest status
```

## Querying Silver Parquet

```bash
python examples/query_ticks.py --ticker AAPL --start 2026-12-01 --end 2026-12-21
```

Or directly in DuckDB / Python via [`src/massive_ingest/query.py`](src/massive_ingest/query.py) (includes single-ticker scans and `ASOF JOIN` trade-to-NBBO alignment).

## Daily Execution on GCP

Massive publishes each trading day's Flat Files by ~11:00 AM ET the following day. [`deploy/gcp/setup_daily_job.sh`](deploy/gcp/setup_daily_job.sh) provides a ready-to-run template for:
1. A GCS bucket with a 30-day lifecycle transition of `massive/bronze/` to **Archive** storage class.
2. A **Cloud Run Job** (`forup-massive-ingest`) built from [`Dockerfile`](Dockerfile) reading Massive credentials from **Secret Manager**.
3. A **Cloud Scheduler** trigger (`forup-massive-ingest-trigger`) running `Tue–Sat` at `12:30 PM America/New_York`.

The script resolves the app directory automatically, so it can be run from either the repo root or `apps/massive-ingest/`:

```bash
export PROJECT_ID=blankbits
./apps/massive-ingest/deploy/gcp/setup_daily_job.sh
```

## Running Tests & Lint

```bash
cd apps/massive-ingest
pytest -v
ruff check src tests examples
```
