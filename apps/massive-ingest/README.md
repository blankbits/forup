# Massive Flat-File Ingest (`apps/massive-ingest`)

A standalone, backfill- and cron-ready Python/DuckDB pipeline that pulls bulk historical tick and bar data from **Massive** (`files.massive.com` S3 Flat Files), filters each trading day to exact **point-in-time index constituents** from [`apps/market-metadata`](../market-metadata), and stores unaltered vendor rows as sorted **ZSTD Parquet** on local disk or **Google Cloud Storage (GCS)**.

## Storage Architecture

```text
<FORUP_STORAGE_URI>/
├── silver/                                        # Lossless ZSTD Parquet, Hive-partitioned by date
│   └── us_stocks_sip/trades_v1/year=2026/month=12/date=2026-12-21/data.parquet
├── _meta/                                         # Concurrency-safe per-day receipts (ETag, schema & universe hash)
│   └── us_stocks_sip/trades_v1/days/2026/12/2026-12-21.json
└── bronze/                                        # Opt-in raw vendor .csv.gz (disabled by default: keep_bronze: false)
    └── us_stocks_sip/trades_v1/2026/12/2026-12-21.csv.gz
```

### Module Layout & Vendor Boundary

- **Massive-specific:** `massive_s3.py`, `datasets.py`, `config.py`, `pipeline.py`, `cli.py`
- **Market-metadata integration:** `universe.py` (loads `silver/universe_memberships.parquet` + `_meta/manifest.json` once per run; supports union across multiple indexes)
- **Vendor-agnostic lake primitives:** `storage.py`, `manifest.py`, `convert.py`, `query.py`

### Design Principles
- **Point-in-time constituent filtering before sorting:** Uses a DuckDB `SEMI JOIN` against the trading day's active index constituents (`SP500`, or a union like `--universes SP500 NDX`, or `--universes all` for unfiltered full market) *before* sorting, cutting CPU, RAM, and multi-year storage dramatically with zero survivorship bias.
- **Unaltered lossless Silver Parquet:** Preserves raw unadjusted prices, condition code strings (e.g. `"12,37"`), and nanosecond UTC timestamps as `BIGINT` (`int64`, never `float64`) compressed with ZSTD. Raw full-market `.csv.gz` Bronze archival is disabled by default (`keep_bronze: false`).
- **Concurrency-safe parallel backfills:** Each `(dataset, trading_date)` writes its own receipt JSON (`_meta/{dataset}/days/YYYY/MM/YYYY-MM-DD.json`) with GCS blob metadata fingerprints, so parallel Cloud Run Job task arrays (`--tasks=40`) never contend on a shared manifest and resume cleanly on retries.
- **Fast transfers & tmpfs protection:** Multipart `boto3` downloads (`max_pool_connections=32`), immediate `.csv.gz` deletion after DuckDB conversion (protecting Cloud Run `/tmp` tmpfs), and automatic DuckDB `httpfs` streaming for huge files (`> 4 GiB`, such as `us_stocks_sip/quotes_v1`).
- **Cheap multi-year storage:** Deployed bucket (`gs://blankbits-forup-market-data`, `us-east1`) uses **GCS Autoclass** with `ARCHIVE` terminal class (automatic tiering down to ~\$1.20/TB-month with \$0 backtest retrieval fees).
- **Zero-secret git repo:** Massive credentials come strictly from environment variables (`.env` locally, GCP Secret Manager in Cloud Run Jobs).

## Quickstart (Local)

```bash
cd apps/massive-ingest

# 1. Install package (with optional gcs/research/dev extras)
uv venv .venv && source .venv/bin/activate
uv pip install -e ".[gcs,research,dev]"

# 2. Build market-metadata refdata locally (once)
(cd ../market-metadata && uv venv .venv && uv pip install --python .venv/bin/python -e ".[gcs,dev]" && .venv/bin/market-metadata build)

# 3. Configure Massive credentials locally (gitignored)
cp .env.example .env
# Edit .env with MASSIVE_S3_ACCESS_KEY_ID and MASSIVE_S3_SECRET_ACCESS_KEY

# 4. Preview a backfill filtered to point-in-time S&P 500 constituents
massive-ingest backfill --start 2026-12-18 --end 2026-12-22 --universes SP500 --dry-run

# 5. Run a backfill (multiple indexes or 'all' for unfiltered full market)
massive-ingest backfill --start 2026-12-18 --end 2026-12-22 --universes SP500
massive-ingest backfill --start 2026-12-18 --end 2026-12-22 --universes SP500 NDX --workers 2
massive-ingest backfill --start 2026-12-18 --end 2026-12-22 --universes all

# 6. Check status from per-day receipts
massive-ingest status
```

## Cloud Execution on GCP (`blankbits`)

### 1. Provision / Update Job Infrastructure
[`deploy/gcp/setup_daily_job.sh`](deploy/gcp/setup_daily_job.sh) ensures the Autoclass GCS bucket, publishes `market-metadata` refdata to `gs://<bucket>/refdata`, builds the Docker image via Cloud Build, configures the service account + least-privilege IAM, and deploys the `forup-massive-ingest` Cloud Run Job. **Cloud Scheduler is disabled by default** (`ENABLE_SCHEDULER=false`).

```bash
export PROJECT_ID=blankbits
./apps/massive-ingest/deploy/gcp/setup_daily_job.sh
```

### 2. Run Manual Parallel Backfills
Use [`deploy/gcp/run_backfill.sh`](deploy/gcp/run_backfill.sh) to fan out across Cloud Run Job task arrays (`--tasks` shards deterministically via `CLOUD_RUN_TASK_INDEX` / `CLOUD_RUN_TASK_COUNT`):

```bash
PROJECT_ID=blankbits ./apps/massive-ingest/deploy/gcp/run_backfill.sh \
  --start 2020-01-01 --end 2026-12-22 --universes SP500 --tasks 40
```

Supported flags: `--start`, `--end`, `--universes "SP500 NDX"`, `--datasets "..."`, `--tasks N`, `--workers W`, `--task-timeout 3600s`, `--force`, `--dry-run`, `--wait` / `--async`.

### 3. Enable Daily Cron Later (When Ready)
Massive publishes each trading day's Flat Files by ~11:00 AM ET on T+1. When you are ready to turn on daily automated sync (`Tue–Sat` at `12:30 PM America/New_York`), run:

```bash
PROJECT_ID=blankbits ./apps/massive-ingest/deploy/gcp/enable_daily_schedule.sh
```

Dates after `market-metadata`'s `coverage_end` automatically carry forward the latest open-ended constituents (`valid_to IS NULL`) with a warning unless `--no-carry-forward` is passed. Updating `market-metadata` changes each affected date's `universe_hash`, causing subsequent runs to re-ingest only affected dates.

## Querying Silver Parquet

```bash
python examples/query_ticks.py --storage gs://blankbits-forup-market-data/massive \
  --ticker AAPL --start 2026-12-01 --end 2026-12-21
```

Or directly in DuckDB / Python via [`src/massive_ingest/query.py`](src/massive_ingest/query.py) (includes single-ticker scans and `ASOF JOIN` trade-to-NBBO alignment).

## Running Tests & Lint

```bash
cd apps/massive-ingest
pytest -v
ruff check src tests examples
```
