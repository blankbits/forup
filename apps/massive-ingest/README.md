# Massive Flat-File Ingest (`apps/massive-ingest`)

A standalone Python/DuckDB ingestion CLI, run control plane, and monitoring Web UX (`https://forup-mi.cloud.run`) that is the **single source of truth for all Massive API access** (`files.massive.com` S3 flat files + `api.massive.com` REST reference endpoints) for the **entire US equities market**, storing lossless **ZSTD Parquet** and untouched Bronze reference JSON on local disk or **Google Cloud Storage (GCS)**.

Default datasets include **both raw `us_stocks_sip/trades_v1` and raw `us_stocks_sip/quotes_v1`**, alongside `us_stocks_sip/minute_aggs_v1` and `us_stocks_sip/day_aggs_v1`. Reference snapshots (`reference/splits_v1` and `reference/tickers_v3`) are synced on demand via `massive-ingest sync-reference` (or selected in the Web UX / `ingest` / `runs start`). Point-in-time index membership filtering (e.g. `SP500`) from [`apps/refdata`](../refdata) is applied at **query time** via `query_universe_ticks(...)`, so each `(dataset, trading_date)` file is ingested **once** and never re-downloaded when universes change.

## Storage Architecture

```text
<FORUP_STORAGE_URI>/massive/
├── silver/                                        # Full US market lossless ZSTD Parquet
│   ├── us_stocks_sip/trades_v1/year=2026/month=12/date=2026-12-22/data.parquet
│   ├── us_stocks_sip/quotes_v1/year=2026/month=12/date=2026-12-22/data.parquet
│   ├── us_stocks_sip/minute_aggs_v1/year=2026/month=12/date=2026-12-22/data.parquet
│   └── us_stocks_sip/day_aggs_v1/year=2026/month=12/date=2026-12-22/data.parquet
├── _meta/
│   ├── {dataset}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json  # Concurrency-safe per-day receipts
│   ├── reference/{splits_v1,tickers_v3}/latest.json  # REST reference snapshot receipts
│   └── _runs/{run_id}/{run.json,shards/shard-*.json} # Run state & live shard heartbeats
└── bronze/
    ├── reference/splits.json                      # Massive /stocks/v1/splits raw envelope
    └── reference/tickers.json                     # Massive /v3/reference/tickers (active+delisted)
```

### Key Features
- **Centralized Massive API boundary:** All Massive S3 and REST interactions (`MASSIVE_API_KEY`, `MASSIVE_S3_*`) live exclusively inside `apps/massive-ingest`. Downstream apps such as `apps/refdata` consume `bronze/reference/*.json` and `silver/us_stocks_sip/*` strictly offline.
- **Full US market, lossless Parquet V2 ZSTD-9 + 1s sparse NBBO:** Preserves unaltered vendor columns, condition codes, and nanosecond UTC timestamps as `BIGINT` (`int64`, never `float64`) for `trades_v1`, `minute_aggs_v1`, and `day_aggs_v1` using Parquet V2 (`DELTA_BINARY_PACKED` / `BYTE_STREAM_SPLIT`), ZSTD level 9, and compact unsigned integer widths (`UINTEGER` for sizes/transactions). `quotes_v1` stores cleaned, sparse 1-second NBBO snapshots (`bucket_end_ts` right-closed causal buckets, deterministic `(sip_timestamp, sequence_number)` tie-breaking, `quote_updates` count, `is_locked` flag, and `is_valid_nbbo` tombstone flag for invalid/crossed end-of-second quotes).
- **Query-time universe filtering:** Join full-market Silver Parquet against `refdata`'s `universe_memberships.parquet` using `massive_ingest.query.query_universe_ticks(...)` (or `examples/query_ticks.py --universe SP500`).
- **Storage-level verification & legacy upgrade:** Verifies Silver Parquet existence, non-zero size, receipt match, CRC32C upload checksums, `PAR1` header/footer magic bytes, schema version, and Massive S3 ETag. Legacy filtered v1/v2 receipts are flagged (`full_market=False`) and upgraded automatically.
- **Safe streaming & cancellation:** Files `> 12 GiB` stream directly from Massive S3 via DuckDB `httpfs`; non-sampled files `> 3 GiB` (`sort_max_source_bytes`) stream with `preserve_insertion_order=true` to avoid OOM on Cloud Run `/tmp` tmpfs. Downloads stage to `.part` with byte-size and gzip header validation, and cancellation interrupts DuckDB cleanly with zero partial files stored.
- **CLI-driven, scale-to-zero Web UX (`https://forup-mi.cloud.run`):** Monitor runs, browse the storage tree with ingestion timestamps, estimate skip fractions dynamically, and pause/resume/delete/clear run history — every mutation delegates directly to the `massive-ingest runs` CLI. Auto-refresh runs every **3s** while runs are active, backs off to **60s** when idle, stops immediately when the tab is hidden, and pauses after **10 min** of idle inactivity so Cloud Run scales cleanly to zero.

## CLI Quickstart

```bash
# From repo root (recommended)
uv sync --frozen --package forup-massive-ingest --extra gcs --extra dev
source .venv/bin/activate

# Ingest full-market trades + quotes + bars for explicit dates
massive-ingest ingest --dates 2026-12-18 2026-12-22

# Backfill a date range for selected datasets
massive-ingest ingest --start 2026-01-01 --end 2026-12-22 \
  --datasets us_stocks_sip/trades_v1 us_stocks_sip/quotes_v1

# Manage tracked runs (local subprocess or Cloud Run Jobs backend)
massive-ingest runs list
massive-ingest runs start --name "2026 Q4" --start 2026-10-01 --end 2026-12-22 --tasks 10
massive-ingest runs show <run_id>
massive-ingest runs pause <run_id>
massive-ingest runs resume <run_id>
massive-ingest runs delete <run_id>
massive-ingest runs clear [--all]

# Run a multi-year tactical backfill queue (attaches to active runs, skips completed slices)
massive-ingest runs batch --start 2021-01-01 --end 2025-12-31 --tasks 20 --dry-run
massive-ingest runs batch --start 2021-01-01 --end 2025-12-31 --tasks 20

# Run the Web UX locally
massive-ingest serve --host 127.0.0.1 --port 8080 --backend local

# Check lake summary from receipts
massive-ingest status

# Query ticks filtered to point-in-time SP500 at query time
python examples/query_ticks.py --storage gs://blankbits-forup-market-data \
  --universe SP500 --start 2026-12-22 --end 2026-12-22
```

## Cloud Deployment (`blankbits`, `us-east1`)

- **Web UX:** `https://forup-mi.cloud.run` (Cloud Run Service `massive-ingest`, 1 vCPU / 1Gi, public, invokes Cloud Run Job via job-scoped `roles/run.developer`).
- **Worker Job:** `forup-massive-ingest` (Cloud Run Job, 8 vCPU / 32Gi, `--parallelism=20`, sized for full-market raw `trades_v1` + `quotes_v1`).
- **Queue Job (serverless backfill orchestrator):** `forup-massive-ingest-queue` (Cloud Run Job, 1 vCPU / 1Gi, `--tasks=1 --max-retries=0 --task-timeout=86400s`). Runs `massive-ingest runs batch` directly against GCS and the Cloud Run Jobs API (so the Web UX stays scaled to zero), skips already-complete slices, attaches to any active matching slice, auto-resumes transient failures, stops immediately if paused/cancelled in the Web UX, and exits `0` to scale to zero once the backfill completes.
- **Storage:** `gs://blankbits-forup-market-data` (Autoclass enabled, `ARCHIVE` terminal storage class).
- **Daily cron (disabled by default):** Enable later when ready via:
  ```bash
  PROJECT_ID=blankbits ./apps/massive-ingest/deploy/gcp/enable_daily_schedule.sh
  ```

Re-deploy both the worker job and web UX anytime with:

```bash
PROJECT_ID=blankbits ./apps/massive-ingest/deploy/gcp/setup_daily_job.sh
```

## Running Tests & Lint

```bash
cd apps/massive-ingest
../../.venv/bin/ruff check src tests examples
../../.venv/bin/pytest -v
node --check src/massive_ingest/static/app.js
```
