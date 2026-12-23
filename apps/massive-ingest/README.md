# Massive Flat-File Ingest (`apps/massive-ingest`)

A standalone Python/DuckDB ingestion CLI, run control plane, and monitoring Web UX (`https://forup-mi.cloud.run`) that pulls unaltered raw vendor data from **Massive** (`files.massive.com` S3 Flat Files) for any arbitrary set of **ticker symbols**, **universes** from [`apps/market-metadata`](../market-metadata), and **dates**, storing lossless sorted **ZSTD Parquet** on local disk or **Google Cloud Storage (GCS)**.

Default datasets include **both raw `us_stocks_sip/trades_v1` and raw `us_stocks_sip/quotes_v1`**, alongside `us_stocks_sip/minute_aggs_v1` and `us_stocks_sip/day_aggs_v1`.

## Storage Architecture

```text
<FORUP_STORAGE_URI>/
├── silver/                                        # Lossless ZSTD Parquet, Hive-partitioned by date
│   ├── us_stocks_sip/trades_v1/year=2026/month=12/date=2026-12-22/data.parquet
│   ├── us_stocks_sip/quotes_v1/year=2026/month=12/date=2026-12-22/data.parquet
│   ├── us_stocks_sip/minute_aggs_v1/year=2026/month=12/date=2026-12-22/data.parquet
│   └── us_stocks_sip/day_aggs_v1/year=2026/month=12/date=2026-12-22/data.parquet
├── _meta/
│   ├── {dataset}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json  # Concurrency-safe per-day receipts
│   └── _runs/{run_id}/{run.json,shards/shard-*.json} # Run state & live shard heartbeats
└── bronze/                                        # Opt-in full-market .csv.gz (disabled by default)
```

### Key Features (Including Patterns Adapted from `reup`)
- **Raw trades + raw quotes by default:** Preserves unaltered vendor columns, condition codes, and nanosecond UTC timestamps as `BIGINT` (`int64`, never `float64`) in sorted ZSTD Parquet.
- **Arbitrary symbols, universes, and dates:** Pass `--symbols`, `--symbols-file`, `--universes`, `--dates` (including `YYYY-MM-DD..YYYY-MM-DD` spans), `--dates-file`, or `--start`/`--end`. Combining `--universes` and `--symbols` takes their sorted union.
- **Storage-level verification before skipping:** Checks actual Silver Parquet existence, non-zero byte size, receipt size match, local `PAR1` footer bytes, schema version, and Massive S3 ETag. Valid supersets (e.g., asking for `AAPL MSFT` when `SP500` exists) are skipped safely; expanding with new symbols union-merges existing + new symbols so previously ingested tickers are never lost.
- **Resilient, fast throughput:** Multipart `boto3` downloads, automatic DuckDB `httpfs` streaming for `> 4 GiB` files (e.g. `quotes_v1`) with fallback to download, overlapped async Silver upload (from `reup`), immediate `.csv.gz` unlink to protect `/tmp` tmpfs, deterministic Cloud Run task-array sharding, and an end-of-shard retry pass (from `reup`).
- **CLI-driven Web UX (`https://forup-mi.cloud.run`):** Dark institutional UI matching `price-ladder-viewer` and `market-metadata` for monitoring runs, viewing per-shard progress & recent file events, pausing/resuming/deleting active runs, and launching new runs — every mutation delegates directly to the `massive-ingest runs` CLI.

## CLI Quickstart

```bash
cd apps/massive-ingest
uv venv .venv && source .venv/bin/activate
uv pip install -e ".[gcs,research,dev]"

# Ingest raw trades + quotes + bars for arbitrary symbols and explicit dates
massive-ingest ingest --symbols AAPL MSFT NVDA --dates 2026-12-18 2026-12-22

# Combine market-metadata universe + extra symbols over a range
massive-ingest ingest --universes SP500 --symbols SPY QQQ --start 2026-01-01 --end 2026-12-22

# Manage tracked runs (local subprocess or Cloud Run Jobs backend)
massive-ingest runs list
massive-ingest runs start --name "SP500 Q4" --universes SP500 --start 2026-10-01 --end 2026-12-22 --tasks 10
massive-ingest runs show <run_id>
massive-ingest runs pause <run_id>
massive-ingest runs resume <run_id>
massive-ingest runs delete <run_id>

# Run the Web UX locally
massive-ingest serve --host 127.0.0.1 --port 8080 --backend local

# Check lake summary from receipts
massive-ingest status
```

## Cloud Deployment (`blankbits`, `us-east1`)

- **Web UX:** `https://forup-mi.cloud.run` (Cloud Run Service `massive-ingest`, 1 vCPU / 1Gi, public, invokes Cloud Run Job via job-scoped `roles/run.developer`).
- **Worker Job:** `forup-massive-ingest` (Cloud Run Job, 8 vCPU / 32Gi, `--parallelism=20`, sized for raw `trades_v1` + `quotes_v1`).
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
.venv/bin/ruff check src tests examples
.venv/bin/pytest -v
node --check src/massive_ingest/static/app.js
```
