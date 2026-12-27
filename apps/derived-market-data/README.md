# Derived Market Data (`apps/derived-market-data`)

Strategy-agnostic foundational derived market data pipeline for `forup`, backed by **DuckDB**, **ZSTD Parquet V2**, and shared [`packages/forup-lake`](../../packages/forup-lake) infrastructure.

Reads vendor-raw Massive Silver trade ticks (`massive/silver/us_stocks_sip/trades_v1/`) and canonical reference data (`refdata/silver/{universe_memberships,splits}.parquet`) strictly read-only, and materializes rebuildable, versioned, `composite_figi`-keyed tables under `derived/`.

## Owned Datasets & Storage Layout

```text
<FORUP_STORAGE_URI>/
├── massive/                                                   # Read-only vendor data
│   └── silver/us_stocks_sip/trades_v1/
├── refdata/                                                   # Read-only canonical refdata
│   └── silver/{universe_memberships,splits}.parquet
└── derived/                                                   # Owned by apps/derived-market-data
    ├── bars/trades_1s/v=3/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── rollups/rth_daily_summary/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── rollups/tod_10s_daily/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── benchmarks/ew_sp500_1s/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── baselines/session_levels/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    └── _meta/{stage}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json
```

Exact column definitions live in [`docs/data-catalog.md`](../../docs/data-catalog.md) (generated from [`datasets.yaml`](../../packages/forup-lake/src/forup_lake/catalog/datasets.yaml)).

## Key Design Decisions

- **Zero duplicated infrastructure:** All storage backends, lake-root `FORUP_STORAGE_URI` resolution, catalog validation, DuckDB pragmas, receipts (`StageManifest`/`StageReceipt`), and PIT `RefdataSnapshot` come directly from `packages/forup-lake`.
- **Hybrid `trades_1s` correction replay (v3) & companion rollups:** Primary OHLCV performs real-time tape replay (`correction IN (0, 7, 8)`, restoring `correction = 1` originals from `correction = 12`). Sparse `settled_*_override` columns feed settled daily rollups (`rth_daily_summary` and `tod_10s_daily`) emitted atomically alongside `trades_1s`.
- **Causal 1s `ew_sp500_1s` benchmark (v1):** Dense RTH 1-second equal-weight return series built strictly from active PIT `SP500` members in `trades_1s`, with zero backward backfill and carry-forward on quiet seconds.
- **PIT split-adjusted `session_levels` (v1) & on-demand TOD scoring:** Reads only prior sessions `d < trading_date`, applies causal split factors over `d < execution_date <= trading_date`, and exposes `compute_tod_baselines_for_points(...)` for lossless on-demand `10s` TOD volume baseline scoring from `tod_10s_daily`.
- **Receipt compatibility:** Preserves stage names (`trades_1s`, `ew_sp500_1s`, `session_levels`), schema versions (`3`, `1`, `1`), and `stage_config_hash()` payloads so existing `_meta/{stage}/days/*.json` receipts remain valid.
- **Strict `2025` lockbox discipline:** Examples, tests, and default validation runs use `2021–2024` dates only.

## Quickstart

```bash
cd apps/derived-market-data
uv venv .venv && source .venv/bin/activate
uv pip install -e ../../packages/forup-lake -e ".[gcs,dev]"

# Stage-by-stage execution (idempotent & Cloud Run Job shardable)
derived-market-data build-bars --start 2024-06-10 --end 2024-06-14 --include-warmup
derived-market-data build-benchmark --start 2024-06-10 --end 2024-06-14
derived-market-data build-baselines --start 2024-06-10 --end 2024-06-14

# Or run all foundational stages in topological order
derived-market-data run --start 2024-06-10 --end 2024-06-14 --stages bars,benchmark,baselines

# Inspect receipts & validate all 5 tables
derived-market-data status
derived-market-data validate --start 2024-06-13 --end 2024-06-14
```

## Cloud Run Jobs Deployment (`blankbits`, `us-east1`)

Deploys `forup-derived-market-data` (8 vCPU / 16Gi) and `forup-derived-market-data-lite` (4 vCPU / 8Gi) with `FORUP_STORAGE_URI=gs://blankbits-forup-market-data`:

```bash
PROJECT_ID=blankbits ./apps/derived-market-data/deploy/gcp/setup_job.sh

# Smoke-test validation on 2024-06-13..2024-06-14
gcloud run jobs execute forup-derived-market-data-lite \
  --project=blankbits --billing-project=blankbits --region=us-east1 --tasks=1 \
  --args=validate,--start,2024-06-13,--end,2024-06-14 --wait --quiet
```

## Running Tests & Lint

```bash
cd apps/derived-market-data
.venv/bin/ruff check src tests
.venv/bin/pytest -v
```
