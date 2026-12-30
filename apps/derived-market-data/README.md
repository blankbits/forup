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
- **Hybrid `trades_1s` dual-stream replay (v3) & companion rollups:** Primary OHLCV performs real-time tape replay (`correction IN (0, 1, 7, 8)`, restoring `correction = 1` originals from `correction = 12`; unmatched `correction = 1` rows yield `NULL` in live OHLCV instead of leaking settled values), excluding non-regular settlement conditions (`'7'`, `'20'`, `'29'`), stock-option legs (`'35'`), and stale FINRA TRF (`exchange = 4`, `sip_timestamp - participant_timestamp > 2s`) from price and timely volume. Settled rollups (`rth_daily_summary`) select official closing-auction prints (`cond IN ('8', '19')` within `[rth_open, rth_close + 900s]`) by largest auction size and fold post-close closing-auction volume/dollar-volume into `settled_rth_volume` / `settled_rth_dollar_volume` alongside explicit `settled_closing_auction_volume` / `settled_closing_auction_dollar_volume` columns; `tod_10s_daily` stays strictly continuous-RTH (`is_rth = true`).
- **Causal 1s `ew_sp500_1s` benchmark (v1):** Dense RTH 1-second **intraday buy-and-hold equal-weight basket** built strictly from active PIT `SP500` members in `trades_1s` (fixed shares `q_i = I_{s_i} / P_{i,s_i}` on first causal RTH print for zero delayed-open jump, zero bounce drift, zero Value-Line drag), with self-healing symmetric `[0.5x, 2.0x]` single-tick clamping against the last clean anchor price, odd-lot-inclusive `ew_dollar_volume_1s`, and additive `corrected_constituents`, `outlier_step_constituents`, and `max_constituent_abs_ret_1s` audit columns.
- **PIT split-adjusted strict-`td` `session_levels` (v1):** Uses an explicit NYSE `calendar_window (td_offset <= W)` strictly over `[T - W, T - 1]` with `min_effective_days(W)` (`1, 4, 18, 54`). Early closes are included for price levels, diffusively scaled by `sqrt(23400 / session_duration_s)` for `avg_range_pct_20td`, and censored inside `[T - W, T - 1]` for full-session volume stats without stretching past `T - W`. Emits additive `calendar_td_available` and `vol_sample_days_{w}td` audit columns. (On-demand `10s` TOD volume baseline scoring lives exclusively in `apps/signals`.)
- **Receipt invalidation:** Bumped `stage_config_hash()` payloads (`hybrid_live_and_settled_v6`, `strict_calendar_td_v2`, `intraday_buy_and_hold_v5`) so existing stale `_meta/{stage}/days/*.json` receipts auto-rebuild on backfill.
- **Strict `2025` lockbox discipline:** Examples, tests, and default validation runs use `2021–2024` dates only.

## Quickstart

```bash
uv sync --frozen --package forup-derived-market-data --extra gcs --extra dev
source .venv/bin/activate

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
../../.venv/bin/ruff check src tests
../../.venv/bin/pytest -v
```
