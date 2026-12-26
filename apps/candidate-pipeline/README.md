# Candidate Pipeline (`apps/candidate-pipeline`)

Strictly causal, 1-second candidate trading opportunity pipeline for `forup`, backed by **DuckDB** and **ZSTD Parquet V2**.

Reads vendor-raw Massive Silver tick tables (`massive/silver/us_stocks_sip/`) and canonical reference data (`refdata/silver/{universe_memberships,splits}.parquet`) strictly read-only, and materializes rebuildable, `composite_figi`-keyed research tables under `derived/`.

## Storage Layout

```text
<FORUP_STORAGE_URI>/
├── massive/                                                   # Read-only vendor data
│   └── silver/us_stocks_sip/{trades_v1,quotes_v1,...}/
├── refdata/                                                   # Read-only canonical refdata
│   └── silver/{universe_memberships,splits}.parquet
└── derived/                                                   # Owned by apps/candidate-pipeline
    ├── bars_1s/trades_1s/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── bars_1s/rth_daily_summary/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── bars_1s/tod_10s_daily/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── benchmarks/ew_sp500_1s/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── baselines/session_levels/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── baselines/tod_volume_profiles/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── candidates/level_touches/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── features/level_touches_nbbo/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    └── _meta/{stage}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json
```

## Key Design Decisions

- **Naming:** `td` for trading-day lookbacks (`1td`, `5td`, `20td`, `60td`), `s` for intraday second windows (`10s`, `60s`, `300s`).
- **Scope boundary:** Strictly causal (`<= signal_ts_ns`). Forward returns / `labels/` live in a separate downstream modeling step.
- **Hybrid `trades_1s` correction replay & lossless compact schema (v3):**
  - Primary OHLCV (`open`, `high`, `low`, `close`, `volume`, `dollar_volume`) performs true real-time tape replay in full `DOUBLE`/`BIGINT` precision: keeps `correction IN (0, 7, 8)`, restores `correction = 1`'s original real-time print from its paired `correction = 12` row, and drops late administrative records (`10, 11, 12`). Eliminates only redundant/duplicate columns (`vwap = dollar_volume / volume`, sparse `settled_*_override` populated only when `has_later_corrected_trade = true`, `stale_volume = total_volume - volume`, nanosecond-exact `UINTEGER` `first_sip_offset_ns`/`last_sip_offset_ns`) — ~40% smaller with 100% bit-for-bit losslessness.
  - Settled values (`correction IS NULL OR correction = 0`) feed lightweight daily rollups (`rth_daily_summary` ~19 KB/day and `tod_10s_daily` ~2.3 MB/day) emitted alongside `trades_1s`.
  - `has_later_corrected_trade` is propagated onto triggered candidates for sensitivity auditing.
- **Lossless on-demand uniform 10s TOD scoring:** `detect-candidates` computes exact `DOUBLE` (`float64`) `5td`/`20td`/`60td` TOD baselines (`v10s` with opening-auction-clipped local pooling, `v60s`, `v300s`, `vcum`, Gaussian mean/std and robust median/`1.4826*MAD`) on demand directly from `tod_10s_daily` via DuckDB sparse `ASOF LEFT JOIN` ONLY for touched `(composite_figi, bin_end_s)` points—eliminating ~212 GiB of materialized daily `tod_volume_profiles` while keeping `build-baselines --only tod_volume_profiles` available ad hoc.
- **Causal 1s `EW-SP500` benchmark (`derived/benchmarks/ew_sp500_1s/`):** Dense RTH 1-second equal-weight return series built strictly from point-in-time active `SP500` members in `trades_1s` (excluding warmup-only tickers), with zero backward backfill (each stock enters `active_constituents` at its first RTH price-eligible print with `0.0` return) and carry-forward on quiet seconds. Supports constant-mean detrending and time-matched residual evaluation downstream without requiring `SPY`.
- **Contiguous date-block sharding & worker rollup cache:** Cloud Run Job shards receive balanced contiguous date ranges and reuse a bounded `/tmp` rollup cache across consecutive dates (~98% fewer GCS reads on 60td lookbacks).
- **Structural touches decoupled from volume cutoffs:** Collapses simultaneous multi-window touches at the same `(composite_figi, bucket_end_ts, level_side)` into one canonical row (`levels_touched`, `max_window_td`, `approach_side` in `{from_below, from_above, gapped_beyond}`), attaching dense clock-second `RANGE` rolling volumes, TOD-matched z-scores, and same-session local burst z-scores.

## Quickstart

```bash
cd apps/candidate-pipeline
uv venv .venv && source .venv/bin/activate
uv pip install -e ".[gcs,dev]"

# Stage-by-stage execution (idempotent & Cloud Run Job shardable)
candidate-pipeline build-bars --start 2025-01-02 --end 2025-01-31 --include-warmup
candidate-pipeline build-benchmark --start 2025-01-02 --end 2025-01-31
candidate-pipeline build-baselines --start 2025-01-02 --end 2025-01-31
candidate-pipeline detect-candidates --start 2025-01-02 --end 2025-01-31
candidate-pipeline enrich-features --start 2025-01-02 --end 2025-01-31

# Or end-to-end orchestrated run
candidate-pipeline run --start 2025-01-02 --end 2025-01-31 --stages bars,benchmark,baselines,candidates

# Inspect receipts & validate invariants
candidate-pipeline status
candidate-pipeline validate --start 2025-01-02 --end 2025-01-31
```

## Cloud Run Job Deployment (`blankbits`, `us-east1`)

```bash
PROJECT_ID=blankbits ./apps/candidate-pipeline/deploy/gcp/setup_job.sh
```

## Running Tests & Lint

```bash
cd apps/candidate-pipeline
.venv/bin/ruff check src tests
.venv/bin/pytest -v
```
