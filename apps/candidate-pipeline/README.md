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
    ├── baselines/session_levels/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── baselines/tod_volume_profiles/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── candidates/level_touches/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    ├── features/level_touches_nbbo/v=1/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet
    └── _meta/{stage}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json
```

## Key Design Decisions

- **Naming:** `td` for trading-day lookbacks (`1td`, `5td`, `20td`, `60td`), `s` for intraday second windows (`10s`, `60s`, `300s`).
- **Scope boundary:** Strictly causal (`<= signal_ts_ns`). Forward returns / `labels/` live in a separate downstream modeling step.
- **Hybrid `trades_1s` correction replay & daily rollups:**
  - Primary OHLCV (`open`, `high`, `low`, `close`, `volume`, `vwap`) performs true real-time tape replay: keeps `correction IN (0, 7, 8)`, restores `correction = 1`'s original real-time print from its paired `correction = 12` row, and drops late administrative records (`10, 11, 12`). Used for current-session candidate detection so backtests have zero intraday look-ahead.
  - Settled columns (`settled_high`, `settled_low`, `settled_close`, `settled_volume` from `correction IS NULL OR correction = 0`) feed prior-day `session_levels` and `tod_volume_profiles` via lightweight settled daily rollups (`rth_daily_summary` and `tod_10s_daily`) emitted alongside `trades_1s`, cutting baseline I/O by ~60x while keeping cancelled fat-finger prints out of multi-month levels.
  - `has_later_corrected_trade` is propagated onto triggered candidates for sensitivity auditing.
- **Uniform 10s TOD volume profiles:** `bin_end_s = 10, 20, ..., 23400` across prior `5td`/`20td`/`60td` full-session trading days (excluding early closes), computed in `float64` and persisted as `float32` (`FLOAT`) with linear mean, `ln(1+V)` Gaussian mean/std, and `ln(1+V)` robust median/`1.4826*MAD` plus local-neighborhood pooling on `v10s` (clipped at the opening auction bin `bin_end_s = 10`).
- **Structural touches decoupled from volume cutoffs:** Collapses simultaneous multi-window touches at the same `(composite_figi, bucket_end_ts, level_side)` into one canonical row (`levels_touched`, `max_window_td`, `approach_side` in `{from_below, from_above, gapped_beyond}`), attaching dense clock-second `RANGE` rolling volumes, TOD-matched z-scores, and same-session local burst z-scores.

## Quickstart

```bash
cd apps/candidate-pipeline
uv venv .venv && source .venv/bin/activate
uv pip install -e ".[gcs,dev]"

# Stage-by-stage execution (idempotent & Cloud Run Job shardable)
candidate-pipeline build-bars --start 2025-01-02 --end 2025-01-31 --include-warmup
candidate-pipeline build-baselines --start 2025-01-02 --end 2025-01-31
candidate-pipeline detect-candidates --start 2025-01-02 --end 2025-01-31
candidate-pipeline enrich-features --start 2025-01-02 --end 2025-01-31

# Or end-to-end orchestrated run
candidate-pipeline run --start 2025-01-02 --end 2025-01-31 --stages bars,baselines,candidates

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
