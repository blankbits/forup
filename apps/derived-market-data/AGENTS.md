# `derived-market-data` Local Guide

Owns the 5 strategy-agnostic foundational derived datasets under `derived/`:
- `bars/trades_1s/v=3/` (`derived.bars.trades_1s`)
- `rollups/rth_daily_summary/v=1/` (`derived.rollups.rth_daily_summary`)
- `rollups/tod_10s_daily/v=1/` (`derived.rollups.tod_10s_daily`)
- `benchmarks/ew_sp500_1s/v=1/` (`derived.benchmarks.ew_sp500_1s`)
- `baselines/session_levels/v=1/` (`derived.baselines.session_levels`)

- **Module map:** `bars.py` (`trades_1s` + daily rollups), `benchmarks.py` (`ew_sp500_1s`), `baselines.py` (`session_levels`), `config.py`, `pipeline.py` (orchestrator/sharding), `validate.py` (5-table QA), `cli.py`. (Calendar lives in `forup_lake.calendar`; on-demand TOD scoring lives in `apps/signals`.)
- **Invariants:** Reuse `packages/forup-lake` directly (no local `storage.py`/`manifest.py`/`universe.py` wrappers); configure DuckDB via `configure_duckdb` (`memory_limit`, `threads`, `temp_directory`, `preserve_insertion_order=false`), call `prune_staging_cache()`, include every upstream dependency in `StageReceipt.input_fingerprints`, and call `verify_local_parquet()` before GCS upload. Strictly causal (`<= bucket_end_ts`, prior `d < trading_date`); strict NYSE `td_offset <= W` windows with `min_effective_days(W)` (never stretch past `T - W` on early closes or halts); read `massive/` and `refdata/` read-only; TOD baselines are scored on demand in `apps/signals`; research/validation uses `2021–2024` only (never touch `2025` Parquet).
- **Verify:**
  ```bash
  uv sync --frozen --package forup-derived-market-data --extra dev
  ../../.venv/bin/ruff check src tests && ../../.venv/bin/pytest -v tests
  ```
- **Deploy:** `PROJECT_ID=blankbits ./deploy/gcp/setup_job.sh` (Cloud Run Jobs `forup-derived-market-data` 8 vCPU/16Gi and `forup-derived-market-data-lite` 4 vCPU/8Gi in `blankbits`/`us-east1`).
