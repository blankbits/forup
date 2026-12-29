# Backtest Engine (`apps/backtest-engine`)

Strategy-agnostic **Backtesting & Statistical Validation Engine** for `forup`, plus a minimal read-only, scale-to-zero **Experiment Ledger Web UX** (`https://forup-be.cloud.run`).

## 4-Layer Scope Boundary

1. **Foundational Data (`apps/derived-market-data`, read-only):** Strictly causal (`<= bucket_end_ts`) `derived/bars/trades_1s/`, `derived/rollups/`, and `derived/benchmarks/ew_sp500_1s/`, plus `massive/silver/us_stocks_sip/quotes_v1/`.
2. **Signals / Candidate Generation (`apps/signals`, read-only):** Strictly causal (`<= signal_ts_ns`) `signals/level_touches/v=1/` and `signals/features/level_touches_nbbo/v=1/`.
3. **Backtesting & Validation Engine (`apps/backtest-engine` — this app):** Strategy protocol, RTH-only `T + 1s` NBBO execution simulator, 3-view `ew_sp500_1s` benchmarking, tape-correction sensitivity audit, generalized CPCV + chronological walk-forward splitters, multiple-testing statistics (PBO, DSR, Hansen SPA, Romano-Wolf), append-only immutable experiment ledger, hard single-use `2025` OOS lockbox, and read-only Ledger Web UX.
4. **Strategy Definitions (external modules):** Declarative rules, time-of-day filters (e.g., skipping `09:30–09:35 ET`), `gapped_beyond` policies, exit choices, directionality, position sizing, risk controls, and portfolio/concurrency limits. Zero production strategies live in this package (only synthetic test stubs in `tests/stubs.py`).

## Key Design Decisions

- **Hard Single-Use `2025` OOS Lockbox:** Default research/CV ceiling is `2024-12-31` enforced inside `MarketDataLoader` (`LockboxViolationError`). Accessing any date `>= 2025-01-01` requires `LockboxAuthorization.authorize(reason=...)` with `FORUP_ALLOW_OOS_LOCKBOX_2025=I_UNDERSTAND_SINGLE_USE` and records an immutable audit entry in `experiments/_ledger/lockbox_2025/{run_id}.json` *before* reading any `2025` partition. Re-running the same `family_id` is blocked unless `allow_reuse=True` is passed explicitly.
- **RTH-Only Quote-Based NBBO Execution (`v1`):**
  - Entry simulates against the prevailing **RTH-only** (`bucket_end_ts >= rth_open_ts_ns`) NBBO snapshot at `T + 1s` (long buys ask, short sells bid). Pre-market quotes are excluded so signals near `09:30 ET` never fill on stale pre-market quotes (`entry_no_rth_quote`).
  - Entry hygiene skips & counts: `entry_locked_crossed`, `entry_stale_quote` (`> 15s`), `entry_wide_spread` (`> 30 bps`), `entry_no_rth_quote`, `entry_after_exit_cutoff`.
  - Exit never silently drops an entered trade: if locked/crossed or missing at `exit_target_ts_ns`, rolls forward to the earliest clean RTH quote up to `rth_close_ts_ns` (`exit_rolled_forward_quote`), or falls back to the last RTH `trades_1s` close (`exit_fallback_trades_1s`). Stale/wide exit quotes are filled and flagged.
  - Typed `ExecutionHooks` (`tick_replay_hook`, `depth_cap_hook`, `fee_hook`, `borrow_cost_hook`, `ssr_hook`) are ready for v2.
- **Strict Backtesting Scope:** Position sizing, risk controls, and portfolio/concurrency limits belong exclusively to external Layer 3 strategies. The engine has no risk/sizing subsystem and accepts optional per-intent `weight` as a plain input for trade-weighted aggregation.
- **3-View Returns & Slices (Zero `SPY` Dependency):** Every report computes `raw`, `ebta_detrended` (in-fold `ew_sp500_1s` drift matched to holding duration), and `market_residual` (contemporaneous `ew_sp500_1s` return over `[entry_sec, exit_sec]`), across `combined`/`long`/`short`, `trade_weighted` and `equal_weight_by_day`, and `all_rows` vs `excl_corrected` (`has_later_corrected_trade = False`).
- **Terminology:** `"td"` for trading-day windows (`1td`, `5td`, `20td`, `60td`), `"s"` for intraday seconds (`10s`, `60s`, `300s`).
- **Per-Path CPCV Evaluation (Option A):** CPCV simulates each test block independently and reconstructs every non-overlapping OOS path (`0 .. C(N-1, k-1)-1`). Headline metrics, tape-correction audits, skip/anomaly counts, DSR, Hansen SPA, and Romano-Wolf run **per path** and are reported as across-path medians with IQR/min/max distributions (`stats_summary.cpcv_path_summary` and `*.path_distribution`). Single-path scale is preserved (`daily_returns.parquet` has 1 row per `trading_date`).
- **Immutable Experiment Ledger:** Uses `os.O_EXCL` locally and GCS `if_generation_match=0` under `experiments/_ledger/runs/{YYYY}/{MM}/{run_id}.json`, storing `trades.parquet` (tagged with nullable `path_id`/`split_id`), `daily_returns.parquet`, optional `cv_paths.parquet` (with `raw_ret`/`ebta_ret`/`residual_ret`, `raw_ew`/`ebta_ew`/`residual_ew`, and `n_trades`), and `report.json` under `experiments/runs/{run_id}/`.

## Quickstart

```bash
uv sync --frozen --package forup-backtest-engine --extra gcs --extra dev
source .venv/bin/activate

# Plan optimal leak-free CPCV (N, k)
backtest-engine plan-cv --total-td 1004 --max-lookback-td 60 --mode rules

# Validate storage & 2025 lockbox ceiling
backtest-engine validate --start 2024-01-02 --end 2024-12-31

# Inspect immutable ledger
backtest-engine ledger list
backtest-engine ledger lockbox

# Launch read-only scale-to-zero Ledger Web UX (http://127.0.0.1:8080)
backtest-engine serve --host 127.0.0.1 --port 8080
```

## Read-Only Ledger Web UX (`forup-be.cloud.run`)

- Pure Python stdlib `ThreadingHTTPServer`, `GET`/`HEAD` only (`405` on mutations), graceful `SIGTERM` shutdown.
- **Zero background polling** (`setInterval` absent) so Cloud Run scales immediately to zero.
- Matches the `forup` dark trading-desk visual tokens and double-chevron favicon from `apps/forup-hub`.
- Indexed on [`https://forup-hub.cloud.run`](https://forup-hub.cloud.run) via [`apps/forup-hub/src/forup_hub/apps.json`](../forup-hub/src/forup_hub/apps.json).

## Running Tests & Lint

```bash
cd apps/backtest-engine
../../.venv/bin/ruff check src tests
../../.venv/bin/pytest -v
node --check src/backtest_engine/static/app.js
```
