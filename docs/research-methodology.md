# Research & Backtesting Methodology

This document captures the locked-in statistical rigor, simulated execution, benchmark, cross-validation, and experiment-tracking decisions for `forup`, implemented in `apps/backtest-engine`.

## 1. Strict `2025` Single-Use OOS Lockbox

- **Research / CV dataset:** `2021–2024` only (1,004 trading days).
- **`2025` holdout:** Must **never** be read, inspected, summarized, audited, or tuned on during development or research.
- **Code enforcement:** Default date ceiling in the backtesting engine must be `<= 2024-12-31`. Evaluating `2025` requires an explicit, guarded, audited unlock flag for a single-use final test.

## 2. Terminology & 4-Layer Scope Split

- **Window naming:** Always use `td` for trading-day windows (`1td`, `5td`, `20td`, `60td`) and `s` for intraday seconds (`10s`, `60s`, `300s`).
- **Execution naming:** Use `quote-based NBBO execution` and `sub-second raw tick replay` (avoid ad-hoc shorthand).

| Responsibility | Layer |
| :--- | :--- |
| Causal (`<= bucket_end_ts`) 1s bars (`trades_1s`), daily rollups (`rth_daily_summary`, `tod_10s_daily`), `ew_sp500_1s` benchmark, PIT split-adjusted `session_levels` | Foundational Derived Market Data (`apps/derived-market-data`) |
| Modular, versioned signal detectors: `signals/level_touches/v=1` (with `approach_side` incl. `gapped_beyond` and lossless on-demand TOD scoring), `features/level_touches_nbbo/v=1` | Signals / Candidate Generation (`apps/signals`) |
| Strategy protocol, quote-based NBBO execution & quote hygiene filters, tape-correction sensitivity audit, 3 side-by-side return views, long/short & equal-weighted-by-day slices, CPCV + chronological walk-forward, PBO/DSR/SPA/Romano-Wolf, immutable run ledger, `2025` lockbox | Backtesting & Validation Engine (`apps/backtest-engine`) |
| Declarative entry rules (v1) / optional ML meta-labeling (v2), session time filters (e.g., `09:30–09:35 ET`), `gapped_beyond` policy, same-symbol re-trigger policy, exit criteria, directionality, sizing, concurrency limits/ranking | Strategy Definitions (future separate app/modules) |

## 3. Simulated Execution (v1) & Quote Hygiene

- **Model (v1): Quote-based NBBO execution**
  - On a signal at second `T`, simulate fills against the next NBBO quote snapshot at `T + 1s` from `massive/silver/us_stocks_sip/quotes_v1/` (buy at ask, sell/short at bid).
- **Mandatory quote hygiene filters (skip & log count/rate):**
  - Locked or crossed quote (`is_locked`, ask <= bid)
  - Stale quote (`quote_age > 15s`)
  - Wide spread (`spread_bps > 30 bps`)
- **Deferred v2 plugin hooks** (expose clean interfaces, do not hardcode in v1):
  - Sub-second raw `trades_v1` tick replay
  - L1 depth/size caps
  - Broker commissions & regulatory fees
  - Overnight borrow costs
  - SEC Rule 201 (Short Sale Restriction)

## 4. Tape-Correction Sensitivity Audit

Every backtest report must report headline metrics both:
1. **Including** rows with `has_later_corrected_trade = True`
2. **Excluding** rows with `has_later_corrected_trade = True`

## 5. Empirical `2021–2024` Audit Baseline (`2025` untouched)

Measured strictly on `2021–2024` (`signals/level_touches/v=1` + `features/level_touches_nbbo/v=1`):

- **Coverage:** 1,004 trading days, 603,970 candidate rows, 0.0% missing `mid_price`.
- **Tape corrections:** 815 rows (`0.135%`) have `has_later_corrected_trade = True`.
- **`approach_side` breakdown:** `from_below` 38.6%, `from_above` 36.8%, `gapped_beyond` 24.6%.
- **Unlocked NBBO `spread_bps` & `> 30 bps` skip rate:**
  - All events: `> 30 bps` = **30.85%**
  - Excl. `gapped_beyond`: `> 30 bps` = **18.43%**
  - Excl. `gapped_beyond` & first 5m (`sec_since_open > 300`): `> 30 bps` = **8.43%** (p50 = `7.23 bps`, p90 = `27.33 bps`, p95 = `38.84 bps`)

## 6. Three Side-by-Side Return Views (`ew_sp500_1s`)

Use `derived/benchmarks/ew_sp500_1s/v=1/` as the market benchmark (zero `SPY` dependency). Every backtest report displays three return views side by side:

1. **Raw Returns:** Unadjusted trade PnL, Sharpe, Sortino, Max Drawdown, win rate, profit factor, turnover.
2. **Constant-Mean Detrended (EBTA-style):** Subtract the in-fold mean drift of `ew_sp500_1s` matched to holding duration.
3. **Time-Matched Market Residual:** Subtract the contemporaneous `ew_sp500_1s` return over the exact holding interval `[entry_ts, exit_ts]` (signed appropriately for longs and shorts).

Additional required slices:
- **Longs and shorts reported separately** (plus combined when applicable).
- **Equal-weighted-by-day safety view** alongside trade-level / capital-weighted aggregation to prevent volatility-cluster days from dominating metrics.

## 7. Multiple-Testing Control & Experiment Ledger

- **Immutable append-only run ledger:** `gs://blankbits-forup-market-data/experiments/_ledger/`
  - Record every backtest run: git SHA, config hash, strategy ID, date range, CV plan, headline metrics across all 3 return views, and cumulative trial count `M`.
- **Overfitting & multiple-testing statistics:**
  - **PBO** (Probability of Backtest Overfitting) across CPCV paths.
  - **DSR** (Deflated Sharpe Ratio) using effective trial count calibrated from the ledger.
  - **Hansen SPA** (Superior Predictive Ability) and **Romano-Wolf** stepdown p-values when comparing candidate rule sets.

## 8. Cross-Validation: Chronological Walk-Forward + Generalized CPCV

Support both **Chronological Walk-Forward** and **Combinatorial Purged Cross-Validation (CPCV)**.

For CPCV, derive `(N, k)` dynamically from dataset length (`total_td`), maximum indicator lookback (`max_lookback_td`), and maximum holding period (`max_holding_td`, `0` for intraday-only exits) via the canonical implementation in [`apps/backtest-engine/src/backtest_engine/cv.py`](../apps/backtest-engine/src/backtest_engine/cv.py) (`CPCVPlan`, `select_cpcv_params`):

- **Search bounds:** `N ∈ [4, 16]` (`MIN_CPCV_BLOCKS`, `MAX_CPCV_BLOCKS`), `k ∈ [2, N - 2]`.
- **Mode defaults `(max_splits, min_train_frac)`:**
  - `rules`: `(150, 0.55)`
  - `ml`: `(50, 0.62)`
- **Purge & embargo seams:** `left_purge_td = max(0, max_holding_td)` (`0` for intraday-only exits), `right_embargo_td = max(max_lookback_td, vol_embargo_floor_td, left_purge_td)` with `vol_embargo_floor_td = 5`, and `seam_loss = right_embargo_td + left_purge_td`.
- **Feasibility constraints:**
  - Split cap: `C(N, k) <= max_splits`
  - Block size & survival: `block_td = total_td / N >= max(min_block_td, seam_loss / (1 - min_block_survival))` (`min_block_td = 60`, `min_block_survival = 0.50`)
  - Worst-case training fraction across alternating boundaries: `((N - k) * block_td - min(k, N - k) * seam_loss) / total_td >= min_train_frac`
- **Selection & tie-break:** Maximize stitched OOS paths `C(N - 1, k - 1)`, then `round(train_frac, 4)`, then prefer larger blocks (smaller `N`).
- **Fallback:** Return `CPCVPlan.walk_forward(...)` (`chronological_walk_forward`) with the same `right_embargo_td` and `left_purge_td` when no `(N, k)` is feasible.

### CPCV Path Aggregation Policy (`apps/backtest-engine`)

CPCV evaluates every reconstructed non-overlapping OOS path (`0 .. C(N-1, k-1)-1`) independently rather than pooling overlapping split trades or restricting statistics to `path_id == 0`:

- **Headline metrics & audits:** Across-path medians (with IQR/min/max distributions in `stats_summary.cpcv_path_summary`) across all reconstructed paths.
- **Multiple-testing stats (DSR, Hansen SPA, Romano-Wolf):** Evaluated on every path matrix independently and summarized by across-path median plus `path_distribution.by_path`.
- **Artifacts:** `trades.parquet` tags each row with nullable `(path_id, split_id)`; `daily_returns.parquet` stores 1 across-path median row per `trading_date`; `cv_paths.parquet` stores per-path `(raw_ret, ebta_ret, residual_ret, raw_ew, ebta_ew, residual_ew, n_trades)`.

## 9. Initial Strategy-Layer Defaults (Not Engine-Hardcoded)

Keep these defaults inside strategy modules rather than the backtesting engine:

- **Signal generation:** Declarative entry rules (v1); optional ML meta-labeling (v2).
- **Exit horizons (v1):** Fixed time horizons of `1m`, `5m`, `20m`, `60m`, and `EOD` (`15:55 ET` regular sessions; `12:55 ET` early-close days).
- **`gapped_beyond` handling:** Exposed as a candidate feature for downstream filtering/modeling.
- **Position sizing:** `1 / avg_range_pct_20td` inverse-volatility sizing (baseline option).
