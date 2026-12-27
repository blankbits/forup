# Research & Backtesting Methodology

This document captures the locked-in statistical rigor, simulated execution, benchmark, cross-validation, and experiment-tracking decisions for `forup`. The future strategy-agnostic backtesting app must implement these rules.

## 1. Strict `2025` Single-Use OOS Lockbox

- **Research / CV dataset:** `2021–2024` only (1,004 trading days).
- **`2025` holdout:** Must **never** be read, inspected, summarized, audited, or tuned on during development or research.
- **Code enforcement:** Default date ceiling in the backtesting engine must be `<= 2024-12-31`. Evaluating `2025` requires an explicit, guarded, audited unlock flag for a single-use final test.

## 2. Terminology & 3-Layer Scope Split

- **Window naming:** Always use `td` for trading-day windows (`1td`, `5td`, `20td`, `60td`) and `s` for intraday seconds (`10s`, `60s`, `300s`).
- **Execution naming:** Use `quote-based NBBO execution` and `sub-second raw tick replay` (avoid ad-hoc shorthand).

| Responsibility | Layer |
| :--- | :--- |
| Causal (`<= signal_ts_ns`) 1s bars, `ew_sp500_1s` benchmark, PIT baselines, `level_touches/v=1` (with `approach_side` incl. `gapped_beyond`), `level_touches_nbbo/v=1` | Candidate Generation (`apps/candidate-pipeline`) |
| Strategy protocol, quote-based NBBO execution & quote hygiene filters, tape-correction sensitivity audit, 3 side-by-side return views, long/short & equal-weighted-by-day slices, CPCV + chronological walk-forward, PBO/DSR/SPA/Romano-Wolf, immutable run ledger, `2025` lockbox | Backtesting & Validation Engine (future app) |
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

Measured strictly on `2021–2024` (`level_touches/v=1` + `level_touches_nbbo/v=1`):

- **Coverage:** 1,004 trading days, 603,970 candidate rows, 0.0% missing `mid_price`.
- **Tape corrections:** 815 rows (`0.135%`) have `has_later_corrected_trade = True`.
- **`approach_side` breakdown:** `from_below` 38.6%, `from_above` 36.8%, `gapped_beyond` 24.6%.
- **Unlocked NBBO `spread_bps` & `> 30 bps` skip rate:**
  - All events: `> 30 bps` = **30.85%**
  - Excl. `gapped_beyond`: `> 30 bps` = **18.43%**
  - Excl. `gapped_beyond` & first 5m (`sec_since_open > 300`): `> 30 bps` = **8.43%** (p50 = `7.23 bps`, p90 = `27.33 bps`, p95 = `38.84 bps`)

## 6. Three Side-by-Side Return Views (`ew_sp500_1s`)

Use `derived/benchmarks/ew_sp500_1s/` as the market benchmark (zero `SPY` dependency). Every backtest report displays three return views side by side:

1. **Raw Returns:** Unadjusted trade PnL, Sharpe, Sortino, Max Drawdown, win rate, profit factor, turnover.
2. **Constant-Mean Detrended (EBTA-style):** Subtract the in-fold mean drift of `ew_sp500_1s` matched to holding duration.
3. **Time-Matched Market Residual:** Subtract the contemporaneous `ew_sp500_1s` return over the exact holding interval `[entry_ts, exit_ts]` (signed appropriately for longs and shorts).

Additional required slices:
- **Longs and shorts reported separately** (plus combined when applicable).
- **Equal-weighted-by-day safety view** alongside trade-level / capital-weighted aggregation to prevent volatility-cluster days from dominating metrics.

## 7. Multiple-Testing Control & Experiment Ledger

- **Immutable append-only run ledger:** `gs://blankbits-forup-market-data/derived/experiments/_ledger/`
  - Record every backtest run: git SHA, config hash, strategy ID, date range, CV plan, headline metrics across all 3 return views, and cumulative trial count `M`.
- **Overfitting & multiple-testing statistics:**
  - **PBO** (Probability of Backtest Overfitting) across CPCV paths.
  - **DSR** (Deflated Sharpe Ratio) using effective trial count calibrated from the ledger.
  - **Hansen SPA** (Superior Predictive Ability) and **Romano-Wolf** stepdown p-values when comparing candidate rule sets.

## 8. Cross-Validation: Chronological Walk-Forward + Generalized CPCV

Support both **Chronological Walk-Forward** and **Combinatorial Purged Cross-Validation (CPCV)**.

For CPCV, derive `(N, k)` dynamically from dataset length (`total_td`), maximum indicator lookback (`max_lookback_td`), and maximum holding period (`max_holding_td`, `0` for intraday-only exits) using the reference implementation below:

```python
from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class CPCVPlan:
    method: str  # "cpcv" | "chronological_walk_forward"
    n_blocks: int | None
    k_test: int | None
    right_embargo_td: int
    left_purge_td: int
    block_td: float | None
    splits: int | None
    oos_paths: int | None
    min_train_td: float | None
    min_train_frac: float | None
    block_survival: float | None
    reason: str


def select_cpcv_params(
    total_td: int,
    max_lookback_td: int,
    *,
    max_holding_td: int = 0,
    mode: str = "rules",  # "rules" | "ml"
    min_block_td: int = 60,
    min_block_survival: float = 0.50,
    vol_embargo_floor_td: int = 5,
    max_splits: int | None = None,
    min_train_frac: float | None = None,
) -> CPCVPlan:
    """Select optimal leak-free CPCV (N, k) for arbitrary dataset length and lookback."""
    if total_td <= 0:
        raise ValueError("total_td must be positive")

    embargo = max(int(max_lookback_td), int(vol_embargo_floor_td))
    purge = max(0, int(max_holding_td))
    seam_loss = embargo + purge

    s_cap = max_splits if max_splits is not None else (150 if mode == "rules" else 50)
    f_min = min_train_frac if min_train_frac is not None else (0.55 if mode == "rules" else 0.62)

    eff_min_block = max(float(min_block_td), seam_loss / (1.0 - min_block_survival))
    max_n = min(16, int(total_td // eff_min_block))

    best: tuple[int, float, int, CPCVPlan] | None = None
    for n in range(4, max_n + 1):
        block = total_td / n
        survival = 1.0 - (seam_loss / block)
        if survival < min_block_survival:
            continue
        for k in range(2, n - 1):
            splits = math.comb(n, k)
            if splits > s_cap:
                continue
            max_seams = min(k, n - k)
            min_train = (n - k) * block - max_seams * seam_loss
            train_frac = min_train / total_td
            if train_frac < f_min:
                continue
            paths = math.comb(n - 1, k - 1)
            plan = CPCVPlan(
                method="cpcv",
                n_blocks=n,
                k_test=k,
                right_embargo_td=embargo,
                left_purge_td=purge,
                block_td=round(block, 1),
                splits=splits,
                oos_paths=paths,
                min_train_td=round(min_train, 1),
                min_train_frac=round(train_frac, 3),
                block_survival=round(survival, 3),
                reason="feasible_max_paths",
            )
            key = (paths, round(train_frac, 4), -n)
            if best is None or key > best[:3]:
                best = (*key, plan)

    if best is not None:
        return best[3]

    return CPCVPlan(
        method="chronological_walk_forward",
        n_blocks=None,
        k_test=None,
        right_embargo_td=embargo,
        left_purge_td=purge,
        block_td=None,
        splits=None,
        oos_paths=None,
        min_train_td=None,
        min_train_frac=None,
        block_survival=None,
        reason=(
            f"No CPCV (N, k) keeps >= {f_min:.0%} training and >= {min_block_survival:.0%} "
            f"block survival for total_td={total_td}, embargo+purge={seam_loss}td"
        ),
    )
```

## 9. Initial Strategy-Layer Defaults (Not Engine-Hardcoded)

Keep these defaults inside strategy modules rather than the backtesting engine:

- **Signal generation:** Declarative entry rules (v1); optional ML meta-labeling (v2).
- **Exit horizons (v1):** Fixed time horizons of `1m`, `5m`, `20m`, `60m`, and `EOD` (`15:55 ET` regular sessions; `12:55 ET` early-close days).
- **`gapped_beyond` handling:** Exposed as a candidate feature for downstream filtering/modeling.
- **Position sizing:** `1 / atr_20td` inverse-volatility sizing (baseline option).
