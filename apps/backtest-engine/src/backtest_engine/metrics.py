"""Multi-view, multi-slice backtest metrics and tape-correction sensitivity audit.

Every report includes:
- All 3 return views (`raw`, `ebta_detrended`, `market_residual`) side by side.
- Direction breakdown (`combined`, `long`, `short`).
- Dual daily aggregation:
  - `trade_weighted`: weight-normalized daily return `sum(w_i * r_i) / sum(|w_i|)` on active days.
  - `equal_weight_by_day`: simple unweighted mean across trades on each active day
    so high-volatility cluster days do not dominate headline statistics.
- Tape-correction sensitivity audit comparing `all_rows` vs `excl_corrected`
  (`has_later_corrected_trade == False`).
"""

from __future__ import annotations

import datetime as dt
import math
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import Any

import numpy as np

from backtest_engine.benchmarks import EvaluatedTrade

RETURN_VIEWS = ("raw", "ebta_detrended", "market_residual")
TRADING_DAYS_PER_YEAR = 252.0


def sanitize_json(obj: Any) -> Any:
    """Recursively replace non-finite floats (`NaN`, `Inf`) with `None` for strict JSON."""
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, (np.floating,)):
        val = float(obj)
        return val if math.isfinite(val) else None
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    if isinstance(obj, (dt.date, dt.datetime)):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {str(k): sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [sanitize_json(v) for v in obj]
    return obj


@dataclass(frozen=True)
class MetricBundle:
    n_trades: int
    n_days_total: int
    n_days_active: int
    total_return: float
    mean_trade_bps: float | None
    median_trade_bps: float | None
    std_trade_bps: float | None
    sharpe_annualized: float | None
    sortino_annualized: float | None
    max_drawdown: float
    win_rate: float | None
    profit_factor: float | None
    turnover_per_day: float


@dataclass(frozen=True)
class ThreeViewMetrics:
    raw: MetricBundle
    ebta_detrended: MetricBundle
    market_residual: MetricBundle


@dataclass(frozen=True)
class DirectionBreakdown:
    combined: ThreeViewMetrics
    long: ThreeViewMetrics
    short: ThreeViewMetrics


@dataclass(frozen=True)
class AggregationReport:
    trade_weighted: DirectionBreakdown
    equal_weight_by_day: DirectionBreakdown


@dataclass(frozen=True)
class TapeCorrectionAudit:
    all_rows: AggregationReport
    excl_corrected: AggregationReport
    corrected_trade_count: int
    corrected_trade_frac: float
    delta_sharpe_raw: float | None
    delta_sharpe_residual: float | None
    delta_mean_bps_raw: float | None
    delta_mean_bps_residual: float | None

    def to_dict(self) -> dict[str, Any]:
        return sanitize_json(asdict(self))


def _filter_by_side(
    trades: Sequence[EvaluatedTrade],
    side_filter: int | None,
) -> list[EvaluatedTrade]:
    if side_filter is None:
        return list(trades)
    return [t for t in trades if t.fill.side == side_filter]


def build_daily_return_series(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
    *,
    view: str,
    aggregation: str,
    side_filter: int | None = None,
) -> np.ndarray:
    """Return calendar-aligned daily returns over `eval_dates` (inactive days = `0.0`)."""
    if aggregation not in ("trade_weighted", "equal_weight_by_day"):
        raise ValueError(f"Unknown aggregation mode: {aggregation!r}")
    if not eval_dates:
        return np.zeros(0, dtype=np.float64)

    by_day: dict[dt.date, list[EvaluatedTrade]] = defaultdict(list)
    for t in _filter_by_side(trades, side_filter):
        by_day[t.fill.trading_date].append(t)

    series = np.zeros(len(eval_dates), dtype=np.float64)
    for idx, day in enumerate(eval_dates):
        day_trades = by_day.get(day)
        if not day_trades:
            continue
        if aggregation == "equal_weight_by_day":
            series[idx] = float(np.mean([t.return_for_view(view) for t in day_trades]))
        else:
            weights = np.array(
                [abs(float(t.fill.weight)) for t in day_trades],
                dtype=np.float64,
            )
            rets = np.array([t.return_for_view(view) for t in day_trades], dtype=np.float64)
            w_sum = float(weights.sum())
            series[idx] = float(np.dot(weights, rets) / w_sum) if w_sum > 0.0 else 0.0
    return series


def _max_drawdown(daily_returns: np.ndarray) -> float:
    if len(daily_returns) == 0:
        return 0.0
    equity = np.cumprod(1.0 + daily_returns)
    peak = np.maximum.accumulate(np.concatenate(([1.0], equity)))[1:]
    drawdowns = (equity / peak) - 1.0
    return float(abs(min(0.0, float(drawdowns.min()))))


def compute_metric_bundle(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
    *,
    view: str,
    aggregation: str,
    side_filter: int | None = None,
) -> MetricBundle:
    """Compute a complete `MetricBundle` for one `(view, aggregation, side_filter)` slice."""
    subset = _filter_by_side(trades, side_filter)
    n_days_total = len(eval_dates)
    if not subset:
        return MetricBundle(
            n_trades=0,
            n_days_total=n_days_total,
            n_days_active=0,
            total_return=0.0,
            mean_trade_bps=None,
            median_trade_bps=None,
            std_trade_bps=None,
            sharpe_annualized=None,
            sortino_annualized=None,
            max_drawdown=0.0,
            win_rate=None,
            profit_factor=None,
            turnover_per_day=0.0,
        )

    trade_rets = np.array([t.return_for_view(view) for t in subset], dtype=np.float64)
    trade_bps = trade_rets * 10_000.0
    active_days = len({t.fill.trading_date for t in subset})
    daily = build_daily_return_series(
        subset, eval_dates, view=view, aggregation=aggregation, side_filter=None
    )

    total_ret = float(np.prod(1.0 + daily) - 1.0) if len(daily) > 0 else 0.0
    mean_bps = float(np.mean(trade_bps))
    median_bps = float(np.median(trade_bps))
    std_bps = float(np.std(trade_bps, ddof=1)) if len(trade_bps) > 1 else 0.0

    sharpe: float | None = None
    sortino: float | None = None
    if len(daily) >= 2:
        d_mean = float(np.mean(daily))
        d_std = float(np.std(daily, ddof=1))
        if d_std > 0.0:
            sharpe = math.sqrt(TRADING_DAYS_PER_YEAR) * (d_mean / d_std)
        downside = np.minimum(0.0, daily)
        dd_rms = math.sqrt(float(np.mean(downside * downside)))
        if dd_rms > 0.0:
            sortino = math.sqrt(TRADING_DAYS_PER_YEAR) * (d_mean / dd_rms)

    wins = trade_rets > 0.0
    win_rate = float(np.mean(wins))
    gross_win = float(trade_rets[wins].sum())
    gross_loss = float(abs(trade_rets[trade_rets < 0.0].sum()))
    profit_factor = (gross_win / gross_loss) if gross_loss > 0.0 else None

    turnover_per_day = float(len(subset)) / float(n_days_total) if n_days_total > 0 else 0.0

    return MetricBundle(
        n_trades=len(subset),
        n_days_total=n_days_total,
        n_days_active=active_days,
        total_return=total_ret,
        mean_trade_bps=mean_bps,
        median_trade_bps=median_bps,
        std_trade_bps=std_bps,
        sharpe_annualized=sharpe,
        sortino_annualized=sortino,
        max_drawdown=_max_drawdown(daily),
        win_rate=win_rate,
        profit_factor=profit_factor,
        turnover_per_day=turnover_per_day,
    )


def _compute_three_views(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
    *,
    aggregation: str,
    side_filter: int | None,
) -> ThreeViewMetrics:
    return ThreeViewMetrics(
        raw=compute_metric_bundle(
            trades, eval_dates, view="raw", aggregation=aggregation, side_filter=side_filter
        ),
        ebta_detrended=compute_metric_bundle(
            trades,
            eval_dates,
            view="ebta_detrended",
            aggregation=aggregation,
            side_filter=side_filter,
        ),
        market_residual=compute_metric_bundle(
            trades,
            eval_dates,
            view="market_residual",
            aggregation=aggregation,
            side_filter=side_filter,
        ),
    )


def _compute_direction_breakdown(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
    *,
    aggregation: str,
) -> DirectionBreakdown:
    return DirectionBreakdown(
        combined=_compute_three_views(
            trades, eval_dates, aggregation=aggregation, side_filter=None
        ),
        long=_compute_three_views(trades, eval_dates, aggregation=aggregation, side_filter=1),
        short=_compute_three_views(trades, eval_dates, aggregation=aggregation, side_filter=-1),
    )


def compute_aggregation_report(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
) -> AggregationReport:
    return AggregationReport(
        trade_weighted=_compute_direction_breakdown(
            trades, eval_dates, aggregation="trade_weighted"
        ),
        equal_weight_by_day=_compute_direction_breakdown(
            trades, eval_dates, aggregation="equal_weight_by_day"
        ),
    )


def _delta(a: float | None, b: float | None) -> float | None:
    if a is None or b is None:
        return None
    return a - b


def compute_tape_correction_audit(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
) -> TapeCorrectionAudit:
    """Compute complete multi-view metrics both including and excluding corrected prints."""
    all_report = compute_aggregation_report(trades, eval_dates)
    clean_trades = [t for t in trades if not t.fill.has_later_corrected_trade]
    excl_report = compute_aggregation_report(clean_trades, eval_dates)
    n_total = len(trades)
    n_corr = n_total - len(clean_trades)
    corr_frac = float(n_corr) / float(n_total) if n_total > 0 else 0.0

    all_tw = all_report.trade_weighted.combined
    excl_tw = excl_report.trade_weighted.combined

    return TapeCorrectionAudit(
        all_rows=all_report,
        excl_corrected=excl_report,
        corrected_trade_count=n_corr,
        corrected_trade_frac=corr_frac,
        delta_sharpe_raw=_delta(excl_tw.raw.sharpe_annualized, all_tw.raw.sharpe_annualized),
        delta_sharpe_residual=_delta(
            excl_tw.market_residual.sharpe_annualized, all_tw.market_residual.sharpe_annualized
        ),
        delta_mean_bps_raw=_delta(excl_tw.raw.mean_trade_bps, all_tw.raw.mean_trade_bps),
        delta_mean_bps_residual=_delta(
            excl_tw.market_residual.mean_trade_bps, all_tw.market_residual.mean_trade_bps
        ),
    )
