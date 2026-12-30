"""Multi-view, multi-slice backtest metrics and tape-correction sensitivity audit.

Every report includes:
- All 3 return views (`raw`, `ebta_detrended`, `market_residual`) side by side.
- Direction breakdown (`combined`, `long`, `short`).
- Dual daily aggregation:
  - `trade_weighted`: daily weight-sum divided by average active-day weight
    `sum(w_i * r_i) / (total_weight / n_active_days)` over `eval_dates`.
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

    eval_date_set = set(eval_dates)
    by_day: dict[dt.date, list[EvaluatedTrade]] = defaultdict(list)
    for t in _filter_by_side(trades, side_filter):
        if t.fill.trading_date in eval_date_set:
            by_day[t.fill.trading_date].append(t)

    series = np.zeros(len(eval_dates), dtype=np.float64)
    if aggregation == "equal_weight_by_day":
        for idx, day in enumerate(eval_dates):
            day_trades = by_day.get(day)
            if not day_trades:
                continue
            series[idx] = float(np.mean([t.return_for_view(view) for t in day_trades]))
    else:
        total_weight = sum(abs(float(t.fill.weight)) for ts in by_day.values() for t in ts)
        n_active = len(by_day)
        avg_daily_weight = (
            (total_weight / n_active) if (total_weight > 0.0 and n_active > 0) else 0.0
        )
        for idx, day in enumerate(eval_dates):
            day_trades = by_day.get(day)
            if not day_trades or avg_daily_weight <= 0.0:
                continue
            weights = np.array(
                [abs(float(t.fill.weight)) for t in day_trades],
                dtype=np.float64,
            )
            rets = np.array([t.return_for_view(view) for t in day_trades], dtype=np.float64)
            series[idx] = float(np.dot(weights, rets) / avg_daily_weight)
    return series


def _equity_curve(daily_returns: np.ndarray) -> np.ndarray:
    """Compute compounded equity curve floored at `0.0` (absorbs total wipeout)."""
    if len(daily_returns) == 0:
        return np.zeros(0, dtype=np.float64)
    eq = np.empty(len(daily_returns), dtype=np.float64)
    cur = 1.0
    for i, r in enumerate(daily_returns):
        if cur <= 0.0:
            cur = 0.0
        else:
            cur = max(0.0, cur * (1.0 + float(r)))
        eq[i] = cur
    return eq


def _max_drawdown(daily_returns: np.ndarray) -> float:
    if len(daily_returns) == 0:
        return 0.0
    equity = _equity_curve(daily_returns)
    peak = np.maximum.accumulate(np.concatenate(([1.0], equity)))[1:]
    drawdowns = np.where(peak > 0.0, (equity / peak) - 1.0, 0.0)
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
    eval_date_set = set(eval_dates)
    subset = [
        t for t in _filter_by_side(trades, side_filter) if t.fill.trading_date in eval_date_set
    ]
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

    total_ret = float(_equity_curve(daily)[-1] - 1.0) if len(daily) > 0 else 0.0
    mean_bps = float(np.mean(trade_bps))
    median_bps = float(np.median(trade_bps))
    std_bps = float(np.std(trade_bps, ddof=1)) if len(trade_bps) > 1 else 0.0

    sharpe: float | None = None
    sortino: float | None = None
    if len(daily) >= 2:
        d_mean = float(np.mean(daily))
        d_std = float(np.std(daily, ddof=1))
        if float(np.ptp(daily)) > 0.0 and d_std > 1e-12 * max(1.0, abs(d_mean)):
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
    residual_trades: Sequence[EvaluatedTrade] | None = None,
) -> ThreeViewMetrics:
    res_pool = trades if residual_trades is None else residual_trades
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
            res_pool,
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
    residual_trades: Sequence[EvaluatedTrade] | None = None,
) -> DirectionBreakdown:
    return DirectionBreakdown(
        combined=_compute_three_views(
            trades,
            eval_dates,
            aggregation=aggregation,
            side_filter=None,
            residual_trades=residual_trades,
        ),
        long=_compute_three_views(
            trades,
            eval_dates,
            aggregation=aggregation,
            side_filter=1,
            residual_trades=residual_trades,
        ),
        short=_compute_three_views(
            trades,
            eval_dates,
            aggregation=aggregation,
            side_filter=-1,
            residual_trades=residual_trades,
        ),
    )


def compute_aggregation_report(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
    *,
    residual_trades: Sequence[EvaluatedTrade] | None = None,
) -> AggregationReport:
    return AggregationReport(
        trade_weighted=_compute_direction_breakdown(
            trades, eval_dates, aggregation="trade_weighted", residual_trades=residual_trades
        ),
        equal_weight_by_day=_compute_direction_breakdown(
            trades, eval_dates, aggregation="equal_weight_by_day", residual_trades=residual_trades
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
    eval_date_set = set(eval_dates)
    in_eval = [t for t in trades if t.fill.trading_date in eval_date_set]
    all_report = compute_aggregation_report(in_eval, eval_dates)
    clean_trade_rows = [t for t in in_eval if not t.fill.has_later_corrected_trade]
    clean_residual_rows = [t for t in clean_trade_rows if not t.bench_has_anomaly]
    excl_report = compute_aggregation_report(
        clean_trade_rows, eval_dates, residual_trades=clean_residual_rows
    )
    n_total = len(in_eval)
    n_corr = n_total - len(clean_trade_rows)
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


def summarize_distribution(values: Sequence[float | int | None]) -> dict[str, float | int | None]:
    """Summarize finite numeric values across CPCV paths (median, IQR, min/max, mean/std)."""
    clean = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    if not clean:
        return {
            "n": 0,
            "median": None,
            "q25": None,
            "q75": None,
            "iqr": None,
            "min": None,
            "max": None,
            "mean": None,
            "std": None,
        }
    arr = np.asarray(clean, dtype=np.float64)
    q25, med, q75 = (float(x) for x in np.percentile(arr, [25.0, 50.0, 75.0]))
    std = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
    return {
        "n": int(len(arr)),
        "median": med,
        "q25": q25,
        "q75": q75,
        "iqr": q75 - q25,
        "min": float(np.min(arr)),
        "max": float(np.max(arr)),
        "mean": float(np.mean(arr)),
        "std": std,
    }


def _median_optional(values: Sequence[float | None]) -> float | None:
    clean = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    if not clean:
        return None
    return float(np.median(np.asarray(clean, dtype=np.float64)))


def _median_int(values: Sequence[int]) -> int:
    if not values:
        return 0
    return int(round(float(np.median(np.asarray(values, dtype=np.float64)))))


def _aggregate_metric_bundles(bundles: Sequence[MetricBundle]) -> MetricBundle:
    return MetricBundle(
        n_trades=_median_int([b.n_trades for b in bundles]),
        n_days_total=bundles[0].n_days_total,
        n_days_active=_median_int([b.n_days_active for b in bundles]),
        total_return=float(np.median([b.total_return for b in bundles])),
        mean_trade_bps=_median_optional([b.mean_trade_bps for b in bundles]),
        median_trade_bps=_median_optional([b.median_trade_bps for b in bundles]),
        std_trade_bps=_median_optional([b.std_trade_bps for b in bundles]),
        sharpe_annualized=_median_optional([b.sharpe_annualized for b in bundles]),
        sortino_annualized=_median_optional([b.sortino_annualized for b in bundles]),
        max_drawdown=float(np.median([b.max_drawdown for b in bundles])),
        win_rate=_median_optional([b.win_rate for b in bundles]),
        profit_factor=_median_optional([b.profit_factor for b in bundles]),
        turnover_per_day=float(np.median([b.turnover_per_day for b in bundles])),
    )


def _aggregate_three_views(views: Sequence[ThreeViewMetrics]) -> ThreeViewMetrics:
    return ThreeViewMetrics(
        raw=_aggregate_metric_bundles([v.raw for v in views]),
        ebta_detrended=_aggregate_metric_bundles([v.ebta_detrended for v in views]),
        market_residual=_aggregate_metric_bundles([v.market_residual for v in views]),
    )


def _aggregate_direction_breakdowns(
    breakdowns: Sequence[DirectionBreakdown],
) -> DirectionBreakdown:
    return DirectionBreakdown(
        combined=_aggregate_three_views([b.combined for b in breakdowns]),
        long=_aggregate_three_views([b.long for b in breakdowns]),
        short=_aggregate_three_views([b.short for b in breakdowns]),
    )


def _aggregate_aggregation_reports(reports: Sequence[AggregationReport]) -> AggregationReport:
    return AggregationReport(
        trade_weighted=_aggregate_direction_breakdowns([r.trade_weighted for r in reports]),
        equal_weight_by_day=_aggregate_direction_breakdowns(
            [r.equal_weight_by_day for r in reports]
        ),
    )


def aggregate_path_audits(audits: Sequence[TapeCorrectionAudit]) -> TapeCorrectionAudit:
    """Aggregate per-path `TapeCorrectionAudit` objects using across-path medians."""
    if not audits:
        raise ValueError("aggregate_path_audits requires at least one path audit")
    return TapeCorrectionAudit(
        all_rows=_aggregate_aggregation_reports([a.all_rows for a in audits]),
        excl_corrected=_aggregate_aggregation_reports([a.excl_corrected for a in audits]),
        corrected_trade_count=_median_int([a.corrected_trade_count for a in audits]),
        corrected_trade_frac=float(np.median([a.corrected_trade_frac for a in audits])),
        delta_sharpe_raw=_median_optional([a.delta_sharpe_raw for a in audits]),
        delta_sharpe_residual=_median_optional([a.delta_sharpe_residual for a in audits]),
        delta_mean_bps_raw=_median_optional([a.delta_mean_bps_raw for a in audits]),
        delta_mean_bps_residual=_median_optional([a.delta_mean_bps_residual for a in audits]),
    )


def summarize_cpcv_path_audits(audits: Sequence[TapeCorrectionAudit]) -> dict[str, Any]:
    """Return distribution summary and per-path metrics across all reconstructed CPCV paths."""
    if not audits:
        raise ValueError("summarize_cpcv_path_audits requires at least one path audit")

    tw_fields = (
        "sharpe_annualized",
        "total_return",
        "max_drawdown",
        "mean_trade_bps",
        "win_rate",
        "n_trades",
    )
    ew_fields = ("sharpe_annualized", "total_return", "max_drawdown")

    trade_weighted: dict[str, dict[str, dict[str, float | int | None]]] = {}
    for view in RETURN_VIEWS:
        bundles = [getattr(a.all_rows.trade_weighted.combined, view) for a in audits]
        trade_weighted[view] = {
            field_name: summarize_distribution([getattr(b, field_name) for b in bundles])
            for field_name in tw_fields
        }

    ew_res_bundles = [a.all_rows.equal_weight_by_day.combined.market_residual for a in audits]
    equal_weight_by_day = {
        "market_residual": {
            field_name: summarize_distribution([getattr(b, field_name) for b in ew_res_bundles])
            for field_name in ew_fields
        }
    }

    by_path: list[dict[str, Any]] = []
    for path_id, audit in enumerate(audits):
        tw = audit.all_rows.trade_weighted.combined
        ew_res = audit.all_rows.equal_weight_by_day.combined.market_residual
        by_path.append(
            {
                "path_id": path_id,
                "n_trades": tw.raw.n_trades,
                "n_days_active": tw.raw.n_days_active,
                "raw_sharpe": tw.raw.sharpe_annualized,
                "ebta_sharpe": tw.ebta_detrended.sharpe_annualized,
                "residual_sharpe": tw.market_residual.sharpe_annualized,
                "ew_residual_sharpe": ew_res.sharpe_annualized,
                "raw_total_return": tw.raw.total_return,
                "residual_total_return": tw.market_residual.total_return,
                "residual_max_drawdown": tw.market_residual.max_drawdown,
                "residual_mean_trade_bps": tw.market_residual.mean_trade_bps,
                "win_rate": tw.raw.win_rate,
                "corrected_trade_count": audit.corrected_trade_count,
            }
        )

    return sanitize_json(
        {
            "n_paths": len(audits),
            "aggregation": "cpcv_path_median",
            "trade_weighted": trade_weighted,
            "equal_weight_by_day": equal_weight_by_day,
            "by_path": by_path,
        }
    )
