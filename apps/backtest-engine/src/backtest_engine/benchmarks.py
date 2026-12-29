"""Benchmark return computation and 3-view detrending using `ew_sp500_1s`.

Every executed trade is evaluated under all three return views side by side:
1. `raw`: unadjusted trade return (net of v2 fee/borrow hooks when configured).
2. `ebta_detrended`: subtract the strictly in-fold mean 1s drift of `ew_sp500_1s`
   matched to holding duration (`side * mu_fold_1s * holding_s`).
3. `market_residual`: subtract the contemporaneous `ew_sp500_1s` return over the
   exact holding interval `[entry_sec_since_open, exit_sec_since_open]`.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from backtest_engine.data import DayBenchmark
from backtest_engine.execution import TradeFill


@dataclass(frozen=True)
class EvaluatedTrade:
    """TradeFill enriched with all 3 side-by-side return views."""

    fill: TradeFill
    raw_ret: float
    ebta_drift_ret: float
    ebta_ret: float
    bench_interval_ret: float
    residual_ret: float
    path_id: int | None = None
    split_id: int | None = None
    bench_has_anomaly: bool = False

    def return_for_view(self, view: str) -> float:
        if view == "raw":
            return self.raw_ret
        if view == "ebta_detrended":
            return self.ebta_ret
        if view == "market_residual":
            return self.residual_ret
        raise ValueError(f"Unknown return view: {view!r}")


def compute_ebta_drift_per_s(benchmarks: Sequence[DayBenchmark]) -> float:
    """Estimate mean 1-second drift of `ew_sp500_1s` across the given (in-fold) sessions."""
    total_ret = 0.0
    total_seconds = 0
    for bench in benchmarks:
        n = len(bench.ew_ret_1s)
        if n <= 0:
            continue
        total_ret += float(bench.ew_ret_1s.sum())
        total_seconds += n
    if total_seconds == 0:
        return 0.0
    return total_ret / float(total_seconds)


def interval_benchmark_return(
    bench: DayBenchmark,
    entry_sec_since_open: int,
    exit_sec_since_open: int,
) -> float:
    """Contemporaneous simple return of `ew_sp500_1s` over `[entry_sec, exit_sec]`."""
    return bench.interval_return(entry_sec_since_open, exit_sec_since_open)


def attach_benchmark_returns(
    fills: Sequence[TradeFill],
    benchmarks_by_date: Mapping[dt.date, DayBenchmark],
    ebta_drift_per_s: float,
) -> list[EvaluatedTrade]:
    """Attach `raw`, `ebta_detrended`, and `market_residual` returns to each fill."""
    evaluated: list[EvaluatedTrade] = []
    for fill in fills:
        bench = benchmarks_by_date.get(fill.trading_date)
        if bench is None:
            raise KeyError(
                f"Missing ew_sp500_1s benchmark for trade date {fill.trading_date.isoformat()}"
            )
        cost_frac = (fill.fee_bps + fill.borrow_bps) / 10_000.0
        raw_ret = fill.gross_return - cost_frac
        ebta_drift = fill.side * float(ebta_drift_per_s) * float(fill.holding_s)
        ebta_ret = raw_ret - ebta_drift
        bench_ret = interval_benchmark_return(
            bench, fill.entry_sec_since_open, fill.exit_sec_since_open
        )
        resid_ret = raw_ret - (fill.side * bench_ret)
        bench_anom = bench.has_interval_anomaly(
            fill.entry_sec_since_open, fill.exit_sec_since_open
        )
        evaluated.append(
            EvaluatedTrade(
                fill=fill,
                raw_ret=raw_ret,
                ebta_drift_ret=ebta_drift,
                ebta_ret=ebta_ret,
                bench_interval_ret=bench_ret,
                residual_ret=resid_ret,
                bench_has_anomaly=bench_anom,
            )
        )
    return evaluated
