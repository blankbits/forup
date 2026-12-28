"""Tests for 3-view benchmark returns, long/short split, EW-by-day, and tape-correction audit."""

from __future__ import annotations

import datetime as dt
import math

import numpy as np
import pytest

from backtest_engine.benchmarks import attach_benchmark_returns, compute_ebta_drift_per_s
from backtest_engine.data import DayBenchmark
from backtest_engine.execution import TradeFill
from backtest_engine.metrics import build_daily_return_series, compute_tape_correction_audit


def _bench(day: dt.date, ret_per_s: float, duration_s: int = 1000) -> DayBenchmark:
    step_log = math.log1p(ret_per_s)
    secs = np.arange(1, duration_s + 1, dtype=np.float64)
    return DayBenchmark(
        trading_date=day,
        session_duration_s=duration_s,
        ew_ret_1s=np.full(duration_s, ret_per_s, dtype=np.float64),
        ew_index=np.exp(step_log * secs),
        ew_cum_log_ret=step_log * secs,
    )


def _fill(
    event_id: str,
    day: dt.date,
    side: int,
    entry_px: float,
    exit_px: float,
    *,
    entry_sec: int = 100,
    exit_sec: int = 200,
    weight: float = 1.0,
    corrected: bool = False,
) -> TradeFill:
    return TradeFill(
        event_id=event_id,
        trading_date=day,
        composite_figi="BBG1",
        ticker="AAA",
        side=side,  # type: ignore[arg-type]
        exit_label="fixed_100s",
        signal_ts_ns=0,
        entry_ts_ns=0,
        exit_ts_ns=0,
        entry_sec_since_open=entry_sec,
        exit_sec_since_open=exit_sec,
        holding_s=float(exit_sec - entry_sec),
        entry_price=entry_px,
        exit_price=exit_px,
        entry_bid=entry_px,
        entry_ask=entry_px,
        entry_spread_bps=1.0,
        entry_quote_age_s=0.0,
        exit_bid=exit_px,
        exit_ask=exit_px,
        exit_spread_bps=1.0,
        exit_quote_age_s=0.0,
        weight=weight,
        has_later_corrected_trade=corrected,
    )


def test_three_return_views_sign_and_values() -> None:
    d1 = dt.date(2024, 1, 2)
    b1 = _bench(d1, ret_per_s=0.0001)
    mu = compute_ebta_drift_per_s([b1])
    assert mu == pytest.approx(0.0001)

    fills = [
        _fill("L1", d1, side=1, entry_px=100.0, exit_px=102.0),   # +2.0% raw
        _fill("S1", d1, side=-1, entry_px=100.0, exit_px=99.0),   # +1.0% raw
    ]
    ev = attach_benchmark_returns(fills, {d1: b1}, ebta_drift_per_s=mu)
    long_t, short_t = ev[0], ev[1]

    expected_bench = math.exp(math.log1p(0.0001) * 100) - 1.0
    assert long_t.raw_ret == pytest.approx(0.02)
    assert long_t.ebta_ret == pytest.approx(0.02 - mu * 100.0)
    assert long_t.residual_ret == pytest.approx(0.02 - expected_bench)

    # Short profits when market drops, so subtracting signed market return adds positive drift.
    assert short_t.raw_ret == pytest.approx(0.01)
    assert short_t.ebta_ret == pytest.approx(0.01 + mu * 100.0)
    assert short_t.residual_ret == pytest.approx(0.01 + expected_bench)


def test_ew_by_day_and_tape_correction_audit() -> None:
    d1, d2 = dt.date(2024, 1, 2), dt.date(2024, 1, 3)
    bmap = {d1: _bench(d1, 0.0), d2: _bench(d2, 0.0)}

    # Cluster day d1 has 3 losing trades; d2 has 1 winning trade (+5%) flagged corrected.
    fills = [
        _fill("a", d1, 1, 100.0, 99.0),
        _fill("b", d1, 1, 100.0, 99.0),
        _fill("c", d1, 1, 100.0, 99.0),
        _fill("d", d2, 1, 100.0, 105.0, corrected=True),
    ]
    ev = attach_benchmark_returns(fills, bmap, ebta_drift_per_s=0.0)

    ew_daily = build_daily_return_series(
        ev, [d1, d2], view="raw", aggregation="equal_weight_by_day"
    )
    assert ew_daily[0] == pytest.approx(-0.01)
    assert ew_daily[1] == pytest.approx(0.05)

    tw_daily = build_daily_return_series(
        ev, [d1, d2], view="raw", aggregation="trade_weighted"
    )
    # Total weight = 4 across 2 active days (avg=2/day): d1 = 3*(-0.01)/2 = -0.015, d2 = +0.05/2.
    assert tw_daily[0] == pytest.approx(-0.015)
    assert tw_daily[1] == pytest.approx(0.025)
    assert float(tw_daily.mean()) == pytest.approx(0.005)  # (-0.01*3 + 0.05*1) / 4

    audit = compute_tape_correction_audit(ev, [d1, d2])
    assert audit.corrected_trade_count == 1
    assert audit.corrected_trade_frac == pytest.approx(0.25)
    assert audit.all_rows.trade_weighted.combined.raw.n_trades == 4
    assert audit.excl_corrected.trade_weighted.combined.raw.n_trades == 3
    assert audit.excl_corrected.trade_weighted.combined.raw.mean_trade_bps == pytest.approx(-100.0)
    assert audit.all_rows.trade_weighted.long.raw.n_trades == 4
    assert audit.all_rows.trade_weighted.short.raw.n_trades == 0
    assert audit.delta_mean_bps_raw == pytest.approx(-150.0)


def test_summarize_distribution_and_aggregate_path_audits() -> None:
    from backtest_engine.metrics import (
        aggregate_path_audits,
        summarize_cpcv_path_audits,
        summarize_distribution,
    )

    empty = summarize_distribution([None, float("nan"), float("inf")])
    assert empty["n"] == 0
    assert empty["median"] is None
    assert empty["iqr"] is None

    dist = summarize_distribution([1.0, 2.0, 3.0, 4.0, 10.0, None])
    assert dist["n"] == 5
    assert dist["median"] == pytest.approx(3.0)
    assert dist["q25"] == pytest.approx(2.0)
    assert dist["q75"] == pytest.approx(4.0)
    assert dist["iqr"] == pytest.approx(2.0)
    assert dist["min"] == pytest.approx(1.0)
    assert dist["max"] == pytest.approx(10.0)
    assert dist["mean"] == pytest.approx(4.0)

    d1, d2 = dt.date(2024, 1, 2), dt.date(2024, 1, 3)
    bmap = {d1: _bench(d1, 0.0), d2: _bench(d2, 0.0)}

    # Path 0: 1 trade (single day -> Sharpe is None); Path 1 & 2: 2 trades across both days.
    p0 = compute_tape_correction_audit(
        attach_benchmark_returns([_fill("p0a", d1, 1, 100.0, 101.0)], bmap, 0.0),
        [d1],
    )
    p1 = compute_tape_correction_audit(
        attach_benchmark_returns(
            [_fill("p1a", d1, 1, 100.0, 102.0), _fill("p1b", d2, 1, 100.0, 100.0)],
            bmap,
            0.0,
        ),
        [d1, d2],
    )
    p2 = compute_tape_correction_audit(
        attach_benchmark_returns(
            [_fill("p2a", d1, 1, 100.0, 103.0), _fill("p2b", d2, 1, 100.0, 99.0)],
            bmap,
            0.0,
        ),
        [d1, d2],
    )

    with pytest.raises(ValueError):
        aggregate_path_audits([])
    with pytest.raises(ValueError):
        summarize_cpcv_path_audits([])

    agg = aggregate_path_audits([p0, p1, p2])
    assert agg.all_rows.trade_weighted.combined.raw.n_trades == 2
    assert agg.all_rows.trade_weighted.combined.raw.mean_trade_bps == pytest.approx(100.0)

    summary = summarize_cpcv_path_audits([p0, p1, p2])
    assert summary["n_paths"] == 3
    assert summary["aggregation"] == "cpcv_path_median"
    assert len(summary["by_path"]) == 3
    sr_dist = summary["trade_weighted"]["market_residual"]["sharpe_annualized"]
    # Path 0 has 1 trading day (Sharpe is None), so 2 paths contribute finite Sharpe values.
    assert sr_dist["n"] == 2
    assert sr_dist["min"] <= sr_dist["q25"] <= sr_dist["median"] <= sr_dist["q75"] <= sr_dist["max"]


def test_trade_weighted_eval_dates_filter_and_wipeout_floor() -> None:
    d1, d2 = dt.date(2024, 1, 2), dt.date(2024, 1, 3)
    bmap = {d1: _bench(d1, 0.0), d2: _bench(d2, 0.0)}
    t_in = _fill("in_d1", d1, 1, 100.0, 101.0, weight=1.0)
    t_out = _fill("out_d2", d2, 1, 100.0, 100.0, weight=100.0)
    ev = attach_benchmark_returns([t_in, t_out], bmap, 0.0)
    s_in = build_daily_return_series(ev, [d1], view="raw", aggregation="trade_weighted")
    assert s_in.tolist() == pytest.approx([0.01])

    # Wipeout cluster day (daily return < -1.0) must floor equity at 0.0 (MDD=1.0, tot_ret=-1.0).
    from backtest_engine.metrics import compute_metric_bundle

    days = [dt.date(2024, 1, 2) + dt.timedelta(days=i) for i in range(10)]
    bm_many = {d: _bench(d, 0.0) for d in days}
    loss_trades = [_fill(f"l{i}", days[0], 1, 100.0, 80.0, weight=1.0) for i in range(10)]
    flat_trades = [_fill(f"f{i}", days[i], 1, 100.0, 95.0, weight=1.0) for i in range(1, 10)]
    ev_wipe = attach_benchmark_returns(loss_trades + flat_trades, bm_many, 0.0)
    bundle = compute_metric_bundle(ev_wipe, days, view="raw", aggregation="trade_weighted")
    assert bundle.total_return == pytest.approx(-1.0)
    assert bundle.max_drawdown == pytest.approx(1.0)
