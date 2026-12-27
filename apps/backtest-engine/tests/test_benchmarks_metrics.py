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
        weight=1.0,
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

    audit = compute_tape_correction_audit(ev, [d1, d2])
    assert audit.corrected_trade_count == 1
    assert audit.corrected_trade_frac == pytest.approx(0.25)
    assert audit.all_rows.trade_weighted.combined.raw.n_trades == 4
    assert audit.excl_corrected.trade_weighted.combined.raw.n_trades == 3
    assert audit.excl_corrected.trade_weighted.combined.raw.mean_trade_bps == pytest.approx(-100.0)
    assert audit.all_rows.trade_weighted.long.raw.n_trades == 4
    assert audit.all_rows.trade_weighted.short.raw.n_trades == 0
    assert audit.delta_mean_bps_raw == pytest.approx(-150.0)
