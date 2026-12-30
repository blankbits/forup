"""Regression tests for Audit 3 backtest-engine fixes (BE-1, BE-2, BE-3, BE-5)."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pytest
from forup_lake.calendar import NS_PER_SECOND, session_info

from backtest_engine.benchmarks import attach_benchmark_returns
from backtest_engine.data import DayBenchmark, DayTradesClose, QuoteSnapshot
from backtest_engine.execution import NBBOQuoteExecutionModel, TradeFill
from backtest_engine.metrics import compute_metric_bundle, compute_tape_correction_audit


def _bench(
    day: dt.date,
    *,
    duration_s: int = 1000,
    corrected: np.ndarray | None = None,
    outliers: np.ndarray | None = None,
) -> DayBenchmark:
    return DayBenchmark(
        trading_date=day,
        session_duration_s=duration_s,
        ew_ret_1s=np.zeros(duration_s, dtype=np.float64),
        ew_index=np.ones(duration_s, dtype=np.float64),
        ew_cum_log_ret=np.zeros(duration_s, dtype=np.float64),
        corrected_constituents=corrected,
        outlier_step_constituents=outliers,
    )


def _fill(
    event_id: str,
    day: dt.date,
    entry_px: float,
    exit_px: float,
    *,
    corrected: bool = False,
) -> TradeFill:
    return TradeFill(
        event_id=event_id,
        trading_date=day,
        composite_figi="FIGI_A",
        ticker="AAA",
        side=1,
        exit_label="fixed_60s",
        signal_ts_ns=0,
        entry_ts_ns=0,
        exit_ts_ns=0,
        entry_sec_since_open=10,
        exit_sec_since_open=70,
        holding_s=60.0,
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


def test_be1_be3_trades_1s_fallback_recency_and_no_rewind() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    entry_ts = sess.rth_open_ts_ns + 10 * NS_PER_SECOND
    exit_target = sess.rth_open_ts_ns + 100 * NS_PER_SECOND

    # Forward lookup passes max_sec + 1 (101), skipping trade at 100 when searching forward,
    # and falling back to backward asof within max_quote_age_s WITHOUT rewinding exit_ts_ns.
    fb = DayTradesClose(
        trading_date=day,
        _secs={"FIGI_A": [50, 95, 100, 110]},
        _closes={"FIGI_A": [101.0, 102.0, 103.0, 105.0]},
        _corrected={"FIGI_A": [False, False, False, False]},
    )
    res_fwd = NBBOQuoteExecutionModel._resolve_trades_1s_exit_fallback(
        fb,
        composite_figi="FIGI_A",
        session=sess,
        entry_target_ts_ns=entry_ts,
        exit_target_ts_ns=exit_target,
        exit_q=None,
        exit_q_clean=False,
        max_quote_age_s=10.0,
    )
    assert res_fwd == (sess.rth_open_ts_ns + 110 * NS_PER_SECOND, 105.0, False)

    # Without forward trade: recent asof (95s, age=5s <= 10s) succeeds and clamps exit_ts >= target.
    fb_asof = DayTradesClose(
        trading_date=day,
        _secs={"FIGI_A": [95]},
        _closes={"FIGI_A": [102.0]},
        _corrected={"FIGI_A": [False]},
    )
    res_asof = NBBOQuoteExecutionModel._resolve_trades_1s_exit_fallback(
        fb_asof,
        composite_figi="FIGI_A",
        session=sess,
        entry_target_ts_ns=entry_ts,
        exit_target_ts_ns=exit_target,
        exit_q=None,
        exit_q_clean=False,
        max_quote_age_s=10.0,
    )
    assert res_asof == (exit_target, 102.0, False)

    # Stale asof (50s, age=50s > 10s) is rejected.
    fb_stale = DayTradesClose(
        trading_date=day,
        _secs={"FIGI_A": [50]},
        _closes={"FIGI_A": [101.0]},
        _corrected={"FIGI_A": [False]},
    )
    assert (
        NBBOQuoteExecutionModel._resolve_trades_1s_exit_fallback(
            fb_stale,
            composite_figi="FIGI_A",
            session=sess,
            entry_target_ts_ns=entry_ts,
            exit_target_ts_ns=exit_target,
            exit_q=None,
            exit_q_clean=False,
            max_quote_age_s=10.0,
        )
        is None
    )

    # Locked/crossed quote checks recency against exit_q.bucket_end_ts when asof <= bucket_end_ts.
    locked_q = QuoteSnapshot(
        sess.rth_open_ts_ns + 98 * NS_PER_SECOND,
        sess.rth_open_ts_ns + 98 * NS_PER_SECOND - 1000,
        102.0,
        102.0,
        10,
        10,
        True,
        is_valid_nbbo=True,
    )
    res_locked = NBBOQuoteExecutionModel._resolve_trades_1s_exit_fallback(
        fb_asof,
        composite_figi="FIGI_A",
        session=sess,
        entry_target_ts_ns=entry_ts,
        exit_target_ts_ns=exit_target,
        exit_q=locked_q,
        exit_q_clean=False,
        max_quote_age_s=5.0,
    )
    assert res_locked == (exit_target, 102.0, False)

    # Locked/crossed quote older than asof_fb (90s < 95s <= 100s) uses exit_target_ts_ns.
    older_locked_q = QuoteSnapshot(
        sess.rth_open_ts_ns + 90 * NS_PER_SECOND,
        sess.rth_open_ts_ns + 90 * NS_PER_SECOND - 1000,
        102.0,
        102.0,
        10,
        10,
        True,
        is_valid_nbbo=True,
    )
    res_older_locked = NBBOQuoteExecutionModel._resolve_trades_1s_exit_fallback(
        fb_asof,
        composite_figi="FIGI_A",
        session=sess,
        entry_target_ts_ns=entry_ts,
        exit_target_ts_ns=exit_target,
        exit_q=older_locked_q,
        exit_q_clean=False,
        max_quote_age_s=10.0,
    )
    assert res_older_locked == (exit_target, 102.0, False)


def test_be2_benchmark_anomaly_and_tape_correction_audit() -> None:
    d_corr = dt.date(2024, 1, 2)
    d_out = dt.date(2024, 1, 3)
    bm_corr = _bench(d_corr, corrected=np.ones(1000, dtype=np.int32))
    bm_out = _bench(d_out, outliers=np.ones(1000, dtype=np.int32))
    assert bm_corr.has_interval_anomaly(10, 70) is False
    assert bm_out.has_interval_anomaly(10, 70) is True

    fills = [
        _fill("t_clean_bench_corr", d_corr, 100.0, 101.0, corrected=False),
        _fill("t_clean_bench_outlier", d_out, 100.0, 102.0, corrected=False),
        _fill("t_trade_corr", d_corr, 100.0, 110.0, corrected=True),
    ]
    ev = attach_benchmark_returns(fills, {d_corr: bm_corr, d_out: bm_out}, ebta_drift_per_s=0.0)
    audit = compute_tape_correction_audit(ev, [d_corr, d_out])
    # corrected_trade_count tracks has_later_corrected_trade only (1, not 2).
    assert audit.corrected_trade_count == 1
    assert audit.corrected_trade_frac == pytest.approx(1.0 / 3.0)
    # raw/ebta keep t_clean_bench_outlier (n=2), market_residual excludes it (n=1).
    tw = audit.excl_corrected.trade_weighted.combined
    assert tw.raw.n_trades == 2
    assert tw.ebta_detrended.n_trades == 2
    assert tw.market_residual.n_trades == 1


def test_be5_compute_metric_bundle_filters_eval_dates() -> None:
    d1, d2 = dt.date(2024, 1, 2), dt.date(2024, 1, 3)
    bm = {d1: _bench(d1), d2: _bench(d2)}
    ev = attach_benchmark_returns(
        [_fill("in_d1", d1, 100.0, 101.0), _fill("out_d2", d2, 100.0, 150.0)],
        bm,
        ebta_drift_per_s=0.0,
    )
    bundle = compute_metric_bundle(ev, [d1], view="raw", aggregation="trade_weighted")
    assert bundle.n_trades == 1
    assert bundle.mean_trade_bps == pytest.approx(100.0)
    assert bundle.total_return == pytest.approx(0.01)
