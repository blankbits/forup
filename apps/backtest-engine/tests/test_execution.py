"""Tests for RTH-only T+1s NBBO execution, hygiene skips, early-close exits, and v2 hooks."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
from forup_lake.calendar import NS_PER_SECOND, session_info

from backtest_engine.config import QuoteHygieneConfig
from backtest_engine.data import DayQuotes, DayTradesClose, QuoteSnapshot
from backtest_engine.execution import ExecutionHooks, NBBOQuoteExecutionModel
from backtest_engine.strategy import EodExit, FixedHorizonExit, OrderIntent


def _intent(
    day: dt.date,
    sec_since_open: int,
    *,
    event_id: str = "e1",
    ticker: str = "AAA",
    figi: str = "BBG000AAA",
    side: int = 1,
    horizon_s: int | None = 60,
) -> OrderIntent:
    sess = session_info(day)
    exit_spec = FixedHorizonExit(horizon_s) if horizon_s is not None else EodExit()
    return OrderIntent(
        event_id=event_id,
        trading_date=day,
        composite_figi=figi,
        ticker=ticker,
        signal_ts_ns=sess.rth_open_ts_ns + sec_since_open * NS_PER_SECOND,
        side=side,  # type: ignore[arg-type]
        exit_spec=exit_spec,
    )


def test_rth_only_blocks_premarket_quote_near_open() -> None:
    day = dt.date(2024, 1, 2)
    sess = session_info(day)
    pre_ts = sess.rth_open_ts_ns - 5 * NS_PER_SECOND  # 09:29:55 ET
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                QuoteSnapshot(pre_ts, pre_ts, 99.99, 100.01, 100, 100, False),
            ]
        },
        rth_only=True,
    )
    model = NBBOQuoteExecutionModel(QuoteHygieneConfig())
    res = model.simulate_day([_intent(day, sec_since_open=1)], quotes, sess)
    assert len(res.fills) == 0
    assert res.skip_counts == {"entry_no_rth_quote": 1}


def test_entry_hygiene_skips_locked_stale_and_wide() -> None:
    day = dt.date(2024, 1, 2)
    sess = session_info(day)
    t_open = sess.rth_open_ts_ns

    def _q(
        offset_s: int,
        sip_offset_s: int,
        bid: float,
        ask: float,
        is_locked: bool = False,
    ) -> QuoteSnapshot:
        return QuoteSnapshot(
            t_open + offset_s * NS_PER_SECOND,
            t_open + sip_offset_s * NS_PER_SECOND,
            bid,
            ask,
            100,
            100,
            is_locked,
        )

    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "LOCK": [_q(101, 101, 100.0, 100.0, is_locked=True)],
            "STALE": [_q(100, 80, 99.99, 100.01)],
            "WIDE": [_q(101, 101, 99.80, 100.20)],
            "OK": [_q(101, 101, 99.98, 100.02), _q(161, 161, 100.98, 101.02)],
        },
    )
    intents = [
        _intent(day, 100, event_id="lock", ticker="LOCK"),
        _intent(day, 100, event_id="stale", ticker="STALE"),
        _intent(day, 100, event_id="wide", ticker="WIDE"),
        _intent(day, 100, event_id="ok_long", ticker="OK", side=1),
        _intent(day, 100, event_id="ok_short", ticker="OK", side=-1),
    ]
    model = NBBOQuoteExecutionModel()
    res = model.simulate_day(intents, quotes, sess)
    assert res.skip_counts == {
        "entry_locked_crossed": 1,
        "entry_stale_quote": 1,
        "entry_wide_spread": 1,
    }
    assert len(res.fills) == 2
    by_id = {f.event_id: f for f in res.fills}
    # Long buys ask (100.02), sells bid (100.98). Short sells bid (99.98), covers ask (101.02).
    assert by_id["ok_long"].entry_price == pytest.approx(100.02)
    assert by_id["ok_long"].exit_price == pytest.approx(100.98)
    assert by_id["ok_short"].entry_price == pytest.approx(99.98)
    assert by_id["ok_short"].exit_price == pytest.approx(101.02)


def test_exit_roll_forward_trades_fallback_and_early_close_eod() -> None:
    # 2024-07-03 is an NYSE 13:00 ET early close (EOD cutoff = 12:55 ET).
    day = dt.date(2024, 7, 3)
    sess = session_info(day)
    assert sess.is_early_close is True
    eod_ns = sess.eod_cutoff_ts_ns(300)
    assert sess.sec_since_open(eod_ns) == 12_300

    entry_ts = sess.rth_open_ts_ns + 12_001 * NS_PER_SECOND
    rolled_ts = eod_ns + 10 * NS_PER_SECOND
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            # Exit at EOD is locked -> must roll forward to clean quote 10s later.
            "ROLL": [
                QuoteSnapshot(entry_ts, entry_ts, 99.98, 100.02, 100, 100, False),
                QuoteSnapshot(eod_ns, eod_ns, 101.0, 101.0, 100, 100, True),
                QuoteSnapshot(rolled_ts, rolled_ts, 101.20, 101.24, 100, 100, False),
            ],
            # Exit at EOD is locked and no later clean quote -> fallback to trades_1s close.
            "FB": [
                QuoteSnapshot(entry_ts, entry_ts, 49.99, 50.01, 100, 100, False),
                QuoteSnapshot(eod_ns, eod_ns, 50.0, 50.0, 100, 100, True),
            ],
        },
    )
    fallback = DayTradesClose(
        trading_date=day,
        _secs={"BBG_FB": [12_295]},
        _closes={"BBG_FB": [50.75]},
    )
    model = NBBOQuoteExecutionModel()
    hooks = ExecutionHooks(
        fee_hook=lambda _fill: 1.5,
        borrow_cost_hook=lambda f: 0.5 if f.side == -1 else 0.0,
    )
    res = model.simulate_day(
        [
            _intent(day, 12_000, event_id="roll", ticker="ROLL", figi="BBG_ROLL", horizon_s=None),
            _intent(
                day, 12_000, event_id="fb", ticker="FB", figi="BBG_FB", side=-1, horizon_s=None
            ),
        ],
        quotes,
        sess,
        trades_close_fallback=fallback,
        hooks=hooks,
    )
    assert len(res.fills) == 2
    by_id = {f.event_id: f for f in res.fills}
    assert by_id["roll"].exit_price == pytest.approx(101.20)
    assert "exit_rolled_forward_quote" in by_id["roll"].exit_anomalies
    assert by_id["roll"].fee_bps == pytest.approx(1.5)
    assert by_id["roll"].borrow_bps == pytest.approx(0.0)

    assert by_id["fb"].exit_price == pytest.approx(50.75)
    assert "exit_fallback_trades_1s" in by_id["fb"].exit_anomalies
    assert by_id["fb"].borrow_bps == pytest.approx(0.5)
    assert res.exit_anomaly_counts == {
        "exit_rolled_forward_quote": 1,
        "exit_fallback_trades_1s": 1,
    }


def test_trades_1s_exit_fallback_rejects_pre_entry_bar() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    entry_ts = sess.rth_open_ts_ns + 12_001 * NS_PER_SECOND
    eod_ns = sess.rth_open_ts_ns + 12_300 * NS_PER_SECOND
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "EARLY": [
                QuoteSnapshot(entry_ts, entry_ts, 49.99, 50.01, 100, 100, False),
                QuoteSnapshot(eod_ns, eod_ns, 50.0, 50.0, 100, 100, True),
            ],
        },
    )
    # Only bar is at sec 11_000 (< entry_sec 12_001) -> must be rejected as exit_unresolved.
    fallback = DayTradesClose(
        trading_date=day,
        _secs={"BBG_EARLY": [11_000]},
        _closes={"BBG_EARLY": [48.50]},
    )
    model = NBBOQuoteExecutionModel()
    res = model.simulate_day(
        [_intent(day, 12_000, event_id="early", ticker="EARLY", figi="BBG_EARLY", horizon_s=None)],
        quotes,
        sess,
        trades_close_fallback=fallback,
    )
    assert res.fills == []
    assert res.skip_counts.get("exit_unresolved") == 1


def test_day_quotes_excludes_rth_open_boundary_preserves_crossed_quotes() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                # Pre-market 09:29:59 right-closed bucket ends exactly at rth_open_ts_ns.
                QuoteSnapshot(sess.rth_open_ts_ns, sess.rth_open_ts_ns, 99.0, 100.0, 10, 10, False),
                # Crossed quote inside RTH must remain visible so execution rejects/rolls forward
                # instead of silently falling back to a stale prior quote.
                QuoteSnapshot(
                    sess.rth_open_ts_ns + 1_000_000_000,
                    sess.rth_open_ts_ns + 1_000_000_000,
                    102.0,
                    101.0,
                    10,
                    10,
                    False,
                ),
                # First valid RTH quote at +2s.
                QuoteSnapshot(
                    sess.rth_open_ts_ns + 2_000_000_000,
                    sess.rth_open_ts_ns + 2_000_000_000,
                    100.0,
                    100.05,
                    10,
                    10,
                    False,
                ),
            ]
        },
        rth_only=True,
    )
    assert quotes.asof_quote("AAA", sess.rth_open_ts_ns) is None
    q_crossed = quotes.asof_quote("AAA", sess.rth_open_ts_ns + 1_000_000_000)
    assert q_crossed is not None and not q_crossed.is_clean()
    q = quotes.asof_quote("AAA", sess.rth_open_ts_ns + 2_000_000_000)
    assert q is not None and q.is_clean() and q.bid_price == 100.0 and q.ask_price == 100.05


def test_stale_exit_rolls_forward_to_post_halt_quote() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "HALT": [
                # Entry quote at sec=101 (fresh).
                QuoteSnapshot(
                    t0 + 101 * NS_PER_SECOND,
                    t0 + 101 * NS_PER_SECOND,
                    99.98,
                    100.02,
                    100,
                    100,
                    False,
                ),
                # Halted during target exit sec=161 (pre-halt quote is 60s old > 15s).
                # Resumes at sec=220 down 10%.
                QuoteSnapshot(
                    t0 + 220 * NS_PER_SECOND,
                    t0 + 220 * NS_PER_SECOND,
                    89.98,
                    90.02,
                    100,
                    100,
                    False,
                ),
            ]
        },
    )
    res = NBBOQuoteExecutionModel().simulate_day(
        [_intent(day, 100, ticker="HALT", figi="BBG_HALT", horizon_s=60)],
        quotes,
        sess,
    )
    assert len(res.fills) == 1
    f = res.fills[0]
    assert f.exit_price == pytest.approx(89.98)
    assert "exit_rolled_forward_quote" in f.exit_anomalies
    assert "exit_rolled_from_stale_quote" in f.exit_anomalies


def test_trades_1s_fallback_prefers_forward_and_rejects_entry_second() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    entry_ts = t0 + 101 * NS_PER_SECOND
    exit_ts = t0 + 161 * NS_PER_SECOND
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "FWD": [
                QuoteSnapshot(entry_ts, entry_ts, 99.98, 100.02, 100, 100, False),
                QuoteSnapshot(exit_ts, exit_ts, 100.0, 100.0, 100, 100, True),
            ],
            "EQ": [
                QuoteSnapshot(entry_ts, entry_ts, 99.98, 100.02, 100, 100, False),
                QuoteSnapshot(exit_ts, exit_ts, 100.0, 100.0, 100, 100, True),
            ],
        },
    )
    fb = DayTradesClose(
        trading_date=day,
        _secs={"BBG_FWD": [120, 175], "BBG_EQ": [101]},
        _closes={"BBG_FWD": [101.0, 95.0], "BBG_EQ": [100.0]},
    )
    res = NBBOQuoteExecutionModel().simulate_day(
        [
            _intent(day, 100, event_id="fwd", ticker="FWD", figi="BBG_FWD", horizon_s=60),
            _intent(day, 100, event_id="eq", ticker="EQ", figi="BBG_EQ", horizon_s=60),
        ],
        quotes,
        sess,
        trades_close_fallback=fb,
    )
    assert len(res.fills) == 1
    assert res.fills[0].event_id == "fwd"
    assert res.fills[0].exit_price == pytest.approx(95.0)
    assert res.skip_counts == {"exit_unresolved": 1}


def test_eod_buffer_clamp_and_invalid_hook_rejection() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    # Custom eod_buffer_before_close_s=600 -> cutoff at 22,800s.
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                QuoteSnapshot(
                    t0 + 22_701 * NS_PER_SECOND,
                    t0 + 22_701 * NS_PER_SECOND,
                    99.98,
                    100.02,
                    100,
                    100,
                    False,
                ),
                QuoteSnapshot(
                    t0 + 22_800 * NS_PER_SECOND,
                    t0 + 22_800 * NS_PER_SECOND,
                    100.98,
                    101.02,
                    100,
                    100,
                    False,
                ),
            ]
        },
    )
    model = NBBOQuoteExecutionModel(QuoteHygieneConfig(eod_buffer_before_close_s=600))
    res = model.simulate_day([_intent(day, 22_700, horizon_s=500)], quotes, sess)
    assert len(res.fills) == 1
    assert res.fills[0].exit_ts_ns == t0 + 22_800 * NS_PER_SECOND
    assert res.fills[0].exit_price == pytest.approx(100.98)

    with pytest.raises(ValueError, match="tick_replay_hook"):
        model.simulate_day(
            [_intent(day, 22_700, horizon_s=500)],
            quotes,
            sess,
            hooks=ExecutionHooks(tick_replay_hook=lambda _i, _s: (float("nan"), 100.0)),
        )
    with pytest.raises(ValueError, match="depth_cap_hook"):
        model.simulate_day(
            [_intent(day, 22_700, horizon_s=500)],
            quotes,
            sess,
            hooks=ExecutionHooks(depth_cap_hook=lambda _i, _q: -1.0),
        )


def test_stale_exit_preferred_over_older_backward_trades_1s_fallback() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                QuoteSnapshot(
                    t0 + 101 * NS_PER_SECOND,
                    t0 + 101 * NS_PER_SECOND,
                    99.98,
                    100.02,
                    100,
                    100,
                    False,
                ),
                # Clean quote at sec=140 (21s stale at exit sec=161, newer than sec=110 trade).
                QuoteSnapshot(
                    t0 + 140 * NS_PER_SECOND,
                    t0 + 140 * NS_PER_SECOND,
                    101.98,
                    102.02,
                    100,
                    100,
                    False,
                ),
            ]
        },
    )
    fb = DayTradesClose(
        trading_date=day,
        _secs={"BBG_AAA": [110]},
        _closes={"BBG_AAA": [99.0]},
    )
    res = NBBOQuoteExecutionModel().simulate_day(
        [_intent(day, 100, horizon_s=60)],
        quotes,
        sess,
        trades_close_fallback=fb,
    )
    assert len(res.fills) == 1
    assert res.fills[0].exit_price == pytest.approx(101.98)
    assert "exit_stale_quote" in res.fills[0].exit_anomalies
    assert "exit_fallback_trades_1s" not in res.fills[0].exit_anomalies


def test_tombstone_blocks_entry_carry_forward_and_rolls_exit() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    # Signal 1 at sec=100 (entry sec=101): valid quote at sec=99, tombstone at sec=100 -> skip!
    # Signal 2 at sec=200 (entry sec=201, exit sec=261): valid entry at 201, tombstone at 261,
    # clean recovery quote at 265 -> rolls exit to 265!
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                QuoteSnapshot(
                    t0 + 99 * NS_PER_SECOND,
                    t0 + 99 * NS_PER_SECOND,
                    99.98,
                    100.02,
                    100,
                    100,
                    False,
                    is_valid_nbbo=True,
                ),
                QuoteSnapshot(
                    t0 + 100 * NS_PER_SECOND,
                    t0 + 100 * NS_PER_SECOND,
                    None,
                    None,
                    None,
                    None,
                    False,
                    is_valid_nbbo=False,
                ),
                QuoteSnapshot(
                    t0 + 201 * NS_PER_SECOND,
                    t0 + 201 * NS_PER_SECOND,
                    99.98,
                    100.02,
                    100,
                    100,
                    False,
                    is_valid_nbbo=True,
                ),
                QuoteSnapshot(
                    t0 + 261 * NS_PER_SECOND,
                    t0 + 261 * NS_PER_SECOND,
                    None,
                    None,
                    None,
                    None,
                    False,
                    is_valid_nbbo=False,
                ),
                QuoteSnapshot(
                    t0 + 265 * NS_PER_SECOND,
                    t0 + 265 * NS_PER_SECOND,
                    100.48,
                    100.52,
                    100,
                    100,
                    False,
                    is_valid_nbbo=True,
                ),
            ]
        },
    )
    model = NBBOQuoteExecutionModel()
    res = model.simulate_day(
        [_intent(day, 100, horizon_s=60), _intent(day, 200, horizon_s=60)],
        quotes,
        sess,
    )
    assert len(res.skips) == 1
    assert res.skips[0].reason == "entry_missing_quote"
    assert len(res.fills) == 1
    assert res.fills[0].exit_ts_ns == t0 + 265 * NS_PER_SECOND
    assert res.fills[0].exit_price == pytest.approx(100.48)


def test_depth_cap_hook_zero_skips_with_entry_depth_capped() -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                QuoteSnapshot(
                    t0 + 101 * NS_PER_SECOND,
                    t0 + 101 * NS_PER_SECOND,
                    99.98,
                    100.02,
                    100,
                    100,
                    False,
                ),
            ]
        },
    )
    model = NBBOQuoteExecutionModel()
    res = model.simulate_day(
        [_intent(day, 100, horizon_s=60)],
        quotes,
        sess,
        hooks=ExecutionHooks(depth_cap_hook=lambda _i, _q: 0.0),
    )
    assert res.fills == []
    assert len(res.skips) == 1
    assert res.skips[0].reason == "entry_depth_capped"


def test_load_day_trades_close_uses_settled_override_and_filters_nan(tmp_path: Path) -> None:
    import duckdb
    from forup_lake.paths import trades_1s_rel_path
    from forup_lake.storage import LocalStorage

    from backtest_engine.config import EngineConfig, StorageConfig
    from backtest_engine.data import MarketDataLoader

    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    derived_dir = tmp_path / "derived"
    bar_path = derived_dir / trades_1s_rel_path(day)
    bar_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE b (
                composite_figi VARCHAR, sec_since_open INTEGER, is_rth BOOLEAN,
                close DOUBLE, settled_high_override DOUBLE, settled_low_override DOUBLE,
                settled_close_override DOUBLE, settled_volume_override BIGINT,
                settled_dollar_volume_override DOUBLE, has_later_corrected_trade BOOLEAN,
                bucket_end_ts BIGINT
            );
            INSERT INTO b VALUES
                ('BBG_AAA', 10, true, 100.0, 102.5, 102.5, 102.5, 100, 10250.0, true,
                 {t0 + 10 * NS_PER_SECOND}),
                ('BBG_AAA', 20, true, CAST('NaN' AS DOUBLE), NULL, NULL, NULL, NULL, NULL, false,
                 {t0 + 20 * NS_PER_SECOND}),
                ('BBG_AAA', 30, true, 103.0, NULL, NULL, NULL, NULL, NULL, false,
                 {t0 + 30 * NS_PER_SECOND});
            COPY b TO '{bar_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()

    cfg = EngineConfig(
        storage=StorageConfig(
            root_uri=str(tmp_path),
            massive_uri=str(tmp_path / "massive"),
            derived_uri=str(derived_dir),
            signals_uri=str(tmp_path / "signals"),
            experiments_uri=str(tmp_path / "experiments"),
        )
    )
    loader = MarketDataLoader(
        cfg,
        massive_storage=LocalStorage(tmp_path / "massive"),
        derived_storage=LocalStorage(derived_dir),
        signals_storage=LocalStorage(tmp_path / "signals"),
    )
    tc = loader.load_day_trades_close(day, figis=["BBG_AAA"])
    assert tc is not None
    assert tc._secs["BBG_AAA"] == [10, 30]
    assert tc._closes["BBG_AAA"] == [pytest.approx(102.5), pytest.approx(103.0)]


def test_populate_synthetic_day_trades_1s_loads_cleanly(tmp_path: Path) -> None:
    from conftest import populate_synthetic_day
    from forup_lake.storage import LocalStorage

    from backtest_engine.config import EngineConfig, StorageConfig
    from backtest_engine.data import MarketDataLoader

    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    sig_ts = sess.rth_open_ts_ns + 60 * NS_PER_SECOND
    populate_synthetic_day(
        tmp_path,
        day,
        candidates=[
            {
                "event_id": f"{day.isoformat()}-AAA-1",
                "composite_figi": "BBG_AAA",
                "ticker": "AAA",
                "signal_ts_ns": sig_ts,
                "sec_since_open": 60,
            }
        ],
        trades_1s_rows=[("BBG_AAA", 10, 101.5, True)],
    )
    cfg = EngineConfig(
        storage=StorageConfig(
            root_uri=str(tmp_path),
            massive_uri=str(tmp_path / "massive"),
            derived_uri=str(tmp_path / "derived"),
            signals_uri=str(tmp_path / "signals"),
            experiments_uri=str(tmp_path / "experiments"),
        )
    )
    loader = MarketDataLoader(
        cfg,
        massive_storage=LocalStorage(tmp_path / "massive"),
        derived_storage=LocalStorage(tmp_path / "derived"),
        signals_storage=LocalStorage(tmp_path / "signals"),
    )
    tc = loader.load_day_trades_close(day, figis=["BBG_AAA"])
    assert tc is not None
    assert tc._secs["BBG_AAA"] == [10]
    assert tc._closes["BBG_AAA"] == [pytest.approx(101.5)]


def test_audit2_weight_stale_exit_tombstone_benchmark_and_wf_scaling(tmp_path: Path) -> None:
    import duckdb
    import numpy as np
    from forup_lake.paths import ew_benchmark_rel_path
    from forup_lake.storage import LocalStorage
    from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake

    from backtest_engine.benchmarks import attach_benchmark_returns
    from backtest_engine.config import EngineConfig
    from backtest_engine.cv import CPCVPlan, build_walk_forward_splits
    from backtest_engine.data import DayBenchmark, MarketDataLoader
    from backtest_engine.metrics import compute_tape_correction_audit

    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns

    # 1. OrderIntent rejects NaN / +Inf / -Inf / <= 0 weight.
    for bad_w in (float("nan"), float("inf"), float("-inf"), 0.0, -1.0):
        with pytest.raises(ValueError, match="weight"):
            OrderIntent(
                event_id="bad_w",
                trading_date=day,
                composite_figi="BBG_X",
                ticker="X",
                signal_ts_ns=t0 + 60 * NS_PER_SECOND,
                side=1,
                exit_spec=FixedHorizonExit(60),
                weight=bad_w,
            )

    # 2. Pre-entry exit_stale_quote blocked & pre-tombstone asof_fb blocked.
    entry_ts = t0 + 101 * NS_PER_SECOND
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            # Only quote is at entry_ts (101) -> stale exit check must reject bucket_end_ts <= entry
            "PRE": [QuoteSnapshot(entry_ts, entry_ts, 99.98, 100.02, 100, 100, False)],
            # Entry valid at 101, invalid tombstone at 161 newer than fallback trade at 150
            "TOMB": [
                QuoteSnapshot(entry_ts, entry_ts, 99.98, 100.02, 100, 100, False),
                QuoteSnapshot(
                    t0 + 161 * NS_PER_SECOND,
                    t0 + 161 * NS_PER_SECOND,
                    None,
                    None,
                    0,
                    0,
                    False,
                    is_valid_nbbo=False,
                ),
            ],
            # Fallback corrected flag propagation
            "CORR": [QuoteSnapshot(entry_ts, entry_ts, 99.98, 100.02, 100, 100, False)],
        },
    )
    fallback = DayTradesClose(
        trading_date=day,
        _secs={"BBG_TOMB": [150], "BBG_CORR": [170]},
        _closes={"BBG_TOMB": [101.0], "BBG_CORR": [102.0]},
        _corrected={"BBG_TOMB": [False], "BBG_CORR": [True]},
    )
    model = NBBOQuoteExecutionModel()
    res = model.simulate_day(
        [
            _intent(day, 100, event_id="pre", ticker="PRE", figi="BBG_PRE", horizon_s=60),
            _intent(day, 100, event_id="tomb", ticker="TOMB", figi="BBG_TOMB", horizon_s=60),
            _intent(day, 100, event_id="corr", ticker="CORR", figi="BBG_CORR", horizon_s=60),
        ],
        quotes,
        sess,
        trades_close_fallback=fallback,
    )
    assert res.skip_counts == {"exit_unresolved": 2}
    assert len(res.fills) == 1
    assert res.fills[0].event_id == "corr"
    assert res.fills[0].has_later_corrected_trade is True

    # 3. Benchmark anomaly flags trade and excludes from excl_corrected.
    d_len = sess.session_duration_s
    out_cnt = np.zeros(d_len, dtype=np.uint32)
    out_cnt[120] = 1  # sec 121 inside [101, 170]
    bm = DayBenchmark(
        trading_date=day,
        session_duration_s=d_len,
        ew_ret_1s=np.zeros(d_len, dtype=np.float64),
        ew_index=np.ones(d_len, dtype=np.float64),
        ew_cum_log_ret=np.zeros(d_len, dtype=np.float64),
        outlier_step_constituents=out_cnt,
    )
    clean_fill = res.fills[0]
    from dataclasses import replace

    unflagged_fill = replace(clean_fill, has_later_corrected_trade=False)
    evals = attach_benchmark_returns([unflagged_fill], {day: bm}, ebta_drift_per_s=0.0)
    assert evals[0].bench_has_anomaly is True
    audit = compute_tape_correction_audit(evals, [day])
    assert audit.corrected_trade_count == 0
    assert audit.excl_corrected.trade_weighted.combined.raw.n_trades == 1
    assert audit.excl_corrected.trade_weighted.combined.market_residual.n_trades == 0

    # 4. load_day_benchmark rejects incomplete (< d seconds) parquet.
    lake = build_mini_lake(tmp_path / "lake")
    ml_day = MINI_LAKE_DATES[-1]
    bm_path = lake / "derived" / ew_benchmark_rel_path(ml_day)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE bm AS SELECT * FROM read_parquet('{bm_path}') WHERE sec_since_open <= 10;
            COPY bm TO '{bm_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()
    loader = MarketDataLoader(
        EngineConfig(),
        LocalStorage(lake / "massive"),
        LocalStorage(lake / "derived"),
        LocalStorage(lake / "signals"),
    )
    with pytest.raises(ValueError, match="Incomplete benchmark"):
        loader.load_day_benchmark(ml_day)

    # 5. Walk-forward scales test_len on short windows.
    short_days = [dt.date(2024, 6, 3) + dt.timedelta(days=i) for i in range(10)]
    plan = CPCVPlan.walk_forward(right_embargo_td=0, left_purge_td=0, reason="short")
    wf = build_walk_forward_splits(short_days, plan, test_block_td=60)
    assert len(wf) >= 1
    assert len(wf[0].train_indices) >= 5


def test_execution_hooks_reject_non_finite_costs() -> None:
    from backtest_engine.execution import ExecutionHooks

    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                QuoteSnapshot(
                    t0 + 101 * NS_PER_SECOND,
                    t0 + 101 * NS_PER_SECOND,
                    99.99,
                    100.01,
                    100,
                    100,
                    False,
                ),
                QuoteSnapshot(
                    t0 + 161 * NS_PER_SECOND,
                    t0 + 161 * NS_PER_SECOND,
                    100.09,
                    100.11,
                    100,
                    100,
                    False,
                ),
            ]
        },
    )
    intent = _intent(day, 100, horizon_s=60)
    with pytest.raises(ValueError, match="fee_bps"):
        NBBOQuoteExecutionModel().simulate_day(
            [intent], quotes, sess, hooks=ExecutionHooks(fee_hook=lambda _f: float("nan"))
        )
    with pytest.raises(ValueError, match="borrow_bps"):
        NBBOQuoteExecutionModel().simulate_day(
            [intent], quotes, sess, hooks=ExecutionHooks(borrow_cost_hook=lambda _f: float("inf"))
        )

