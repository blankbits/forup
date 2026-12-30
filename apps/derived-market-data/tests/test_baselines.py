"""Unit tests for `session_levels`."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest
from forup_lake.calendar import NS_PER_SECOND, prior_trading_days, session_info
from forup_lake.paths import (
    massive_dataset_rel_path,
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.refdata import MembershipInterval, RefdataSnapshot, SplitEvent
from forup_lake.storage import LocalStorage

from derived_market_data.bars import RAW_TRADES_DATASET, build_trades_1s_for_date
from derived_market_data.baselines import build_session_levels_for_date
from derived_market_data.config import DerivedMarketDataConfig


def _write_trades_1s(
    derived_storage: LocalStorage,
    trading_date: dt.date,
    rows: list[dict[str, object]],
) -> None:
    rel = trades_1s_rel_path(trading_date)
    dest = Path(derived_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t (
                composite_figi VARCHAR,
                ticker VARCHAR,
                bucket_end_ts BIGINT,
                sec_since_open INTEGER,
                is_rth BOOLEAN,
                first_sip_ts BIGINT,
                last_sip_ts BIGINT,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                vwap DOUBLE,
                volume BIGINT,
                dollar_volume DOUBLE,
                total_volume BIGINT,
                trade_count UINTEGER,
                price_eligible_count UINTEGER,
                odd_lot_volume BIGINT,
                iso_volume BIGINT,
                has_opening_print BOOLEAN,
                has_closing_print BOOLEAN,
                settled_high DOUBLE,
                settled_low DOUBLE,
                settled_close DOUBLE,
                settled_volume BIGINT,
                has_later_corrected_trade BOOLEAN
            )
            """
        )
        cols = [
            "composite_figi", "ticker", "bucket_end_ts", "sec_since_open", "is_rth",
            "first_sip_ts", "last_sip_ts", "open", "high", "low", "close", "vwap",
            "volume", "dollar_volume", "total_volume", "trade_count", "price_eligible_count",
            "odd_lot_volume", "iso_volume", "has_opening_print", "has_closing_print",
            "settled_high", "settled_low", "settled_close", "settled_volume",
            "has_later_corrected_trade",
        ]
        con.executemany(
            f"INSERT INTO t VALUES ({', '.join('?' for _ in cols)})",
            [tuple(r[c] for c in cols) for r in rows],
        )
        con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def _bar_row(
    figi: str,
    ticker: str,
    day: dt.date,
    sec: int,
    price: float,
    vol: int,
    *,
    settled_high: float | None = None,
    settled_low: float | None = None,
    settled_close: float | None = None,
    settled_vol: int | None = None,
    high: float | None = None,
    low: float | None = None,
) -> dict[str, object]:
    sess = session_info(day)
    b_end = sess.rth_open_ts_ns + sec * NS_PER_SECOND
    h = high if high is not None else price
    lo = low if low is not None else price
    s_h = settled_high if settled_high is not None else h
    s_l = settled_low if settled_low is not None else lo
    s_c = settled_close if settled_close is not None else price
    s_v = settled_vol if settled_vol is not None else vol
    return {
        "composite_figi": figi,
        "ticker": ticker,
        "bucket_end_ts": b_end,
        "sec_since_open": sec,
        "is_rth": 1 <= sec <= sess.session_duration_s,
        "first_sip_ts": b_end - 500,
        "last_sip_ts": b_end - 100,
        "open": price,
        "high": h,
        "low": lo,
        "close": price,
        "vwap": price,
        "volume": vol,
        "dollar_volume": float(price * vol),
        "total_volume": vol,
        "trade_count": 1,
        "price_eligible_count": 1,
        "odd_lot_volume": 0,
        "iso_volume": 0,
        "has_opening_print": sec == 1,
        "has_closing_print": False,
        "settled_high": s_h,
        "settled_low": s_l,
        "settled_close": s_c,
        "settled_volume": s_v,
        "has_later_corrected_trade": (h != s_h or vol != s_v),
    }


def test_session_levels_split_adjustment_rename_continuity_and_settled_protection(
    tmp_path: Path,
) -> None:
    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 6, 10)  # NVDA 10-for-1 split effective overnight before open
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=False)

    for idx, d in enumerate(prior5):
        nvda_px = 1000.0 + idx * 50.0
        ren_ticker = "OLDX" if idx < 3 else "NEWX"
        ren_px = 50.0 + idx * 2.0
        rows = [
            _bar_row(
                "BBG_NVDA",
                "NVDA",
                d,
                sec=5,
                price=nvda_px,
                vol=1000,
                high=(9999.0 if idx == 4 else nvda_px),
                settled_high=nvda_px,
            ),
            _bar_row("BBG_REN", ren_ticker, d, sec=5, price=ren_px, vol=200),
        ]
        _write_trades_1s(derived, d, rows)

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "NVDA", dt.date(2015, 12, 29), None, "BBG_NVDA"),
            MembershipInterval("SP500", "OLDX", dt.date(2015, 12, 29), prior5[3], "BBG_REN"),
            MembershipInterval("SP500", "NEWX", prior5[3], None, "BBG_REN"),
        ],
        splits=[
            SplitEvent("nvda-10-1", "BBG_NVDA", "NVDA", target_day, 0.1, 10.0),
            SplitEvent("nvda-future", "BBG_NVDA", "NVDA", dt.date(2024, 7, 1), 0.5, 2.0),
        ],
        memberships_sha256="m1",
        splits_sha256="s1",
    )

    res = build_session_levels_for_date(
        target_day,
        config=DerivedMarketDataConfig(),
        derived_storage=derived,
        refdata=refdata,
    )
    assert res.row_count == 2

    lv_path = derived.uri_for(session_levels_rel_path(target_day))
    con = duckdb.connect(":memory:")
    try:
        rows = con.sql(
            f"SELECT * FROM read_parquet('{lv_path}') ORDER BY composite_figi"
        ).fetchall()
        cols = [
            d[0]
            for d in con.execute(f"SELECT * FROM read_parquet('{lv_path}') LIMIT 0").description
        ]
    finally:
        con.close()
    by_figi = {
        dict(zip(cols, r, strict=True))["composite_figi"]: dict(zip(cols, r, strict=True))
        for r in rows
    }

    nv = by_figi["BBG_NVDA"]
    assert nv["history_td_count"] == 5
    assert nv["split_adjusted_any"] is True
    assert nv["high_1td"] == pytest.approx(120.0)
    assert nv["high_5td"] == pytest.approx(120.0)
    assert nv["low_5td"] == pytest.approx(100.0)
    assert nv["prev_close"] == pytest.approx(120.0)
    assert nv["prev_rth_vol_1td"] == pytest.approx(10_000.0)
    assert nv["avg_rth_vol_5td"] == pytest.approx(10_000.0)
    assert nv["high_20td"] is None
    assert nv["high_60td"] is None

    rn = by_figi["BBG_REN"]
    assert rn["ticker"] == "NEWX"
    assert rn["history_td_count"] == 5
    assert rn["low_5td"] == pytest.approx(50.0)
    assert rn["high_5td"] == pytest.approx(58.0)


def test_baselines_from_daily_rollups_match_fallback_losslessly(tmp_path: Path) -> None:
    massive = LocalStorage(tmp_path / "massive")
    derived_rollup = LocalStorage(tmp_path / "derived_rollup")
    derived_fallback = LocalStorage(tmp_path / "derived_fallback")

    target_day = dt.date(2024, 6, 10)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=True)
    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[MembershipInterval("SP500", "NVDA", dt.date(2015, 12, 29), None, "BBG_NVDA")],
        splits=[SplitEvent("nvda-10-1", "BBG_NVDA", "NVDA", target_day, 0.1, 10.0)],
        memberships_sha256="m1",
        splits_sha256="s1",
    )

    for idx, d in enumerate(prior5):
        sess = session_info(d)
        t0 = sess.rth_open_ts_ns
        px = 1000.0 + idx * 25.0
        raw_rel = massive_dataset_rel_path(RAW_TRADES_DATASET, d)
        dest = Path(massive.uri_for(raw_rel))
        dest.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute(
                """
                CREATE TABLE t (
                    ticker VARCHAR, sip_timestamp BIGINT, sequence_number BIGINT,
                    id VARCHAR, correction SMALLINT, price DOUBLE,
                    size UINTEGER, conditions VARCHAR
                )
                """
            )
            con.executemany(
                "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    ("NVDA", t0 + 1 * NS_PER_SECOND + 100, 1, "a", 0, px, 1000 + idx * 100, ""),
                    (
                        "NVDA", t0 + 15 * NS_PER_SECOND + 100, 2, "b", 0,
                        px + 5.0, 250 + idx * 10, "",
                    ),
                    (
                        "NVDA", t0 + 75 * NS_PER_SECOND + 100, 3, "d", 0,
                        px + 3.0, 400 + idx * 50, "",
                    ),
                    ("NVDA", t0 + 25 * NS_PER_SECOND + 100, 4, "c", 8, 9999.0, 500, ""),
                    (
                        "NVDA", sess.rth_close_ts_ns + 420 * NS_PER_SECOND, 5, "cls", 0,
                        px + 7.0, 800 + idx * 20, "8",
                    ),
                ],
            )
            con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
        finally:
            con.close()

        build_trades_1s_for_date(
            d,
            config=DerivedMarketDataConfig(),
            massive_storage=massive,
            derived_storage=derived_rollup,
            refdata=refdata,
        )
        assert derived_rollup.exists(rth_daily_summary_rel_path(d))
        assert derived_rollup.exists(tod_10s_daily_rel_path(d))

        t1s_rel = trades_1s_rel_path(d)
        derived_fallback.upload_file(Path(derived_rollup.uri_for(t1s_rel)), t1s_rel)

    cfg = DerivedMarketDataConfig()
    build_session_levels_for_date(
        target_day, config=cfg, derived_storage=derived_rollup, refdata=refdata
    )
    build_session_levels_for_date(
        target_day, config=cfg, derived_storage=derived_fallback, refdata=refdata
    )

    con = duckdb.connect(":memory:")
    try:
        lv_r = con.execute(
            f"SELECT high_1td, high_5td, low_5td, prev_close, avg_rth_vol_5td, "
            f"avg_rth_dollar_vol_5td FROM read_parquet("
            f"'{derived_rollup.uri_for(session_levels_rel_path(target_day))}')"
        ).fetchone()
        lv_f = con.execute(
            f"SELECT high_1td, high_5td, low_5td, prev_close, avg_rth_vol_5td, "
            f"avg_rth_dollar_vol_5td FROM read_parquet("
            f"'{derived_fallback.uri_for(session_levels_rel_path(target_day))}')"
        ).fetchone()
        assert lv_r == pytest.approx(lv_f, rel=1e-12)
    finally:
        con.close()


def test_session_levels_strict_td_censoring_and_early_close(tmp_path: Path) -> None:
    import math

    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 7, 5)  # 2024-07-03 (T-1) is an early-close session (12,600s)
    prior_61 = prior_trading_days(target_day, 61, exclude_early_close=False)
    poison_day = prior_61[0]  # T-61: must NEVER be included in 60td stats!
    early_day = dt.date(2024, 7, 3)
    assert early_day in prior_61[1:]

    for d in prior_61:
        if d == poison_day:
            _write_trades_1s(
                derived,
                d,
                [_bar_row("BBG_AAPL", "AAPL", d, sec=5, price=200.0, vol=9_999_999, high=9999.0)],
            )
        elif d == early_day:
            _write_trades_1s(
                derived,
                d,
                [
                    _bar_row(
                        "BBG_AAPL", "AAPL", d, sec=5, price=200.0, vol=500, high=202.0, low=198.0
                    )
                ],
            )
        else:
            _write_trades_1s(
                derived,
                d,
                [
                    _bar_row(
                        "BBG_AAPL", "AAPL", d, sec=5, price=200.0, vol=1000, high=202.0, low=198.0
                    )
                ],
            )

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[MembershipInterval("SP500", "AAPL", dt.date(2015, 1, 1), None, "BBG_AAPL")],
        splits=[],
        memberships_sha256="m1",
        splits_sha256="s1",
    )
    res = build_session_levels_for_date(
        target_day,
        config=DerivedMarketDataConfig(),
        derived_storage=derived,
        refdata=refdata,
    )
    assert res.row_count == 1
    lv_path = derived.uri_for(session_levels_rel_path(target_day))
    con = duckdb.connect(":memory:")
    try:
        row = con.execute(
            f"""
            SELECT history_td_count, calendar_td_available,
                   high_60td, avg_rth_vol_60td, vol_sample_days_60td,
                   avg_rth_vol_5td, vol_sample_days_5td,
                   avg_range_pct_20td
            FROM read_parquet('{lv_path}')
            """
        ).fetchone()
    finally:
        con.close()
    assert row is not None
    assert row[0] == 60
    assert row[1] == 60
    assert row[2] == pytest.approx(202.0)  # poison T-61 high=9999 excluded
    assert row[3] == pytest.approx(1000.0)  # early close censored inside [T-60, T-1]; no T-61!
    assert row[4] == 59
    assert row[5] == pytest.approx(1000.0)
    assert row[6] == 4  # early close censored inside [T-5, T-1]; 4 >= min_effective_days(5)
    # 19 full days at (4/200)=0.02 + 1 early close at 0.02 * sqrt(23400/12600)
    expected_range = (19 * 0.02 + 0.02 * math.sqrt(23400.0 / 12600.0)) / 20.0
    assert row[7] == pytest.approx(expected_range)


def test_session_levels_missing_t1_and_halt_inside_5td(tmp_path: Path) -> None:
    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 6, 14)
    prior_6 = prior_trading_days(target_day, 6, exclude_early_close=False)
    # prior_6[-1] = T-1 (missing), prior_6[-2] = T-2, ..., prior_6[0] = T-6 (poison)
    for idx, d in enumerate(prior_6):
        if idx == 5:  # T-1 missing/halted
            continue
        if idx == 0:  # T-6 poison
            _write_trades_1s(
                derived,
                d,
                [_bar_row("BBG_TST", "TST", d, sec=5, price=100.0, vol=5000, high=999.0, low=1.0)],
            )
        else:
            _write_trades_1s(
                derived,
                d,
                [_bar_row("BBG_TST", "TST", d, sec=5, price=100.0, vol=1000, high=105.0, low=95.0)],
            )

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[MembershipInterval("SP500", "TST", dt.date(2015, 1, 1), None, "BBG_TST")],
        splits=[],
        memberships_sha256="m1",
        splits_sha256="s1",
    )
    build_session_levels_for_date(
        target_day,
        config=DerivedMarketDataConfig(),
        derived_storage=derived,
        refdata=refdata,
    )
    lv_path = derived.uri_for(session_levels_rel_path(target_day))
    con = duckdb.connect(":memory:")
    try:
        row = con.execute(
            f"""
            SELECT prev_close, high_1td, low_1td, high_5td, low_5td, vol_sample_days_5td
            FROM read_parquet('{lv_path}')
            """
        ).fetchone()
    finally:
        con.close()
    assert row is not None
    assert row[0] is None  # T-1 missing -> never shift T-2 into prev_close
    assert row[1] is None  # high_1td NULL
    assert row[2] is None  # low_1td NULL
    assert row[3] == pytest.approx(105.0)  # 4/5 valid days >= 4; poison T-6 excluded
    assert row[4] == pytest.approx(95.0)
    assert row[5] == 4

