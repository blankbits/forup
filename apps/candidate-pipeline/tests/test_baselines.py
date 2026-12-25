"""Unit tests for Stage 1B `session_levels` and uniform 10s `tod_volume_profiles`."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from candidate_pipeline.baselines import (
    build_session_levels_for_date,
    build_tod_volume_profiles_for_date,
)
from candidate_pipeline.calendar import NS_PER_SECOND, prior_trading_days, session_info
from candidate_pipeline.config import PipelineConfig
from candidate_pipeline.storage import (
    LocalStorage,
    session_levels_rel_path,
    tod_profiles_rel_path,
    trades_1s_rel_path,
)
from candidate_pipeline.universe import MembershipInterval, RefdataSnapshot, SplitEvent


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
    target_day = dt.date(2024, 6, 10)  # NVDA 10-for-1 split effective overnight before open!
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=False)

    # Create 5 prior days:
    # - NVDA (pre-split 1000..1200, vol=1000). On day T-1, inject a cancelled fat-finger
    #   live high=9999 with settled_high=1200 -> session_levels MUST use 1200 -> 120.0!
    # - Ticker rename: OLDX (prior days 0..2) -> NEWX (prior days 3..4 & target) sharing BBG_REN!
    for idx, d in enumerate(prior5):
        nvda_px = 1000.0 + idx * 50.0  # 1000, 1050, 1100, 1150, 1200
        ren_ticker = "OLDX" if idx < 3 else "NEWX"
        ren_px = 50.0 + idx * 2.0      # 50, 52, 54, 56, 58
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
            # Future split must be ignored on target_day!
            SplitEvent("nvda-future", "BBG_NVDA", "NVDA", dt.date(2024, 7, 1), 0.5, 2.0),
        ],
        memberships_sha256="m1",
        splits_sha256="s1",
    )

    res = build_session_levels_for_date(
        target_day,
        config=PipelineConfig(),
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
    # 1200 * 0.1 = 120.0 (cancelled 9999.0 did NOT pollute high_1td or high_5td!)
    assert nv["high_1td"] == pytest.approx(120.0)
    assert nv["high_5td"] == pytest.approx(120.0)
    assert nv["low_5td"] == pytest.approx(100.0)  # 1000 * 0.1
    assert nv["prev_close"] == pytest.approx(120.0)
    # Volume scaled by 10x (1000 * 10 = 10,000); dollar volume invariant!
    assert nv["prev_rth_vol_1td"] == pytest.approx(10_000.0)
    assert nv["avg_rth_vol_5td"] == pytest.approx(10_000.0)
    # Fewer than 20 prior days -> 20td / 60td MUST be NULL (no silent mixing).
    assert nv["high_20td"] is None
    assert nv["high_60td"] is None

    # Ticker rename continuity: OLDX (50.0) .. NEWX (58.0) seamlessly stitched on BBG_REN!
    rn = by_figi["BBG_REN"]
    assert rn["ticker"] == "NEWX"
    assert rn["history_td_count"] == 5
    assert rn["low_5td"] == pytest.approx(50.0)
    assert rn["high_5td"] == pytest.approx(58.0)


def test_tod_volume_profiles_uniform_10s_excludes_early_close_and_keeps_open_unpooled(
    tmp_path: Path,
) -> None:
    derived = LocalStorage(tmp_path / "derived")
    # 2024-12-02 follows 2024-11-29 (early close). Build 5 full prior days + the early close day.
    target_day = dt.date(2024, 12, 2)
    prior_full = prior_trading_days(target_day, 5, exclude_early_close=True)
    early_day = dt.date(2024, 11, 29)

    for idx, d in enumerate(prior_full):
        # Huge opening auction volume in bin 0 (sec=3 -> bin_end_s=10): 100_000 + idx*1000
        # Small steady volume in bin 1..3 (sec=15, 25, 35 -> bin_end_s=20, 30, 40): 100 each
        rows = [
            _bar_row("BBG_AAPL", "AAPL", d, sec=3, price=200.0, vol=100_000 + idx * 1000),
            _bar_row("BBG_AAPL", "AAPL", d, sec=15, price=200.0, vol=100),
            _bar_row("BBG_AAPL", "AAPL", d, sec=25, price=200.0, vol=100),
            _bar_row("BBG_AAPL", "AAPL", d, sec=35, price=200.0, vol=100),
        ]
        _write_trades_1s(derived, d, rows)

    # Write absurd volume on the early-close day; it MUST be excluded from TOD baseline!
    _write_trades_1s(
        derived,
        early_day,
        [_bar_row("BBG_AAPL", "AAPL", early_day, sec=15, price=200.0, vol=9_999_999)],
    )

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[MembershipInterval("SP500", "AAPL", dt.date(2015, 12, 29), None, "BBG_AAPL")],
        splits=[],
        memberships_sha256="m1",
        splits_sha256="s1",
    )

    res = build_tod_volume_profiles_for_date(
        target_day,
        config=PipelineConfig(),
        derived_storage=derived,
        refdata=refdata,
    )
    assert res.row_count == 2340  # Exact uniform 10s grid!
    assert res.history_days_used == 5

    tod_path = derived.uri_for(tod_profiles_rel_path(target_day))
    con = duckdb.connect(":memory:")
    try:
        desc = {
            r[0]: r[1]
            for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{tod_path}')").fetchall()
        }
        rows = con.execute(
            f"SELECT bin_end_s, v10s_mean_5td, v60s_mean_5td, vcum_mean_5td, sample_days_5td "
            f"FROM read_parquet('{tod_path}') WHERE bin_end_s IN (10, 20, 40, 23400) "
            f"ORDER BY bin_end_s"
        ).fetchall()
    finally:
        con.close()

    # Statistical summary columns persist as lossless DOUBLE (`float64`).
    assert desc["v10s_mean_5td"] == "DOUBLE"
    assert desc["v60s_log_std_20td"] == "DOUBLE"
    assert desc["vcum_log_mad_60td"] == "DOUBLE"

    by_bin = {int(r[0]): r for r in rows}
    # bin_end_s = 10 (opening auction): unpooled mean = 102,000; early-close 9,999,999 excluded!
    assert by_bin[10][1] == pytest.approx(102_000.0)
    assert by_bin[10][4] == 5

    # bin_end_s = 20 (09:30:11-09:30:20): NEVER contaminated by bin 0 opening auction!
    assert by_bin[20][1] == pytest.approx(100.0)

    # bin_end_s = 40 (09:30:40, 40s partial window since open!):
    # v60s_mean_5td & vcum_mean_5td both reflect exact 0..40s cumulative volume = 102,000 + 300!
    assert by_bin[40][2] == pytest.approx(102_300.0)
    assert by_bin[40][3] == pytest.approx(102_300.0)


def test_baselines_from_daily_rollups_and_on_demand_tod_match_full_grid_losslessly(
    tmp_path: Path,
) -> None:
    from candidate_pipeline.bars import RAW_TRADES_DATASET, build_trades_1s_for_date
    from candidate_pipeline.baselines import compute_tod_baselines_for_points
    from candidate_pipeline.storage import (
        massive_dataset_rel_path,
        rth_daily_summary_rel_path,
        tod_10s_daily_rel_path,
    )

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
                ],
            )
            con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
        finally:
            con.close()

        build_trades_1s_for_date(
            d,
            config=PipelineConfig(),
            massive_storage=massive,
            derived_storage=derived_rollup,
            refdata=refdata,
        )
        assert derived_rollup.exists(rth_daily_summary_rel_path(d))
        assert derived_rollup.exists(tod_10s_daily_rel_path(d))

        # Copy ONLY trades_1s (no rollups) into derived_fallback to force fallback path.
        t1s_rel = trades_1s_rel_path(d)
        derived_fallback.upload_file(Path(derived_rollup.uri_for(t1s_rel)), t1s_rel)

    cfg = PipelineConfig()
    build_session_levels_for_date(
        target_day, config=cfg, derived_storage=derived_rollup, refdata=refdata
    )
    build_session_levels_for_date(
        target_day, config=cfg, derived_storage=derived_fallback, refdata=refdata
    )
    build_tod_volume_profiles_for_date(
        target_day, config=cfg, derived_storage=derived_rollup, refdata=refdata
    )
    build_tod_volume_profiles_for_date(
        target_day, config=cfg, derived_storage=derived_fallback, refdata=refdata
    )

    # On-demand point scorer must match full-grid DOUBLE TOD profiles to 1e-12 across edge bins!
    probe_bins = [10, 20, 40, 60, 80, 300, 23400]
    on_demand_lookup, hist_days = compute_tod_baselines_for_points(
        target_day,
        {("BBG_NVDA", b) for b in probe_bins},
        config=cfg,
        derived_storage=derived_rollup,
        refdata=refdata,
    )
    assert hist_days == 5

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

        stat_cols = [
            "v10s_mean_5td", "v10s_log_mean_5td", "v10s_log_std_5td",
            "v10s_log_med_5td", "v10s_log_mad_5td",
            "v60s_mean_5td", "v60s_log_mean_5td", "v60s_log_std_5td",
            "v60s_log_med_5td", "v60s_log_mad_5td",
            "v300s_mean_5td", "v300s_log_mean_5td", "v300s_log_std_5td",
            "v300s_log_med_5td", "v300s_log_mad_5td",
            "vcum_mean_5td", "vcum_log_mean_5td", "vcum_log_std_5td",
            "vcum_log_med_5td", "vcum_log_mad_5td",
        ]
        sel = ", ".join(["bin_end_s", *stat_cols])
        bins_in = ", ".join(str(b) for b in probe_bins)
        tod_r = con.execute(
            f"SELECT {sel} FROM read_parquet("
            f"'{derived_rollup.uri_for(tod_profiles_rel_path(target_day))}') "
            f"WHERE bin_end_s IN ({bins_in}) ORDER BY bin_end_s"
        ).fetchall()
        tod_f = con.execute(
            f"SELECT {sel} FROM read_parquet("
            f"'{derived_fallback.uri_for(tod_profiles_rel_path(target_day))}') "
            f"WHERE bin_end_s IN ({bins_in}) ORDER BY bin_end_s"
        ).fetchall()
        for r_row, f_row in zip(tod_r, tod_f, strict=True):
            assert r_row[0] == f_row[0]
            assert r_row[1:] == pytest.approx(f_row[1:], rel=1e-12)
            od_stats = on_demand_lookup[("BBG_NVDA", int(r_row[0]))]
            for c_idx, c_name in enumerate(stat_cols, start=1):
                assert od_stats[c_name] == pytest.approx(r_row[c_idx], rel=1e-12)
    finally:
        con.close()
