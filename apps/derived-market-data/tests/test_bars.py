"""Unit tests for `trades_1s` SIP condition filtering, hybrid correction replay, and rollups."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest
from forup_lake.calendar import NS_PER_SECOND, session_info
from forup_lake.catalog import validate_parquet_schema
from forup_lake.paths import (
    massive_dataset_rel_path,
    rth_daily_summary_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.refdata import MembershipInterval, RefdataSnapshot
from forup_lake.storage import LocalStorage

from derived_market_data.bars import RAW_TRADES_DATASET, build_trades_1s_for_date
from derived_market_data.config import DerivedMarketDataConfig


def _write_raw_trades(
    massive_storage: LocalStorage,
    trading_date: dt.date,
    rows: list[tuple[str, int, int, str, int, float, int, str | None]],
) -> None:
    """Write synthetic `trades_v1` rows: (ticker, sip_ts, seq, id, corr, price, size, conds)."""
    rel = massive_dataset_rel_path(RAW_TRADES_DATASET, trading_date)
    dest = Path(massive_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t (
                ticker VARCHAR,
                sip_timestamp BIGINT,
                sequence_number BIGINT,
                id VARCHAR,
                correction SMALLINT,
                price DOUBLE,
                size UINTEGER,
                conditions VARCHAR
            )
            """
        )
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def test_trades_1s_sip_conditions_and_hybrid_correction_replay(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns  # 09:30:00.000000000 ET (13:30:00 UTC)

    massive_storage = LocalStorage(tmp_path / "massive")
    derived_storage = LocalStorage(tmp_path / "derived")

    rows = [
        # Pre-market Form T trade (sec_since_open = -9, is_rth = False):
        ("AAPL", t0 - 10 * NS_PER_SECOND + 100, 1, "pm1", 0, 199.0, 50, "12"),
        # Second 1 (09:30:00.xxx -> bucket_end_ts = t0 + 1s, sec_since_open = 1, is_rth = True):
        ("AAPL", t0 + 100, 10, "t1", 0, 200.0, 100, ""),
        ("AAPL", t0 + 200, 11, "t2", 0, 201.0, 300, "14"),
        ("AAPL", t0 + 300, 12, "t3", 0, 205.0, 25, "37"),
        ("AAPL", t0 + 400, 13, "t4", 0, 200.0, 50000, "16"),
        ("AAPL", t0 + 500, 14, "t5", 0, 195.0, 1000, "2"),
        ("AAPL", t0 + 600, 15, "t6", 0, 190.0, 400, "12"),
        ("AAPL", t0 + 700, 16, "t7", 0, 200.5, 100, "60"),
        # Second 2 (sec_since_open = 2): Hybrid correction=8 (later cancelled fat-finger print)
        ("AAPL", t0 + 1 * NS_PER_SECOND + 100, 20, "c_ok", 0, 201.0, 100, None),
        ("AAPL", t0 + 1 * NS_PER_SECOND + 200, 21, "c_bad", 8, 250.0, 500, None),
        ("AAPL", t0 + 2400 * NS_PER_SECOND + 50, 99, "c_bad", 10, 250.0, 500, None),
        # Second 3 (sec_since_open = 3): Hybrid correction=1 restored from correction=12
        ("AAPL", t0 + 2 * NS_PER_SECOND + 100, 30, "c_fix", 1, 210.0, 900, None),
        ("AAPL", t0 + 3000 * NS_PER_SECOND + 100, 30, "c_fix", 12, 202.0, 150, None),
        # Out-of-universe ticker must be excluded.
        ("ZZZZ", t0 + 100, 40, "z1", 0, 10.0, 1000, None),
    ]
    _write_raw_trades(massive_storage, day, rows)

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "AAPL", dt.date(2015, 12, 29), None, "BBG_AAPL"),
        ],
        splits=[],
        memberships_sha256="msha",
        splits_sha256="ssha",
    )

    res = build_trades_1s_for_date(
        day,
        config=DerivedMarketDataConfig(),
        massive_storage=massive_storage,
        derived_storage=derived_storage,
        refdata=refdata,
    )
    assert res.distinct_instruments == 1
    assert res.row_count == 4

    out_path = Path(derived_storage.uri_for(trades_1s_rel_path(day)))
    assert validate_parquet_schema(out_path, "derived.bars.trades_1s") == []

    con = duckdb.connect(":memory:")
    try:
        bars = con.sql(
            f"SELECT * FROM read_parquet('{out_path}') ORDER BY sec_since_open"
        ).fetchall()
        cols = [
            d[0]
            for d in con.execute(f"SELECT * FROM read_parquet('{out_path}') LIMIT 0").description
        ]
    finally:
        con.close()
    by_sec = {
        dict(zip(cols, r, strict=True))["sec_since_open"]: dict(zip(cols, r, strict=True))
        for r in bars
    }

    # Pre-market Form T bucket: is_rth=False, high=None, volume=50
    pm = by_sec[-9]
    assert pm["is_rth"] is False
    assert pm["high"] is None
    assert pm["volume"] == 50

    # Second 1 checks (lossless compact v3 schema):
    b1 = by_sec[1]
    assert b1["is_rth"] is True
    assert b1["open"] == pytest.approx(200.0)
    assert b1["high"] == pytest.approx(201.0)
    assert b1["low"] == pytest.approx(200.0)
    assert b1["close"] == pytest.approx(200.5)
    assert b1["volume"] == 525
    assert b1["volume"] + b1["stale_volume"] == 1925
    assert b1["odd_lot_volume"] == 25
    assert b1["iso_volume"] == 300
    assert (b1["bucket_end_ts"] - NS_PER_SECOND) + b1["first_sip_offset_ns"] == t0 + 100
    assert (b1["bucket_end_ts"] - NS_PER_SECOND) + b1["last_sip_offset_ns"] == t0 + 700
    assert b1["has_later_corrected_trade"] is False
    assert b1["settled_high_override"] is None
    assert b1["settled_volume_override"] is None

    # Second 2 checks (hybrid correction=8):
    b2 = by_sec[2]
    assert b2["high"] == pytest.approx(250.0)
    assert b2["volume"] == 600
    assert b2["settled_high_override"] == pytest.approx(201.0)
    assert b2["settled_volume_override"] == 100
    assert b2["has_later_corrected_trade"] is True

    # Second 3 checks (live replays corr=12 original; settled uses corr=1 corrected print):
    b3 = by_sec[3]
    assert b3["high"] == pytest.approx(202.0)
    assert b3["volume"] == 150
    assert b3["settled_high_override"] == pytest.approx(210.0)
    assert b3["settled_volume_override"] == 900
    assert b3["has_later_corrected_trade"] is True

    # Companion settled daily rollups:
    summary_rel = rth_daily_summary_rel_path(day)
    tod10_rel = tod_10s_daily_rel_path(day)
    assert derived_storage.exists(summary_rel)
    assert derived_storage.exists(tod10_rel)
    sum_path = Path(derived_storage.uri_for(summary_rel))
    tod_path = Path(derived_storage.uri_for(tod10_rel))
    assert validate_parquet_schema(sum_path, "derived.rollups.rth_daily_summary") == []
    assert validate_parquet_schema(tod_path, "derived.rollups.tod_10s_daily") == []

    con = duckdb.connect(":memory:")
    try:
        s_row = con.execute(
            f"SELECT composite_figi, settled_high, settled_low, settled_close, "
            f"settled_rth_volume, settled_rth_dollar_volume FROM read_parquet('{sum_path}')"
        ).fetchone()
        t_rows = con.execute(
            f"SELECT composite_figi, bin_idx, settled_volume FROM read_parquet('{tod_path}')"
        ).fetchall()
    finally:
        con.close()

    assert s_row is not None
    assert s_row[0] == "BBG_AAPL"
    assert s_row[1] == pytest.approx(210.0)
    assert s_row[2] == pytest.approx(200.0)
    assert s_row[3] == pytest.approx(210.0)
    assert s_row[4] == 1525
    # Exact settled dollar volume:
    # sec1: 100*200 + 300*201 + 25*205 + 100*200.5 = 105475
    # sec2: 100*201 = 20100
    # sec3: 900*210 = 189000
    assert s_row[5] == pytest.approx(105475.0 + 20100.0 + 189000.0)
    assert t_rows == [("BBG_AAPL", 0, 1525)]


def test_trades_1s_exact_settled_dvol_closing_auction_and_early_close(tmp_path: Path) -> None:
    day = dt.date(2024, 11, 29)  # Black Friday early close (12,600s)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    t_close = sess.rth_close_ts_ns

    massive_storage = LocalStorage(tmp_path / "massive")
    derived_storage = LocalStorage(tmp_path / "derived")

    rows = [
        # Fat-finger cancelled print in same second as legitimate trade -> exact settled dvol
        ("AAPL", t0 + 100, 1, "legit", 0, 100.0, 100, ""),
        ("AAPL", t0 + 200, 2, "fat", 8, 999.0, 10, ""),
        # Cash Sale (non-regular settlement, cond='7') must be excluded from price AND volume
        ("AAPL", t0 + 300, 7, "cash", 0, 99.0, 40, "7"),
        # Unmatched corr=1 (no corr=12 row)
        ("AAPL", t0 + 5 * NS_PER_SECOND + 100, 3, "unm", 1, 101.0, 50, ""),
        # Last RTH print before close
        ("AAPL", t_close - 100, 4, "last_rth", 0, 102.0, 200, ""),
        # Official closing auction print arriving 420s after early close (cond='8', is_rth=False)
        # Inside the widened +900s window, larger than earlier prints so it sets settled_close.
        ("AAPL", t_close + 420 * NS_PER_SECOND, 5, "cls_auc", 0, 103.5, 500, "8"),
        # Late print after close + 900s must NOT override official closing auction
        ("AAPL", t_close + 960 * NS_PER_SECOND, 6, "late_cls", 0, 120.0, 50, "8"),
    ]
    _write_raw_trades(massive_storage, day, rows)

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[MembershipInterval("SP500", "AAPL", dt.date(2015, 1, 1), None, "BBG_AAPL")],
        splits=[],
        memberships_sha256="msha",
        splits_sha256="ssha",
    )

    res = build_trades_1s_for_date(
        day,
        config=DerivedMarketDataConfig(),
        massive_storage=massive_storage,
        derived_storage=derived_storage,
        refdata=refdata,
    )
    assert res.receipt.extra["unmatched_corr1_trades"] == 1

    sum_path = Path(derived_storage.uri_for(rth_daily_summary_rel_path(day)))
    tod_path = Path(derived_storage.uri_for(tod_10s_daily_rel_path(day)))
    bars_path = derived_storage.uri_for(trades_1s_rel_path(day))
    con = duckdb.connect(":memory:")
    try:
        s_row = con.execute(
            f"SELECT settled_high, settled_low, settled_close, "
            f"settled_rth_volume, settled_rth_dollar_volume, "
            f"settled_closing_auction_volume, settled_closing_auction_dollar_volume "
            f"FROM read_parquet('{sum_path}')"
        ).fetchone()
        bars_cols = {
            str(r[0])
            for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{bars_path}')").fetchall()
        }
        unm_row = con.execute(
            f"SELECT open, high, low, close, volume, "
            f"settled_high_override, settled_volume_override, has_later_corrected_trade "
            f"FROM read_parquet('{bars_path}') WHERE sec_since_open = 6"
        ).fetchone()
        max_bin = con.execute(f"SELECT MAX(bin_idx) FROM read_parquet('{tod_path}')").fetchone()
        tod_sum = con.execute(
            f"SELECT SUM(settled_volume) FROM read_parquet('{tod_path}')"
        ).fetchone()
    finally:
        con.close()

    assert "settled_dollar_volume_override" in bars_cols
    # DMD-4: unmatched corr=1 must NOT leak settled values into live OHLCV.
    assert unm_row == (None, None, None, None, 0, 101.0, 50, True)
    assert s_row is not None
    assert s_row[0] == pytest.approx(103.5)  # Clamped to include official closing auction!
    assert s_row[1] == pytest.approx(100.0)
    assert s_row[2] == pytest.approx(103.5)
    # B3: folded closing auction (500) + continuous RTH (100 + 50 + 200 = 350) = 850
    assert s_row[3] == 850
    assert s_row[4] == pytest.approx(100 * 100.0 + 50 * 101.0 + 200 * 102.0 + 500 * 103.5)
    assert s_row[5] == 500
    assert s_row[6] == pytest.approx(500 * 103.5)
    assert tod_sum is not None and tod_sum[0] == s_row[3] - s_row[5] == 350
    assert max_bin is not None
    assert max_bin[0] < sess.session_duration_s // 10


def test_trades_1s_blocks_non_finite_mismatched_correction_pairs(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)
    t0 = session_info(day).rth_open_ts_ns
    massive_storage = LocalStorage(tmp_path / "massive")
    derived_storage = LocalStorage(tmp_path / "derived")

    rows = [
        # Live corr=12 is NaN, settled corr=1 is finite 100.0 -> live OHLC must stay NULL.
        ("AAPL", t0 + 100, 1, "nan_live", 1, 100.0, 50, ""),
        ("AAPL", t0 + 100 * NS_PER_SECOND, 1, "nan_live", 12, float("nan"), 50, ""),
        # Live corr=12 is finite 100.0, settled corr=1 is +Inf -> settled overrides must stay NULL.
        ("AAPL", t0 + NS_PER_SECOND + 100, 2, "inf_set", 1, float("inf"), 50, ""),
        ("AAPL", t0 + 101 * NS_PER_SECOND, 2, "inf_set", 12, 100.0, 50, ""),
        # Clean print in sec 3 ensures valid output parquet.
        ("AAPL", t0 + 2 * NS_PER_SECOND + 100, 3, "ok", 0, 101.0, 10, ""),
    ]
    _write_raw_trades(massive_storage, day, rows)

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[MembershipInterval("SP500", "AAPL", dt.date(2015, 1, 1), None, "BBG_AAPL")],
        splits=[],
        memberships_sha256="msha",
        splits_sha256="ssha",
    )
    build_trades_1s_for_date(
        day,
        config=DerivedMarketDataConfig(),
        massive_storage=massive_storage,
        derived_storage=derived_storage,
        refdata=refdata,
    )
    bars_path = derived_storage.uri_for(trades_1s_rel_path(day))
    con = duckdb.connect(":memory:")
    try:
        bad_rows = con.execute(
            f"""
            SELECT sec_since_open, open, high, low, close, dollar_volume,
                   settled_high_override, settled_low_override,
                   settled_close_override, settled_dollar_volume_override
            FROM read_parquet('{bars_path}')
            ORDER BY sec_since_open
            """
        ).fetchall()
    finally:
        con.close()

    by_sec = {r[0]: r[1:] for r in bad_rows}
    # sec=1: live price cols NULL (NaN filtered out), settled finite 100.0
    assert by_sec[1][:4] == (None, None, None, None)
    assert by_sec[1][5] == pytest.approx(100.0)
    assert by_sec[1][8] == pytest.approx(5000.0)
    # sec=2: live finite 100.0, settled price overrides NULL & dvol 0.0 (Inf filtered out)
    assert by_sec[2][0] == pytest.approx(100.0)
    assert by_sec[2][5:] == (None, None, None, 0.0)


def test_trades_1s_b2_b4_b5_and_corr12_null_guard(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns
    t_close = sess.rth_close_ts_ns

    massive_storage = LocalStorage(tmp_path / "massive")
    derived_storage = LocalStorage(tmp_path / "derived")
    rel = massive_dataset_rel_path(RAW_TRADES_DATASET, day)
    dest = Path(massive_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)

    rows = [
        # (ticker, sip_ts, participant_ts, exchange, seq, id, corr, price, size, conds)
        # sec 1: clean lit print + TRF stale >2s print (must go to stale_volume) + cond '35' leg
        ("AAPL", t0 + 100, t0 + 90, 11, 1, "lit_ok", 0, 100.0, 100, ""),
        ("AAPL", t0 + 200, t0 - 3 * NS_PER_SECOND, 4, 2, "trf_stale", 0, 120.0, 200, ""),
        ("AAPL", t0 + 300, t0 + 200, 4, 3, "trf_fresh", 0, 100.5, 50, ""),
        ("AAPL", t0 + 400, t0 - 5 * NS_PER_SECOND, 11, 4, "lit_lag", 0, 101.0, 25, ""),
        ("AAPL", t0 + 500, t0 + 450, 11, 5, "opt_leg", 0, 95.0, 300, "35"),
        # sec 2: corr=1 matched with corr=12 whose orig_price is NULL (#15: no lookahead leak!)
        (
            "AAPL",
            t0 + NS_PER_SECOND + 100,
            t0 + NS_PER_SECOND + 90,
            11,
            10,
            "c_null",
            1,
            105.0,
            80,
            "",
        ),
        (
            "AAPL",
            t0 + 60 * NS_PER_SECOND,
            t0 + NS_PER_SECOND + 90,
            11,
            10,
            "c_null",
            12,
            None,
            80,
            "",
        ),
        # Post-close B2: primary closing cross (size 5000 @ 102.0) vs later smaller cond='8' print
        (
            "AAPL",
            t_close + 120 * NS_PER_SECOND,
            t_close + 120 * NS_PER_SECOND,
            11,
            20,
            "ca_big",
            0,
            102.0,
            5000,
            "8",
        ),
        (
            "AAPL",
            t_close + 150 * NS_PER_SECOND,
            t_close + 150 * NS_PER_SECOND,
            12,
            21,
            "ca_sml",
            0,
            109.0,
            100,
            "8",
        ),
    ]
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t (
                ticker VARCHAR,
                sip_timestamp BIGINT,
                participant_timestamp BIGINT,
                exchange SMALLINT,
                sequence_number BIGINT,
                id VARCHAR,
                correction SMALLINT,
                price DOUBLE,
                size UINTEGER,
                conditions VARCHAR
            )
            """
        )
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()

    refdata = RefdataSnapshot(
        universe_id="SP500",
        memberships=[MembershipInterval("SP500", "AAPL", dt.date(2015, 1, 1), None, "BBG_AAPL")],
        splits=[],
        memberships_sha256="msha",
        splits_sha256="ssha",
    )
    build_trades_1s_for_date(
        day,
        config=DerivedMarketDataConfig(),
        massive_storage=massive_storage,
        derived_storage=derived_storage,
        refdata=refdata,
    )

    bars_path = derived_storage.uri_for(trades_1s_rel_path(day))
    sum_path = derived_storage.uri_for(rth_daily_summary_rel_path(day))
    con = duckdb.connect(":memory:")
    try:
        b1, b2 = con.execute(
            f"""
            SELECT sec_since_open, high, low, close, volume, stale_volume,
                   settled_high_override, settled_volume_override
            FROM read_parquet('{bars_path}')
            WHERE sec_since_open IN (1, 2)
            ORDER BY sec_since_open
            """
        ).fetchall()
        s_row = con.execute(
            f"SELECT settled_close, settled_rth_volume, settled_closing_auction_volume "
            f"FROM read_parquet('{sum_path}')"
        ).fetchone()
    finally:
        con.close()

    # sec 1: excludes trf_stale (120.0, 200) and cond='35' (95.0, 300);
    # keeps lit_ok, trf_fresh, lit_lag.
    assert b1[1] == pytest.approx(101.0)
    assert b1[2] == pytest.approx(100.0)
    assert b1[3] == pytest.approx(101.0)
    assert b1[4] == 175  # 100 + 50 + 25
    assert b1[5] == 500  # 200 (TRF stale) + 300 (cond '35')

    # sec 2: #15 guard prevents leaking corr=1 settled price (105.0) when corr=12 orig_price is NULL
    assert b2[1] is None
    assert b2[2] is None
    assert b2[3] is None
    assert b2[6] == pytest.approx(105.0)
    assert b2[7] == 80

    # B2 & B3: largest closing auction (5000 @ 102.0) wins over later smaller print (100 @ 109.0)
    assert s_row is not None
    assert s_row[0] == pytest.approx(102.0)
    assert s_row[1] == 175 + 80 + 5100
    assert s_row[2] == 5100


