"""Unit tests for Stage 1A `trades_1s` SIP condition filtering & hybrid correction replay."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from candidate_pipeline.bars import RAW_TRADES_DATASET, build_trades_1s_for_date
from candidate_pipeline.calendar import NS_PER_SECOND, session_info
from candidate_pipeline.config import PipelineConfig
from candidate_pipeline.storage import (
    LocalStorage,
    massive_dataset_rel_path,
    rth_daily_summary_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from candidate_pipeline.universe import MembershipInterval, RefdataSnapshot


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
    day = dt.date(2025, 1, 2)
    sess = session_info(day)
    t0 = sess.rth_open_ts_ns  # 09:30:00.000000000 ET

    massive_storage = LocalStorage(tmp_path / "massive")
    derived_storage = LocalStorage(tmp_path / "derived")

    rows = [
        # Pre-market Form T trade (sec_since_open = -9, is_rth = False):
        # excluded from price-setting, INCLUDED in pre-market volume!
        ("AAPL", t0 - 10 * NS_PER_SECOND + 100, 1, "pm1", 0, 199.0, 50, "12"),
        # Second 1 (09:30:00.xxx -> bucket_end_ts = t0 + 1s, sec_since_open = 1, is_rth = True):
        # - Regular trade (price 200, size 100)
        # - ISO trade (14, price 201, size 300) -> price + live vol + iso_vol
        # - Odd lot (37, price 205, size 25) -> NOT price-setting, YES live vol + odd_lot_vol
        # - Official Open summary (16, price 200, size 50000) -> EXCLUDED from price & vol
        # - Average price trade (2, price 195, size 1000) -> NOT price/live vol, YES total_vol
        # - RTH Form T late print (12, price 190, size 400) -> NOT price/live vol, YES total_vol
        # - SSR indicator (60, price 200.5, size 100) -> security-state indicator, MUST PASS!
        ("AAPL", t0 + 100, 10, "t1", 0, 200.0, 100, ""),
        ("AAPL", t0 + 200, 11, "t2", 0, 201.0, 300, "14"),
        ("AAPL", t0 + 300, 12, "t3", 0, 205.0, 25, "37"),
        ("AAPL", t0 + 400, 13, "t4", 0, 200.0, 50000, "16"),
        ("AAPL", t0 + 500, 14, "t5", 0, 195.0, 1000, "2"),
        ("AAPL", t0 + 600, 15, "t6", 0, 190.0, 400, "12"),
        ("AAPL", t0 + 700, 16, "t7", 0, 200.5, 100, "60"),
        # Second 2 (sec_since_open = 2): Hybrid correction=8 (later cancelled fat-finger print!)
        # - Clean trade at 201.0 (size 100)
        # - Fat-finger trade at 250.0 (size 500), correction=8 (cancelled 40 min later, corr=10)
        ("AAPL", t0 + 1 * NS_PER_SECOND + 100, 20, "c_ok", 0, 201.0, 100, None),
        ("AAPL", t0 + 1 * NS_PER_SECOND + 200, 21, "c_bad", 8, 250.0, 500, None),
        ("AAPL", t0 + 2400 * NS_PER_SECOND + 50, 99, "c_bad", 10, 250.0, 500, None),
        # Second 3 (sec_since_open = 3): Hybrid correction=1 (later corrected!)
        # Massive puts FUTURE corrected price (210.0, size 900) on corr=1 row at sec 3,
        # and puts ORIGINAL real-time price (202.0, size 150) on corr=12 row at sec 3000!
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
        config=PipelineConfig(),
        massive_storage=massive_storage,
        derived_storage=derived_storage,
        refdata=refdata,
    )
    assert res.distinct_instruments == 1
    # Emits exactly 4 buckets: pre-market (-9), sec 1, sec 2, sec 3 (NO rows at sec 2401 or 3001!).
    assert res.row_count == 4

    out_path = derived_storage.uri_for(trades_1s_rel_path(day))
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
    assert b1["high"] == pytest.approx(201.0)  # Odd lot 205.0 did NOT set high!
    assert b1["low"] == pytest.approx(200.0)   # Avg price 195 & Form T 190 did NOT set low!
    assert b1["close"] == pytest.approx(200.5)  # SSR 60 trade passed!
    assert b1["volume"] == 525                 # 100 + 300 (ISO) + 25 (odd lot) + 100 (SSR)
    assert b1["volume"] + b1["stale_volume"] == 1925  # + 1000 (avg px) + 400 (Form T); drops 50k
    assert b1["odd_lot_volume"] == 25
    assert b1["iso_volume"] == 300
    # Nanosecond-exact lossless offset reconstruction:
    assert (b1["bucket_end_ts"] - NS_PER_SECOND) + b1["first_sip_offset_ns"] == t0 + 100
    assert (b1["bucket_end_ts"] - NS_PER_SECOND) + b1["last_sip_offset_ns"] == t0 + 700
    # Uncorrected second -> sparse settled_*_override columns are NULL (reconstruct from live).
    assert b1["has_later_corrected_trade"] is False
    assert b1["settled_high_override"] is None
    assert b1["settled_volume_override"] is None

    # Second 2 checks (hybrid correction=8):
    b2 = by_sec[2]
    assert b2["high"] == pytest.approx(250.0)                   # Live tape saw 250.0!
    assert b2["volume"] == 600                                  # Live tape saw 100 + 500!
    assert b2["settled_high_override"] == pytest.approx(201.0)  # Settled ignores cancelled 250.0!
    assert b2["settled_volume_override"] == 100
    assert b2["has_later_corrected_trade"] is True

    # Second 3 checks (hybrid correction=1 restored from correction=12):
    b3 = by_sec[3]
    assert b3["high"] == pytest.approx(202.0)  # Restored original 202.0, NOT future 210.0!
    assert b3["volume"] == 150                 # Restored original size 150, NOT future 900!
    assert b3["settled_high_override"] is None  # Excluded from settled baseline!
    assert b3["settled_volume_override"] == 0
    assert b3["has_later_corrected_trade"] is True

    # Companion settled daily rollups for fast Stage 1B baselines:
    summary_rel = rth_daily_summary_rel_path(day)
    tod10_rel = tod_10s_daily_rel_path(day)
    assert derived_storage.exists(summary_rel)
    assert derived_storage.exists(tod10_rel)

    con = duckdb.connect(":memory:")
    try:
        s_row = con.execute(
            f"SELECT composite_figi, settled_high, settled_low, settled_close, "
            f"settled_rth_volume FROM read_parquet('{derived_storage.uri_for(summary_rel)}')"
        ).fetchone()
        t_rows = con.execute(
            f"SELECT composite_figi, bin_idx, settled_volume "
            f"FROM read_parquet('{derived_storage.uri_for(tod10_rel)}')"
        ).fetchall()
    finally:
        con.close()

    assert s_row[0] == "BBG_AAPL"
    assert s_row[1] == pytest.approx(201.0)
    assert s_row[2] == pytest.approx(200.0)
    assert s_row[3] == pytest.approx(201.0)
    assert s_row[4] == 625  # 525 (sec 1) + 100 (sec 2); excludes pre-market & cancelled/corrected
    assert t_rows == [("BBG_AAPL", 0, 625)]
