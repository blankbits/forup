"""End-to-end offline 2024 tests for `level_touches`, `level_touches_nbbo`, validator, and CLI."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import replace
from pathlib import Path

import duckdb
import pytest
from forup_lake.calendar import NS_PER_SECOND, prior_trading_days, session_info
from forup_lake.paths import (
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.storage import LocalStorage

from signals.cli import main as cli_main
from signals.config import LevelTouchesConfig, SignalsConfig, StorageConfig
from signals.detectors.level_touches_nbbo import RAW_QUOTES_DATASET
from signals.runner import SignalsRunner
from signals.validate import validate_signals_dates


def _seed_refdata(refdata_root: Path) -> None:
    (refdata_root / "silver").mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE universe_memberships (
                universe_id VARCHAR, ticker VARCHAR, valid_from DATE, valid_to DATE,
                name VARCHAR, composite_figi VARCHAR, share_class_figi VARCHAR, cik VARCHAR
            );
            INSERT INTO universe_memberships VALUES
                ('SP500', 'AAPL', DATE '2015-12-29', NULL, 'Apple', 'BBG_AAPL', 'SC_A', NULL),
                ('SP500', 'MSFT', DATE '2015-12-29', NULL, 'Microsoft', 'BBG_MSFT', 'SC_M', NULL);
            """
        )
        mem_out = refdata_root / "silver" / "universe_memberships.parquet"
        con.execute(f"COPY universe_memberships TO '{mem_out}' (FORMAT PARQUET)")
        con.execute(
            """
            CREATE TABLE splits (
                split_id VARCHAR, composite_figi VARCHAR, ticker VARCHAR, execution_date DATE,
                split_from DOUBLE, split_to DOUBLE, split_ratio DOUBLE,
                price_factor DOUBLE, volume_factor DOUBLE, adjustment_type VARCHAR,
                vendor_historical_adjustment_factor DOUBLE, figi_resolution_source VARCHAR,
                validation_status VARCHAR, observed_price_jump_ratio DOUBLE, source VARCHAR
            );
            """
        )
        con.execute(
            f"COPY splits TO '{refdata_root / 'silver' / 'splits.parquet'}' (FORMAT PARQUET)"
        )
    finally:
        con.close()


def _write_trades_1s(
    derived_storage: LocalStorage,
    day: dt.date,
    rows: list[tuple[str, str, int, float, int, int, int, bool]],
) -> None:
    """Write synthetic v3 `trades_1s` rows: (figi, ticker, sec, px, vol, iso_vol, odd_vol, corr)."""
    rel = trades_1s_rel_path(day)
    dest = Path(derived_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    open_ns = session_info(day).rth_open_ts_ns
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE b (
                composite_figi VARCHAR, ticker VARCHAR, bucket_end_ts BIGINT,
                sec_since_open INTEGER, is_rth BOOLEAN,
                first_sip_offset_ns UINTEGER, last_sip_offset_ns UINTEGER,
                open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
                volume BIGINT, dollar_volume DOUBLE, stale_volume BIGINT,
                trade_count UINTEGER, price_eligible_count UINTEGER,
                odd_lot_volume BIGINT, iso_volume BIGINT,
                has_opening_print BOOLEAN, has_closing_print BOOLEAN,
                settled_high_override DOUBLE, settled_low_override DOUBLE,
                settled_close_override DOUBLE, settled_volume_override BIGINT,
                settled_dollar_volume_override DOUBLE,
                has_later_corrected_trade BOOLEAN
            )
            """
        )
        formatted = [
            (
                figi,
                sym,
                open_ns + sec * NS_PER_SECOND,
                sec,
                True,
                0,
                0,
                px,
                px,
                px,
                px,
                vol,
                float(px * vol),
                0,
                1,
                1,
                odd_vol,
                iso_vol,
                sec == 1,
                False,
                None,
                None,
                None,
                None,
                None,
                corr,
            )
            for figi, sym, sec, px, vol, iso_vol, odd_vol, corr in rows
        ]
        con.executemany(
            "INSERT INTO b VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            formatted,
        )
        con.execute(f"COPY b TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def _write_tod_10s(
    derived_storage: LocalStorage,
    day: dt.date,
    rows: list[tuple[str, int, int]],
) -> None:
    """Write synthetic `tod_10s_daily` rows: (figi, bin_idx, settled_volume)."""
    rel = tod_10s_daily_rel_path(day)
    dest = Path(derived_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE r (
                trading_date DATE, composite_figi VARCHAR,
                bin_idx SMALLINT, settled_volume BIGINT
            )
            """
        )
        con.executemany(
            "INSERT INTO r VALUES (?, ?, ?, ?)",
            [(day, figi, b_idx, vol) for figi, b_idx, vol in rows],
        )
        con.execute(f"COPY r TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def _write_session_levels(
    derived_storage: LocalStorage,
    day: dt.date,
    rows: list[tuple[str, str, float, dt.date, float, dt.date, float, dt.date, float]],
) -> None:
    """Write `session_levels`: (figi, sym, hi1, hi1_dt, hi5, hi5_dt, lo1, lo1_dt, prev_close)."""
    rel = session_levels_rel_path(day)
    dest = Path(derived_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    sess = session_info(day)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE sl (
                trading_date DATE, composite_figi VARCHAR, ticker VARCHAR,
                rth_open_ts_ns BIGINT, rth_close_ts_ns BIGINT,
                session_duration_s INTEGER, is_early_close BOOLEAN,
                history_td_count SMALLINT, prev_close DOUBLE,
                high_1td DOUBLE, high_1td_date DATE,
                low_1td DOUBLE, low_1td_date DATE,
                high_5td DOUBLE, high_5td_date DATE,
                low_5td DOUBLE, low_5td_date DATE,
                high_20td DOUBLE, high_20td_date DATE,
                low_20td DOUBLE, low_20td_date DATE,
                high_60td DOUBLE, high_60td_date DATE,
                low_60td DOUBLE, low_60td_date DATE,
                avg_range_pct_20td DOUBLE, split_adjusted_any BOOLEAN
            )
            """
        )
        con.executemany(
            "INSERT INTO sl VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                (
                    day,
                    figi,
                    sym,
                    sess.rth_open_ts_ns,
                    sess.rth_close_ts_ns,
                    sess.session_duration_s,
                    sess.is_early_close,
                    5,
                    prev_close,
                    hi1,
                    hi1_dt,
                    lo1,
                    lo1_dt,
                    hi5,
                    hi5_dt,
                    lo1,
                    lo1_dt,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    0.02,
                    False,
                )
                for figi, sym, hi1, hi1_dt, hi5, hi5_dt, lo1, lo1_dt, prev_close in rows
            ],
        )
        con.execute(f"COPY sl TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def _write_quotes(
    massive_storage: LocalStorage,
    day: dt.date,
    rows: list[tuple[str, int, int, float, int, float, int, int, bool]],
) -> None:
    rel = massive_dataset_rel_path(RAW_QUOTES_DATASET, day)
    dest = Path(massive_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE q (
                ticker VARCHAR, bucket_end_ts BIGINT, last_sip_timestamp BIGINT,
                bid_price DOUBLE, bid_size UINTEGER, ask_price DOUBLE, ask_size UINTEGER,
                quote_updates UINTEGER, is_locked BOOLEAN
            )
            """
        )
        con.executemany("INSERT INTO q VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY q TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def test_end_to_end_level_touches_collapse_tod_nbbo_and_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _seed_refdata(tmp_path / "refdata")
    massive = LocalStorage(tmp_path / "massive")
    derived = LocalStorage(tmp_path / "derived")

    target_day = dt.date(2024, 6, 14)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=True)
    for idx, d in enumerate(prior5):
        _write_tod_10s(
            derived,
            d,
            [
                ("BBG_AAPL", 0, 100),
                ("BBG_AAPL", 9, 100),
                ("BBG_AAPL", 19, 100 + idx * 10),
                ("BBG_MSFT", 0, 100),
            ],
        )

    _write_session_levels(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 105.0, prior5[-1], 105.0, prior5[-1], 99.0, prior5[0], 104.0),
            ("BBG_MSFT", "MSFT", 204.0, prior5[-1], 204.0, prior5[-1], 195.0, prior5[0], 203.0),
        ],
    )
    _write_trades_1s(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 10, 103.0, 50, 0, 0, False),
            ("BBG_AAPL", "AAPL", 100, 104.0, 500, 0, 0, False),
            ("BBG_AAPL", "AAPL", 200, 105.5, 5000, 5000, 0, False),
            # Second touch at sec=250 must NOT fire in retouch_mode='none'.
            ("BBG_AAPL", "AAPL", 250, 106.0, 100, 0, 0, False),
            # MSFT gaps beyond 1td_high & 5td_high at sec=1 with correction sensitivity flag.
            ("BBG_MSFT", "MSFT", 1, 206.0, 300, 0, 0, True),
        ],
    )

    t0 = session_info(target_day).rth_open_ts_ns
    _write_quotes(
        massive,
        target_day,
        [
            (
                "AAPL",
                t0 + 200 * NS_PER_SECOND,
                t0 + 200 * NS_PER_SECOND - 5_000_000,
                105.40,
                400,
                105.60,
                100,
                12,
                False,
            ),
            # Future quote at sec=201 MUST NOT be joined!
            (
                "AAPL",
                t0 + 201 * NS_PER_SECOND,
                t0 + 201 * NS_PER_SECOND - 1_000_000,
                109.00,
                100,
                109.10,
                100,
                5,
                False,
            ),
        ],
    )

    config = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    runner = SignalsRunner(config)

    summaries = runner.run_detectors(["level_touches", "level_touches_nbbo"], [target_day])
    assert all(s.failed == 0 and s.built == 1 for s in summaries)

    # Idempotency check: re-run skips cleanly.
    rerun = runner.run_detectors(["all"], [target_day])
    assert all(s.built == 0 and s.skipped == 1 and s.failed == 0 for s in rerun)

    cand_path = runner.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        rows = con.sql(
            f"SELECT * FROM read_parquet('{cand_path}') ORDER BY composite_figi, signal_ts_ns"
        ).fetchall()
        cols = [
            d[0]
            for d in con.execute(f"SELECT * FROM read_parquet('{cand_path}') LIMIT 0").description
        ]
    finally:
        con.close()

    assert len(rows) == 2
    by_figi = {
        dict(zip(cols, r, strict=True))["composite_figi"]: dict(zip(cols, r, strict=True))
        for r in rows
    }

    a = by_figi["BBG_AAPL"]
    assert a["sec_since_open"] == 200
    assert a["rth_open_sec_since_open"] == 10
    assert a["level_side"] == "high"
    assert a["approach_side"] == "from_below"
    assert a["levels_touched"] == ["1td_high", "5td_high"]
    assert a["max_window_td"] == 5
    assert a["level_count_touched"] == 2
    assert a["primary_level_price"] == pytest.approx(105.0)
    assert a["vol_10s"] == 5000
    assert a["vol_60s"] == 5000
    assert a["vol_300s"] == 5550
    assert a["cum_vol"] == 5550
    assert a["iso_vol_frac_60s"] == pytest.approx(1.0)
    assert a["vol_z_10s_5td"] is not None and a["vol_z_10s_5td"] > 2.0
    assert a["local_burst_10s_vs_300s_z"] is not None and a["local_burst_10s_vs_300s_z"] > 2.0
    assert a["has_later_corrected_trade"] is False

    m = by_figi["BBG_MSFT"]
    assert m["sec_since_open"] == 1
    assert m["rth_open_sec_since_open"] == 1
    assert m["approach_side"] == "gapped_beyond"
    assert m["levels_touched"] == ["1td_high", "5td_high"]
    assert m["has_later_corrected_trade"] is True
    assert m["vol_z_10s_5td"] is None
    assert m["vol_rz_10s_5td"] is None
    assert m["vol_z_60s_5td"] is None
    assert m["vol_z_300s_5td"] is None
    assert m["rvol_60s_20td"] is None

    nbbo_path = runner.signals_storage.uri_for(nbbo_features_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        nb_rows = con.sql(
            f"SELECT composite_figi, signal_ts_ns, quote_bucket_end_ts, bid_price, ask_price, "
            f"mid_price, bid_ask_imbalance FROM read_parquet('{nbbo_path}') "
            f"ORDER BY composite_figi"
        ).fetchall()
    finally:
        con.close()
    assert len(nb_rows) == 2
    a_nb = nb_rows[0]
    assert a_nb[0] == "BBG_AAPL"
    assert a_nb[2] == a_nb[1]  # Exact causal sec=200 quote, never future sec=201!
    assert a_nb[3] == pytest.approx(105.40)
    assert a_nb[4] == pytest.approx(105.60)
    assert a_nb[5] == pytest.approx(105.50)
    assert a_nb[6] == pytest.approx((400 - 100) / 500)

    # Validation passes on built day, and catches missing day when require_exists=True.
    ok_report = validate_signals_dates(
        [target_day], config=config, signals_storage=runner.signals_storage
    )
    assert ok_report.ok, f"Unexpected validation issues: {ok_report.issues}"

    missing_report = validate_signals_dates(
        [dt.date(2024, 6, 13)],
        config=config,
        signals_storage=runner.signals_storage,
        require_exists=True,
    )
    assert not missing_report.ok
    assert all(i.rule == "missing_output" for i in missing_report.issues)

    # CLI smoke checks.
    assert cli_main(["list-detectors"]) == 0
    assert cli_main(["--storage-uri", str(tmp_path), "status"]) == 0
    assert (
        cli_main(
            [
                "--storage-uri",
                str(tmp_path),
                "run",
                "--dry-run",
                "--dates",
                target_day.isoformat(),
            ]
        )
        == 0
    )
    assert (
        cli_main(
            ["--storage-uri", str(tmp_path), "validate", "--dates", target_day.isoformat()]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        cli_main(
            [
                "--storage-uri",
                str(tmp_path),
                "validate",
                "--dates",
                target_day.isoformat(),
                "--format",
                "json",
            ]
        )
        == 0
    )
    val_json = json.loads(capsys.readouterr().out)
    assert val_json["ok"] is True
    assert val_json["dates_checked"] == 1


def test_cooldown_retouch_and_from_above_pullback(tmp_path: Path) -> None:
    _seed_refdata(tmp_path / "refdata")
    derived = LocalStorage(tmp_path / "derived")

    target_day = dt.date(2024, 6, 14)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=True)
    for d in prior5:
        _write_tod_10s(derived, d, [("BBG_AAPL", 0, 100), ("BBG_AAPL", 8, 100)])

    _write_session_levels(
        derived,
        target_day,
        [("BBG_AAPL", "AAPL", 100.0, prior5[-1], 100.0, prior5[-1], 95.0, prior5[0], 99.0)],
    )
    _write_trades_1s(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 1, 102.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 10, 102.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 80, 102.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 90, 99.9, 200, 0, 0, False),
        ],
    )

    config = SignalsConfig(
        storage=StorageConfig(root_uri=str(tmp_path)),
        level_touches=replace(
            LevelTouchesConfig(),
            retouch_mode="cooldown",
            retouch_excursion_bps=25.0,
            retouch_cooldown_s=60,
        ),
    )
    runner = SignalsRunner(config)
    summary = runner.run_detector("level_touches", [target_day])
    assert summary.failed == 0 and summary.built == 1

    cand_path = runner.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        rows = con.sql(
            f"SELECT sec_since_open, level_side, approach_side, touch_rank, "
            f"is_first_touch_max_window, overshoot_bps, rth_open_sec_since_open "
            f"FROM read_parquet('{cand_path}') ORDER BY sec_since_open"
        ).fetchall()
    finally:
        con.close()

    assert len(rows) == 2
    assert rows[0][:5] == (1, "high", "gapped_beyond", 1, True)
    assert rows[0][5] == pytest.approx(200.0)
    assert rows[0][6] == 1
    assert rows[1][:5] == (90, "high", "from_above", 2, False)
    assert rows[1][5] == pytest.approx(10.0)
    assert rows[1][6] == 1


def test_nbbo_excludes_premarket_invalid_quotes_and_flags_stale(tmp_path: Path) -> None:
    _seed_refdata(tmp_path / "refdata")
    massive = LocalStorage(tmp_path / "massive")
    derived = LocalStorage(tmp_path / "derived")

    target_day = dt.date(2024, 6, 14)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=True)
    for d in prior5:
        _write_tod_10s(derived, d, [("BBG_AAPL", 0, 100), ("BBG_MSFT", 0, 100)])

    _write_session_levels(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 105.0, prior5[-1], 105.0, prior5[-1], 99.0, prior5[0], 104.0),
            ("BBG_MSFT", "MSFT", 204.0, prior5[-1], 204.0, prior5[-1], 195.0, prior5[0], 203.0),
        ],
    )
    _write_trades_1s(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 10, 105.0, 100, 0, 0, False),
            ("BBG_MSFT", "MSFT", 5, 205.0, 100, 0, 0, False),
        ],
    )

    t0 = session_info(target_day).rth_open_ts_ns
    _write_quotes(
        massive,
        target_day,
        [
            # Pre-market quote at exact RTH open boundary MUST be excluded.
            ("MSFT", t0, t0 - 1_000_000, 204.0, 100, 204.1, 100, 1, False),
            # Valid fresh quote for AAPL at sec=9.
            (
                "AAPL",
                t0 + 9 * NS_PER_SECOND,
                t0 + 9 * NS_PER_SECOND - 500_000_000,
                104.9,
                100,
                105.1,
                100,
                4,
                False,
            ),
            # Crossed quote at sec=10 MUST be excluded so sec=9 is selected instead.
            (
                "AAPL",
                t0 + 10 * NS_PER_SECOND,
                t0 + 10 * NS_PER_SECOND - 100_000_000,
                106.0,
                100,
                105.0,
                100,
                2,
                False,
            ),
            # Zero-bid quote at sec=10 MUST also be excluded.
            (
                "AAPL",
                t0 + 10 * NS_PER_SECOND,
                t0 + 10 * NS_PER_SECOND - 50_000_000,
                0.0,
                100,
                105.1,
                100,
                2,
                False,
            ),
            # Stale RTH quote for MSFT (age 20,000 ms > 15,000 ms) MUST be flagged stale.
            (
                "MSFT",
                t0 + 5 * NS_PER_SECOND,
                t0 + 5 * NS_PER_SECOND - 20_000 * 1_000_000,
                204.9,
                100,
                205.1,
                100,
                1,
                False,
            ),
        ],
    )

    config = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    runner = SignalsRunner(config)
    summaries = runner.run_detectors(["level_touches", "level_touches_nbbo"], [target_day])
    assert all(s.failed == 0 and s.built == 1 for s in summaries)

    nbbo_path = runner.signals_storage.uri_for(nbbo_features_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        rows = con.sql(
            f"SELECT composite_figi, quote_bucket_end_ts, bid_price, ask_price, "
            f"quote_age_ms, is_stale_quote FROM read_parquet('{nbbo_path}') "
            f"ORDER BY composite_figi"
        ).fetchall()
    finally:
        con.close()

    assert len(rows) == 2
    a_row, m_row = rows
    # Under H1 tombstone semantics, the zero-bid quote at sec=10 supersedes sec=9 and
    # blocks carry-forward, producing NULL quote fields and is_stale_quote=True.
    assert a_row[0] == "BBG_AAPL"
    assert a_row[1] is None
    assert a_row[2] is None
    assert a_row[3] is None
    assert a_row[4] is None
    assert a_row[5] is True

    assert m_row[0] == "BBG_MSFT"
    assert m_row[1] == t0 + 5 * NS_PER_SECOND
    assert m_row[4] == pytest.approx(20_000.0)
    assert m_row[5] is True

    ok_report = validate_signals_dates(
        [target_day], config=config, signals_storage=runner.signals_storage
    )
    assert ok_report.ok, f"Unexpected validation issues: {ok_report.issues}"


def test_tod_lerp_unscaled_opening_cum_rvol_and_event_id_parity(tmp_path: Path) -> None:
    _seed_refdata(tmp_path / "refdata")
    massive = LocalStorage(tmp_path / "massive")
    derived = LocalStorage(tmp_path / "derived")

    target_day = dt.date(2024, 6, 14)
    prior20 = prior_trading_days(target_day, 20, exclude_early_close=True)
    for d in prior20:
        _write_tod_10s(
            derived,
            d,
            [
                # AAPL: bin 0 has 1000, bin 1 has 100 -> sec=1 cum_rvol_20td = 1000 / 1000 = 1.0
                # (would be 10.0 if multiplied by alpha = 0.1!).
                ("BBG_AAPL", 0, 1000),
                ("BBG_AAPL", 1, 100),
                # MSFT: bin 0=100000 (opening auction) must NOT bleed into sec=11 (bin 1)!
                # Bin 1 varies slightly across days so std > 0 and vol_z_10s_20td is finite.
                ("BBG_MSFT", 0, 100_000),
                ("BBG_MSFT", 1, 100 + (d.day % 2) * 10),
                ("BBG_MSFT", 2, 100),
                ("BBG_MSFT", 3, 100),
                ("BBG_MSFT", 4, 100),
                ("BBG_MSFT", 5, 100),
                ("BBG_MSFT", 6, 100),
            ],
        )

    _write_session_levels(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 105.0, prior20[-1], 105.0, prior20[-1], 99.0, prior20[0], 104.0),
            ("BBG_MSFT", "MSFT", 205.0, prior20[-1], 205.0, prior20[-1], 195.0, prior20[0], 203.0),
        ],
    )
    _write_trades_1s(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 1, 106.0, 1000, 0, 0, False),
            ("BBG_MSFT", "MSFT", 11, 206.0, 180, 0, 0, False),
        ],
    )
    t0 = session_info(target_day).rth_open_ts_ns
    _write_quotes(
        massive,
        target_day,
        [
            ("AAPL", t0 + NS_PER_SECOND, t0 + 900_000_000, 105.9, 10, 106.1, 10, 1, False),
            ("MSFT", t0 + 11 * NS_PER_SECOND, t0 + 10_900_000_000, 205.9, 10, 206.1, 10, 1, False),
        ],
    )

    config = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    runner = SignalsRunner(config)
    summaries = runner.run_detectors(["level_touches", "level_touches_nbbo"], [target_day])
    assert all(s.failed == 0 and s.built == 1 for s in summaries)

    cand_path = runner.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        rows = con.sql(
            f"""
            SELECT composite_figi, sec_since_open, cum_rvol_20td,
                   vol_z_10s_20td, rvol_60s_20td
            FROM read_parquet('{cand_path}')
            ORDER BY composite_figi
            """
        ).fetchall()
    finally:
        con.close()

    a_row, m_row = rows
    assert a_row[0] == "BBG_AAPL" and a_row[1] == 1
    assert a_row[2] == pytest.approx(1.0)
    assert a_row[3] is None
    assert a_row[4] is None

    assert m_row[0] == "BBG_MSFT" and m_row[1] == 11
    # Opening-auction bin 0 (100,000) is excluded, so vol_10s=180 vs bin 1 (~105) is strongly > 0.
    assert m_row[3] is not None and m_row[3] > 2.0
    assert m_row[4] is None

    # Corrupt NBBO event_id so FULL OUTER JOIN parity check catches mismatch.
    nbbo_path = runner.signals_storage.uri_for(nbbo_features_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE nb AS SELECT * FROM read_parquet('{nbbo_path}');
            DELETE FROM nb WHERE composite_figi = 'BBG_MSFT';
            COPY nb TO '{nbbo_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()

    bad_report = validate_signals_dates(
        [target_day], config=config, signals_storage=runner.signals_storage
    )
    assert not bad_report.ok
    assert any(i.rule == "event_id_parity" for i in bad_report.issues)


def test_nbbo_enrichment_v4_tombstone_blocks_carry_forward_and_validates(tmp_path: Path) -> None:
    _seed_refdata(tmp_path / "refdata")
    massive = LocalStorage(tmp_path / "massive")
    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 6, 14)
    prior_day = dt.date(2024, 6, 13)
    t0 = session_info(target_day).rth_open_ts_ns

    _write_session_levels(
        derived,
        target_day,
        [("BBG_AAPL", "AAPL", 105.0, prior_day, 105.0, prior_day, 95.0, prior_day, 100.0)],
    )
    _write_trades_1s(
        derived,
        target_day,
        [("BBG_AAPL", "AAPL", 10, 105.0, 100, 0, 0, False)],
    )

    # Write a v4 quotes_v1 file with is_valid_nbbo: valid at sec=8, tombstone at sec=9.
    rel = massive_dataset_rel_path("us_stocks_sip/quotes_v1", target_day)
    q_path = Path(massive.uri_for(rel))
    q_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE q (
                ticker VARCHAR, bucket_end_ts BIGINT, last_sip_timestamp BIGINT,
                bid_price DOUBLE, bid_size UINTEGER, ask_price DOUBLE, ask_size UINTEGER,
                bid_exchange SMALLINT, ask_exchange SMALLINT, tape TINYINT,
                quote_updates UINTEGER, is_locked BOOLEAN, is_valid_nbbo BOOLEAN
            );
            INSERT INTO q VALUES
                ('AAPL', {t0 + 8 * NS_PER_SECOND}, {t0 + 8 * NS_PER_SECOND - 100_000_000},
                 104.9, 10, 105.1, 10, 11, 12, 3, 2, false, true),
                ('AAPL', {t0 + 9 * NS_PER_SECOND}, {t0 + 9 * NS_PER_SECOND - 100_000_000},
                 NULL, NULL, NULL, NULL, NULL, NULL, 3, 0, false, false);
            COPY q TO '{q_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()

    config = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    runner = SignalsRunner(config)
    summaries = runner.run_detectors(["level_touches", "level_touches_nbbo"], [target_day])
    assert all(s.failed == 0 and s.built == 1 for s in summaries)

    nbbo_path = runner.signals_storage.uri_for(nbbo_features_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        row = con.execute(
            f"SELECT quote_bucket_end_ts, bid_price, ask_price, quote_age_ms, is_stale_quote "
            f"FROM read_parquet('{nbbo_path}')"
        ).fetchone()
    finally:
        con.close()
    assert row == (None, None, None, None, True)

    ok_report = validate_signals_dates(
        [target_day], config=config, signals_storage=runner.signals_storage
    )
    assert ok_report.ok, ok_report.issues

    # Corrupt bid_ask_imbalance & is_stale_quote -> validator must flag it (M2).
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE nb AS SELECT * FROM read_parquet('{nbbo_path}');
            UPDATE nb SET bid_ask_imbalance = 2.0, is_stale_quote = false;
            COPY nb TO '{nbbo_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()
    bad_nbbo = validate_signals_dates(
        [target_day], config=config, signals_storage=runner.signals_storage
    )
    assert any(i.rule == "strict_nbbo_causality" for i in bad_nbbo.issues)

    # NULL is_stale_quote must also be caught via IS DISTINCT FROM (not silently skipped).
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE nb AS SELECT * FROM read_parquet('{nbbo_path}');
            UPDATE nb SET bid_ask_imbalance = NULL, is_stale_quote = NULL;
            COPY nb TO '{nbbo_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()
    null_stale_nbbo = validate_signals_dates(
        [target_day], config=config, signals_storage=runner.signals_storage
    )
    assert any(i.rule == "strict_nbbo_causality" for i in null_stale_nbbo.issues)

    # Corrupt level_touches sec_since_open -> validator must flag it (M2).
    cand_path = runner.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE cd AS SELECT * FROM read_parquet('{cand_path}');
            UPDATE cd SET sec_since_open = 99999, odd_lot_vol_frac_60s = 1.5;
            COPY cd TO '{cand_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()
    bad_cand = validate_signals_dates(
        [target_day], config=config, signals_storage=runner.signals_storage
    )
    assert any(i.rule == "structural_invariants" for i in bad_cand.issues)


def test_cooldown_rearms_after_bar_and_checks_full_range(tmp_path: Path) -> None:
    from signals.config import LevelTouchesConfig

    _seed_refdata(tmp_path / "refdata")
    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 6, 14)
    prior_day = dt.date(2024, 6, 13)
    t0 = session_info(target_day).rth_open_ts_ns
    _write_session_levels(
        derived,
        target_day,
        [("BBG_AAPL", "AAPL", 100.0, prior_day, 100.0, prior_day, 90.0, prior_day, 95.0)],
    )

    # Write trades_1s with explicit (open, high, low, close) bars:
    # sec=1: touches 100.0 -> fires touch #1, disarms.
    # sec=10: bar is [99.8, 99.9] (close away by 10 bps, wait: excursion=10 bps => 100*0.999=99.9)
    #   actually make [99.95, 99.85] -> high=99.95 is only 5 bps away => MUST reset away_since!
    # sec=20: bar is [98.0, 99.0] -> full range >= 100 bps away, starts away_since=20.
    # sec=30: bar is [98.0, 100.0] -> touches 100.0 on the bar that WOULD complete cooldown=10s!
    #   Because cooldown runs AFTER touch eval, MUST NOT fire on sec=30; re-arm resets.
    # sec=31: [98.0, 99.0] -> starts away_since=31
    # sec=41: [98.0, 99.0] -> completes cooldown=10s, arms at end of bar 41.
    # sec=42: [99.5, 100.1] -> fires touch #2!
    rel = trades_1s_rel_path(target_day)
    path = Path(derived.uri_for(rel))
    path.parent.mkdir(parents=True, exist_ok=True)
    bars = [
        (1, 99.5, 100.0, 99.5, 99.9),
        (10, 99.85, 99.95, 99.85, 99.85),  # close >= 10bps away, high only 5bps away
        (20, 98.5, 99.0, 98.0, 98.5),
        (30, 98.5, 100.0, 98.0, 98.5),  # hits level before re-arm -> must NOT fire
        (31, 98.5, 99.0, 98.0, 98.5),
        (41, 98.5, 99.0, 98.0, 98.5),
        (42, 99.5, 100.1, 99.5, 100.0),
    ]
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE b (
                composite_figi VARCHAR, ticker VARCHAR, bucket_end_ts BIGINT,
                sec_since_open INTEGER, is_rth BOOLEAN, first_sip_offset_ns UINTEGER,
                last_sip_offset_ns UINTEGER, open DOUBLE, high DOUBLE, low DOUBLE,
                close DOUBLE, volume BIGINT, dollar_volume DOUBLE, stale_volume BIGINT,
                trade_count UINTEGER, price_eligible_count UINTEGER, odd_lot_volume BIGINT,
                iso_volume BIGINT, has_opening_print BOOLEAN, has_closing_print BOOLEAN,
                settled_high_override DOUBLE, settled_low_override DOUBLE,
                settled_close_override DOUBLE, settled_volume_override BIGINT,
                settled_dollar_volume_override DOUBLE, has_later_corrected_trade BOOLEAN
            )
            """
        )
        con.executemany(
            "INSERT INTO b VALUES (" + ", ".join("?" for _ in range(26)) + ")",
            [
                (
                    "BBG_AAPL",
                    "AAPL",
                    t0 + sec * NS_PER_SECOND,
                    sec,
                    True,
                    0,
                    0,
                    o,
                    h,
                    low,
                    c,
                    100,
                    c * 100.0,
                    0,
                    1,
                    1,
                    0,
                    0,
                    sec == 1,
                    False,
                    None,
                    None,
                    None,
                    None,
                    None,
                    False,
                )
                for sec, o, h, low, c in bars
            ],
        )
        con.execute(f"COPY b TO '{path}' (FORMAT PARQUET)")
    finally:
        con.close()

    cfg = SignalsConfig(
        storage=StorageConfig(root_uri=str(tmp_path)),
        level_touches=LevelTouchesConfig(
            retouch_mode="cooldown",
            retouch_excursion_bps=10.0,
            retouch_cooldown_s=10,
        ),
    )
    runner = SignalsRunner(cfg)
    summaries = runner.run_detectors(["level_touches"], [target_day])
    assert summaries[0].failed == 0
    cand_path = runner.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        secs = [
            r[0]
            for r in con.sql(
                f"SELECT sec_since_open FROM read_parquet('{cand_path}') ORDER BY sec_since_open"
            ).fetchall()
        ]
    finally:
        con.close()
    assert secs == [1, 42]


def test_cooldown_resets_away_since_on_cross_level_jump(tmp_path: Path) -> None:
    _seed_refdata(tmp_path / "refdata")
    derived = LocalStorage(tmp_path / "derived")

    target_day = dt.date(2024, 6, 14)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=True)
    for d in prior5:
        _write_tod_10s(derived, d, [("BBG_AAPL", 0, 100)])

    _write_session_levels(
        derived,
        target_day,
        [("BBG_AAPL", "AAPL", 100.0, prior5[-1], 100.0, prior5[-1], 90.0, prior5[0], 99.0)],
    )
    # Cooldown=10s, excursion=10bps (0.10).
    # sec 1: touch high=100.0 (disarmed)
    # sec 2: away BELOW at 99.0 -> away_since=2, away_side="below"
    # sec 15: jumps ABOVE at 101.0 without trading inside band -> must reset away_since=15,
    #         away_side="above" (NOT re-arm at sec 15!)
    # sec 16: returns to 100.0 -> still disarmed!
    # sec 20: away ABOVE at 101.0 -> away_since=20, away_side="above"
    # sec 30: still away ABOVE at 101.0 -> re-arms!
    # sec 31: touches 100.0 -> second touch emitted!
    _write_trades_1s(
        derived,
        target_day,
        [
            ("BBG_AAPL", "AAPL", 1, 100.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 2, 99.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 15, 101.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 16, 100.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 20, 101.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 30, 101.0, 100, 0, 0, False),
            ("BBG_AAPL", "AAPL", 31, 100.0, 100, 0, 0, False),
        ],
    )

    cfg = SignalsConfig(
        storage=StorageConfig(root_uri=str(tmp_path)),
        level_touches=LevelTouchesConfig(
            retouch_mode="cooldown",
            retouch_excursion_bps=10.0,
            retouch_cooldown_s=10,
        ),
    )
    runner = SignalsRunner(cfg)
    summaries = runner.run_detectors(["level_touches"], [target_day])
    assert summaries[0].failed == 0
    cand_path = runner.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        secs = [
            r[0]
            for r in con.sql(
                f"SELECT sec_since_open FROM read_parquet('{cand_path}') ORDER BY sec_since_open"
            ).fetchall()
        ]
    finally:
        con.close()
    assert secs == [1, 31]


def test_signals_cli_cancel_config_validation_and_schema_drift_early_return(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import argparse

    from signals import cli as sig_cli
    from signals.config import load_config
    from signals.detectors.level_touches import LevelTouchesDetector
    from signals.detectors.level_touches_nbbo import LevelTouchesNbboDetector
    from signals.runner import DetectorRunSummary

    # 1. CLI returns 143 when cancelled.
    monkeypatch.setattr(
        sig_cli.SignalsRunner,
        "run_detectors",
        lambda self, *a, **kw: [
            DetectorRunSummary(
                detector="level_touches",
                shard_index=0,
                shard_count=1,
                total_dates=1,
                shard_planned=1,
                built=0,
                skipped=0,
                failed=0,
                total_rows=0,
                total_bytes=0,
                failures=[],
                cancelled=True,
            )
        ],
    )
    args = argparse.Namespace(
        detectors=["level_touches"],
        dates=["2024-06-13"],
        start=None,
        end=None,
        include_deps=False,
        shard_index=0,
        shard_count=1,
        force=False,
        dry_run=False,
    )
    cfg_cancel = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    assert sig_cli._cmd_run(args, cfg_cancel) == 143

    # 2. load_config rejects unsupported level_windows_td and retouch_mode.
    bad_win = tmp_path / "bad_win.yaml"
    bad_win.write_text("tod:\n  level_windows_td: [1, 5, 10]\n", encoding="utf-8")
    with pytest.raises(ValueError, match="level_windows_td"):
        load_config(bad_win)

    bad_mode = tmp_path / "bad_mode.yaml"
    bad_mode.write_text("level_touches:\n  retouch_mode: invalid\n", encoding="utf-8")
    with pytest.raises(ValueError, match="retouch_mode"):
        load_config(bad_mode)

    # 3. validate_date returns catalog_schema immediately without crashing on missing columns.
    day = dt.date(2024, 6, 13)
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    sig_storage = LocalStorage(tmp_path / "signals")
    con = duckdb.connect(":memory:")
    try:
        for det in (LevelTouchesDetector(), LevelTouchesNbboDetector()):
            rel = det.output_rel_path(day, cfg)
            out_path = Path(sig_storage.uri_for(rel))
            out_path.parent.mkdir(parents=True, exist_ok=True)
            con.execute(f"COPY (SELECT 1 AS wrong_col) TO '{out_path}' (FORMAT PARQUET)")
            issues = det.validate_date(
                day, config=cfg, signals_storage=sig_storage, con=con, tmp_dir=tmp_path / "tmp"
            )
            assert [i.rule for i in issues] == ["catalog_schema"]
    finally:
        con.close()


