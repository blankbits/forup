"""Regression tests for Audit 3 signals fixes (SIG-1..SIG-5)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest
from forup_lake.calendar import NS_PER_SECOND, session_info
from forup_lake.paths import (
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
)
from forup_lake.storage import LocalStorage
from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake

from signals.config import LevelTouchesConfig, SignalsConfig, StorageConfig, TodConfig
from signals.detectors.level_touches import (
    _compute_first_touch_events,
    detect_level_touches_for_date,
)
from signals.detectors.level_touches_nbbo import (
    RAW_QUOTES_DATASET,
    enrich_level_touches_nbbo_for_date,
)
from signals.tod_helpers import validate_tod_bin_width
from signals.validate import validate_signals_dates


def test_sig1_and_sig2_validators_catch_nulls_premarket_parity_and_early_tod(
    tmp_path: Path,
) -> None:
    lake = build_mini_lake(tmp_path / "lake")
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(lake)))
    day = MINI_LAKE_DATES[-1]
    sig_store = LocalStorage(lake / "signals")
    lt_path = Path(sig_store.uri_for(level_touches_rel_path(day, version=1)))
    nbbo_path = Path(sig_store.uri_for(nbbo_features_rel_path(day, version=1)))

    # Corrupt level_touches: early-session TOD z-score populated when sec_since_open < 60
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"COPY (SELECT * REPLACE (10::INTEGER AS sec_since_open, "
            f"{session_info(day).rth_open_ts_ns + 10 * NS_PER_SECOND}::BIGINT AS signal_ts_ns, "
            f"1.5::DOUBLE AS vol_z_60s_20td) "
            f"FROM read_parquet('{lt_path}', hive_partitioning=false)) "
            f"TO '{lt_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{lt_path}.tmp").replace(lt_path)

        # Corrupt level_touches_nbbo: pre-market quote bucket + ticker parity mismatch
        pre_ts = session_info(day).rth_open_ts_ns
        con.execute(
            f"COPY (SELECT * REPLACE ('WRONG'::VARCHAR AS ticker, "
            f"{pre_ts}::BIGINT AS quote_bucket_end_ts, "
            f"{pre_ts - 1000}::BIGINT AS quote_last_sip_ts) "
            f"FROM read_parquet('{nbbo_path}', hive_partitioning=false)) "
            f"TO '{nbbo_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{nbbo_path}.tmp").replace(nbbo_path)
    finally:
        con.close()

    report = validate_signals_dates([day], config=cfg, signals_storage=sig_store)
    rules = {(i.detector, i.rule) for i in report.issues}
    assert ("level_touches", "structural_invariants") in rules
    assert ("level_touches_nbbo", "strict_nbbo_causality") in rules
    assert ("level_touches_nbbo", "event_id_parity") in rules

    # Missing parent level_touches flags orphan_nbbo_features
    lt_path.unlink()
    orphan_report = validate_signals_dates(
        [day], config=cfg, signals_storage=sig_store, detectors=["level_touches_nbbo"]
    )
    assert any(i.rule == "orphan_nbbo_features" for i in orphan_report.issues)


def test_sig3_nbbo_rejects_zero_size_and_records_has_valid_nbbo_flag(tmp_path: Path) -> None:
    lake = build_mini_lake(tmp_path / "lake")
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(lake)))
    day = MINI_LAKE_DATES[-1]
    sess = session_info(day)
    sig_store = LocalStorage(lake / "signals")
    massive_store = LocalStorage(lake / "massive")

    # Write quotes_v1 WITHOUT is_valid_nbbo and with one zero-size row
    q_rel = massive_dataset_rel_path(RAW_QUOTES_DATASET, day)
    q_path = Path(massive_store.uri_for(q_rel))
    q_path.parent.mkdir(parents=True, exist_ok=True)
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
        t_ok = sess.rth_open_ts_ns + 50 * NS_PER_SECOND
        t_zero = sess.rth_open_ts_ns + 55 * NS_PER_SECOND
        con.executemany(
            "INSERT INTO q VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("AAA", t_ok, t_ok - 1000, 100.0, 5, 100.1, 5, 2, False),
                ("AAA", t_zero, t_zero - 1000, 100.0, 0, 100.1, 5, 1, False),
            ],
        )
        con.execute(f"COPY q TO '{q_path}' (FORMAT PARQUET)")
    finally:
        con.close()

    res = enrich_level_touches_nbbo_for_date(
        day, config=cfg, massive_storage=massive_store, signals_storage=sig_store
    )
    assert res.receipt.extra["quotes_has_valid_nbbo"] is False

    nbbo_path = sig_store.uri_for(nbbo_features_rel_path(day, version=1))
    con = duckdb.connect(":memory:")
    try:
        row = con.execute(
            f"SELECT quote_bucket_end_ts, bid_price, ask_price FROM read_parquet('{nbbo_path}')"
        ).fetchone()
    finally:
        con.close()
    # Zero-size quote at t_zero is rejected so NBBO fields stay NULL instead of leaking bad depth.
    assert row == (None, None, None)


def test_sig4_validates_bin_width_and_required_windows(tmp_path: Path) -> None:
    validate_tod_bin_width(10, 23_400)
    validate_tod_bin_width(10, 12_600)
    with pytest.raises(ValueError, match="divide both 60 and 300"):
        validate_tod_bin_width(45, 23_400)

    lake = build_mini_lake(tmp_path / "lake")
    bad_cfg = SignalsConfig(
        storage=StorageConfig(root_uri=str(lake)),
        tod=TodConfig(tod_bin_width_s=20),
    )
    from forup_lake.refdata import RefdataSnapshot

    ref = RefdataSnapshot(
        universe_id="SP500", memberships=[], splits=[], memberships_sha256="a", splits_sha256="b"
    )
    with pytest.raises(ValueError, match="tod_bin_width_s=10"):
        detect_level_touches_for_date(
            MINI_LAKE_DATES[-1],
            config=bad_cfg,
            derived_storage=LocalStorage(lake / "derived"),
            signals_storage=LocalStorage(lake / "signals"),
            refdata=ref,
        )


def test_sig5_cooldown_resets_when_price_returns_to_level_with_zero_excursion() -> None:
    day = dt.date(2024, 6, 14)
    col_names = [
        "composite_figi", "ticker", "bucket_end_ts", "sec_since_open",
        "open", "high", "low", "close", "vwap", "prev_bar_close", "price_bar_seq",
        "vol_10s", "vol_60s", "vol_300s", "cum_vol",
        "dollar_vol_60s", "cum_dollar_vol", "trade_count_10s", "trade_count_60s",
        "iso_vol_60s", "odd_lot_vol_60s", "rth_open_price", "rth_open_sec_since_open",
        "intraday_high_so_far", "intraday_low_so_far", "session_vwap_so_far",
        "has_later_corrected_trade",
    ]
    open_ns = session_info(day).rth_open_ts_ns

    def _row(sec: int, hi: float, lo: float) -> tuple[object, ...]:
        return (
            "FIGI_A", "AAA", open_ns + sec * NS_PER_SECOND, sec,
            lo, hi, lo, hi, hi, 99.0, sec,
            100, 100, 100, sec * 100,
            100.0 * hi, sec * 100.0 * hi, 1, 1,
            0, 0, lo, 1,
            max(hi, 101.0), min(lo, 99.0), hi,
            False,
        )

    bar_rows = [
        _row(1, 100.0, 99.0),   # initial touch of high_1td=100.0 -> disarms
        _row(2, 102.0, 101.0),  # away above -> starts timer at sec=2
        _row(3, 100.5, 99.5),   # crosses back onto level 100.0 -> must reset timer!
        _row(4, 102.0, 101.0),  # away above again -> restarts timer at sec=4
        _row(10, 102.0, 101.0), # elapsed from sec=4 is 6 < cooldown_s=7 -> NOT re-armed yet
        _row(11, 100.0, 99.5),  # touches level while NOT re-armed -> must NOT fire retouch
    ]
    levels = {
        "FIGI_A": {
            "high_1td": 100.0,
            "high_1td_date": dt.date(2024, 6, 13),
            "prev_close": 99.0,
            "avg_range_pct_20td": 0.02,
            "history_td_count": 5,
            "split_adjusted_any": False,
        }
    }
    cfg = SignalsConfig(
        level_touches=LevelTouchesConfig(
            retouch_mode="cooldown",
            retouch_excursion_bps=0.0,
            retouch_cooldown_s=7,
        )
    )
    events = _compute_first_touch_events(
        day,
        bar_rows=bar_rows,
        col_idx={name: i for i, name in enumerate(col_names)},
        levels_by_figi=levels,
        eps=0.0,
        retouch_mode=cfg.level_touches.retouch_mode,
        excursion_frac=cfg.level_touches.retouch_excursion_bps / 10_000.0,
        cooldown_s=cfg.level_touches.retouch_cooldown_s,
    )
    assert [e["sec_since_open"] for e in events] == [1]
