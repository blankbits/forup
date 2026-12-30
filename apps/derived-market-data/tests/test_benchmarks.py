"""Unit tests for the causal 1-second equal-weight benchmark (`ew_sp500_1s`)."""

from __future__ import annotations

import datetime as dt
import math
from pathlib import Path

import duckdb
import pytest
from forup_lake.calendar import NS_PER_SECOND, session_info
from forup_lake.paths import ew_benchmark_rel_path, trades_1s_rel_path
from forup_lake.refdata import MembershipInterval, RefdataSnapshot
from forup_lake.storage import LocalStorage

from derived_market_data.benchmarks import EW_BENCHMARK_STAGE, build_ew_benchmark_1s_for_date
from derived_market_data.config import DerivedMarketDataConfig, StorageConfig
from derived_market_data.pipeline import DerivedMarketDataPipeline
from derived_market_data.validate import validate_derived_dates


def _make_refdata(
    *,
    day: dt.date,
    active_figis: list[tuple[str, str]],
    warmup_only: list[tuple[str, str]] | None = None,
) -> RefdataSnapshot:
    memberships = [
        MembershipInterval(
            universe_id="SP500",
            ticker=ticker,
            valid_from=day - dt.timedelta(days=30),
            valid_to=None,
            composite_figi=figi,
        )
        for figi, ticker in active_figis
    ]
    for figi, ticker in warmup_only or []:
        memberships.append(
            MembershipInterval(
                universe_id="SP500",
                ticker=ticker,
                valid_from=day + dt.timedelta(days=10),
                valid_to=None,
                composite_figi=figi,
            )
        )
    return RefdataSnapshot(
        universe_id="SP500",
        memberships=memberships,
        splits=[],
        memberships_sha256="a" * 64,
        splits_sha256="b" * 64,
    )


def _write_trades_1s(
    derived_storage: LocalStorage,
    day: dt.date,
    rows: list[tuple[str, str, int, bool, float, float, int]],
) -> None:
    """Write catalog-compliant trades_1s rows: (figi, ticker, sec, is_rth, close, dvol, pe_cnt)."""
    sess = session_info(day)
    rel = trades_1s_rel_path(day)
    path = Path(derived_storage.uri_for(rel))
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE bars (
            composite_figi VARCHAR,
            ticker VARCHAR,
            bucket_end_ts BIGINT,
            sec_since_open INTEGER,
            is_rth BOOLEAN,
            first_sip_offset_ns UINTEGER,
            last_sip_offset_ns UINTEGER,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume BIGINT,
            dollar_volume DOUBLE,
            stale_volume BIGINT,
            trade_count UINTEGER,
            price_eligible_count UINTEGER,
            odd_lot_volume BIGINT,
            iso_volume BIGINT,
            has_opening_print BOOLEAN,
            has_closing_print BOOLEAN,
            settled_high_override DOUBLE,
            settled_low_override DOUBLE,
            settled_close_override DOUBLE,
            settled_volume_override BIGINT,
            settled_dollar_volume_override DOUBLE,
            has_later_corrected_trade BOOLEAN
        )
        """
    )
    con.executemany(
        "INSERT INTO bars VALUES (" + ", ".join("?" for _ in range(26)) + ")",
        [
            (
                figi,
                ticker,
                sess.rth_open_ts_ns + sec * NS_PER_SECOND,
                sec,
                is_rth,
                0,
                0,
                close,
                close,
                close,
                close,
                100,
                dvol,
                0,
                1,
                pe,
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
            for figi, ticker, sec, is_rth, close, dvol, pe in rows
        ],
    )
    con.execute(f"COPY bars TO '{path}' (FORMAT PARQUET)")
    con.close()


def test_ew_benchmark_staggered_entry_carry_forward_and_warmup_exclusion(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)
    derived = LocalStorage(tmp_path / "derived")
    config = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    refdata = _make_refdata(
        day=day,
        active_figis=[("FIGI_A", "AAA"), ("FIGI_B", "BBB")],
        warmup_only=[("FIGI_W", "WWW")],
    )
    _write_trades_1s(
        derived,
        day,
        [
            ("FIGI_A", "AAA", 0, False, 50.0, 500.0, 1),
            ("FIGI_A", "AAA", 1, True, 100.0, 1000.0, 1),
            ("FIGI_A", "AAA", 2, True, 110.0, 2200.0, 1),
            ("FIGI_B", "BBB", 2, True, 200.0, 4000.0, 1),
            ("FIGI_B", "BBB", 3, True, 196.0, 1960.0, 1),
            ("FIGI_A", "AAA", 4, True, 999.0, 999.0, 0),
            ("FIGI_W", "WWW", 1, True, 10.0, 100.0, 1),
            ("FIGI_W", "WWW", 2, True, 20.0, 200.0, 1),
        ],
    )

    res = build_ew_benchmark_1s_for_date(
        day,
        config=config,
        derived_storage=derived,
        refdata=refdata,
    )
    assert res.row_count == 23_400
    assert res.distinct_instruments == 2

    out_path = derived.uri_for(ew_benchmark_rel_path(day, universe_id="SP500"))
    con = duckdb.connect(":memory:")
    rows = con.execute(
        f"""
        SELECT sec_since_open, universe_constituents, active_constituents,
               traded_constituents, ew_ret_1s, ew_index, ew_cum_log_ret,
               ew_dollar_volume_1s, corrected_constituents
        FROM read_parquet('{out_path}')
        WHERE sec_since_open <= 5
        ORDER BY sec_since_open
        """
    ).fetchall()
    con.close()
    assert all(r[8] == 0 for r in rows)

    assert len(rows) == 5
    assert rows[0][1:4] == (2, 1, 1)
    assert rows[0][4] == pytest.approx(0.0)
    assert rows[0][5] == pytest.approx(1.0)
    assert rows[0][7] == pytest.approx(1000.0)
    assert rows[1][1:4] == (2, 2, 2)
    assert rows[1][4] == pytest.approx(0.10)  # Undiluted: only prior-active AAA moved +10%!
    assert rows[1][5] == pytest.approx(1.10)
    assert rows[1][6] == pytest.approx(math.log(1.10))
    assert rows[1][7] == pytest.approx(6200.0)
    assert rows[2][1:4] == (2, 2, 1)
    # Buy-and-hold: AAA entered at 100 -> 110 (q=0.01, val=1.10); BBB entered at 200 (q=0.0055).
    # At sec 3 BBB -> 196 (-2%), total val = 1.10 + 1.10*(196/200) = 2.178, I_3 = 1.089 (-1%).
    expected_i3 = 1.089
    assert rows[2][4] == pytest.approx(expected_i3 / 1.10 - 1.0)
    assert rows[2][5] == pytest.approx(expected_i3)
    assert rows[2][6] == pytest.approx(math.log(expected_i3))
    assert rows[2][7] == pytest.approx(1960.0)
    # Sec 4: odd-lot-only bar (price_eligible_count=0) contributes to ew_dollar_volume_1s (M1)
    # without moving ew_ret_1s or active_constituents.
    assert rows[3][1:4] == (2, 2, 0)
    assert rows[3][4] == pytest.approx(0.0)
    assert rows[3][5] == pytest.approx(expected_i3)
    assert rows[3][7] == pytest.approx(999.0)

    report = validate_derived_dates([day], config=config, derived_storage=derived)
    assert report.ok, report.issues
    assert report.tables_checked == 2


def test_ew_benchmark_early_close_and_idempotent_pipeline_skip(tmp_path: Path) -> None:
    day = dt.date(2024, 11, 29)  # Black Friday early close (12,600s)
    derived = LocalStorage(tmp_path / "derived")
    config = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    refdata = _make_refdata(day=day, active_figis=[("FIGI_A", "AAA")])
    _write_trades_1s(
        derived,
        day,
        [
            ("FIGI_A", "AAA", 1, True, 100.0, 1000.0, 1),
            ("FIGI_A", "AAA", 12_600, True, 101.0, 1010.0, 1),
        ],
    )

    pipe = DerivedMarketDataPipeline(
        config,
        massive_storage=LocalStorage(tmp_path / "massive"),
        refdata_storage=LocalStorage(tmp_path / "refdata"),
        derived_storage=derived,
    )
    pipe._refdata_cache = refdata

    s1 = pipe.run_stage(EW_BENCHMARK_STAGE, [day])
    assert s1.built == 1
    assert s1.skipped == 0
    assert s1.total_rows == 12_600

    s2 = pipe.run_stage(EW_BENCHMARK_STAGE, [day])
    assert s2.built == 0
    assert s2.skipped == 1

    report = validate_derived_dates([day], config=config, derived_storage=derived)
    assert report.ok, report.issues


def test_ew_benchmark_clips_extreme_step_return_and_records_audit_cols(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)
    derived = LocalStorage(tmp_path / "derived")
    config = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    refdata = _make_refdata(day=day, active_figis=[("FIGI_A", "AAA")])
    _write_trades_1s(
        derived,
        day,
        [
            ("FIGI_A", "AAA", 1, True, 100.0, 1000.0, 1),
            ("FIGI_A", "AAA", 2, True, 10_000.0, 100_000.0, 1),  # +9900% fat-finger
            ("FIGI_A", "AAA", 3, True, 100.0, 1000.0, 1),  # round-trip back to 100
        ],
    )
    build_ew_benchmark_1s_for_date(day, config=config, derived_storage=derived, refdata=refdata)
    out_path = derived.uri_for(ew_benchmark_rel_path(day, universe_id="SP500"))
    con = duckdb.connect(":memory:")
    try:
        r2, r3 = con.execute(
            f"""
            SELECT ew_ret_1s, ew_index, ew_cum_log_ret,
                   outlier_step_constituents, max_constituent_abs_ret_1s
            FROM read_parquet('{out_path}')
            WHERE sec_since_open IN (2, 3)
            ORDER BY sec_since_open
            """
        ).fetchall()
    finally:
        con.close()
    # Symmetric log clip at +ln(2) => exp(ln(2)) - 1 = +1.0 (2x)
    assert r2[0] == pytest.approx(1.0)
    assert r2[1] == pytest.approx(2.0)
    assert r2[2] == pytest.approx(math.log(2.0))
    assert r2[3] == 1
    assert r2[4] == pytest.approx(99.0)
    # Round-trip bad print cancels EXACTLY back to ew_index == 1.0!
    assert r3[0] == pytest.approx(-0.5)
    assert r3[1] == pytest.approx(1.0)
    assert r3[2] == pytest.approx(0.0, abs=1e-12)


def test_ew_benchmark_zero_bid_ask_bounce_drift(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)
    derived = LocalStorage(tmp_path / "derived")
    config = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    refdata = _make_refdata(day=day, active_figis=[("FIGI_A", "AAA"), ("FIGI_B", "BBB")])
    rows: list[tuple[str, str, int, bool, float, float, int]] = []
    # Two names oscillating +/-1% out of phase: simple-return rebalancing drifts upward;
    # self-financing buy-and-hold equal-weight basket returns to exactly 1.0.
    for sec in range(1, 22):
        px_a = 100.0 if sec % 2 == 1 else 101.0
        px_b = 101.0 if sec % 2 == 1 else 100.0
        rows.append(("FIGI_A", "AAA", sec, True, px_a, 1000.0, 1))
        rows.append(("FIGI_B", "BBB", sec, True, px_b, 1000.0, 1))
    _write_trades_1s(derived, day, rows)
    build_ew_benchmark_1s_for_date(day, config=config, derived_storage=derived, refdata=refdata)
    out_path = derived.uri_for(ew_benchmark_rel_path(day, universe_id="SP500"))
    con = duckdb.connect(":memory:")
    try:
        (final_idx, final_log) = con.execute(
            f"SELECT ew_index, ew_cum_log_ret FROM read_parquet('{out_path}') "
            "WHERE sec_since_open = 21"
        ).fetchone()  # type: ignore[misc]
    finally:
        con.close()
    assert final_idx == pytest.approx(1.0, abs=1e-12)
    assert final_log == pytest.approx(0.0, abs=1e-12)


def test_ew_benchmark_outlier_anchor_does_not_ratchet(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)
    derived = LocalStorage(tmp_path / "derived")
    config = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    refdata = _make_refdata(day=day, active_figis=[("FIGI_A", "AAA")])
    _write_trades_1s(
        derived,
        day,
        [
            ("FIGI_A", "AAA", 1, True, 100.0, 1000.0, 1),
            ("FIGI_A", "AAA", 2, True, 10_000.0, 100_000.0, 1),  # outlier #1 -> clamped to 200
            ("FIGI_A", "AAA", 3, True, 10_000.0, 100_000.0, 1),  # outlier #2 -> stays at 200
            ("FIGI_A", "AAA", 4, True, 100.0, 1000.0, 1),  # reverts cleanly to 100
            ("FIGI_A", "AAA", 5, True, 10_000.0, 100_000.0, 1),  # outlier #3 -> clamped to 200
            ("FIGI_A", "AAA", 6, True, 99.99, 999.9, 1),  # NOT clamped to 0.5*200=100!
        ],
    )
    build_ew_benchmark_1s_for_date(day, config=config, derived_storage=derived, refdata=refdata)
    out_path = derived.uri_for(ew_benchmark_rel_path(day, universe_id="SP500"))
    con = duckdb.connect(":memory:")
    try:
        rows = con.execute(
            f"""
            SELECT sec_since_open, ew_index, outlier_step_constituents
            FROM read_parquet('{out_path}')
            WHERE sec_since_open BETWEEN 1 AND 6
            ORDER BY sec_since_open
            """
        ).fetchall()
    finally:
        con.close()
    assert rows[0] == pytest.approx((1, 1.0, 0))
    assert rows[1] == pytest.approx((2, 2.0, 1))
    assert rows[2] == pytest.approx((3, 2.0, 1))
    assert rows[3] == pytest.approx((4, 1.0, 0))
    assert rows[4] == pytest.approx((5, 2.0, 1))
    assert rows[5] == pytest.approx((6, 0.9999, 0))
