"""Unit tests for the causal 1-second equal-weight benchmark (`ew_sp500_1s`)."""

from __future__ import annotations

import datetime as dt
import math
from pathlib import Path

import duckdb
import pytest

from candidate_pipeline.benchmarks import (
    EW_BENCHMARK_STAGE,
    build_ew_benchmark_1s_for_date,
)
from candidate_pipeline.calendar import NS_PER_SECOND, session_info
from candidate_pipeline.config import PipelineConfig, StorageConfig
from candidate_pipeline.pipeline import CandidatePipeline
from candidate_pipeline.storage import LocalStorage, ew_benchmark_rel_path, trades_1s_rel_path
from candidate_pipeline.universe import MembershipInterval, RefdataSnapshot
from candidate_pipeline.validate import validate_derived_dates


def _make_refdata(
    *,
    day: dt.date,
    active_figis: list[tuple[str, str]],
    warmup_only: list[tuple[str, str]] | None = None,
) -> RefdataSnapshot:
    memberships = [
        MembershipInterval(
            universe_id="SP500",
            symbol=ticker,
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
                symbol=ticker,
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
    """Write minimal trades_1s Parquet rows: (figi, ticker, sec, is_rth, close, dvol, pe_cnt)."""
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
            close DOUBLE,
            dollar_volume DOUBLE,
            price_eligible_count UINTEGER
        )
        """
    )
    con.executemany(
        "INSERT INTO bars VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (figi, ticker, sess.rth_open_ts_ns + sec * NS_PER_SECOND, sec, is_rth, close, dvol, pe)
            for figi, ticker, sec, is_rth, close, dvol, pe in rows
        ],
    )
    con.execute(f"COPY bars TO '{path}' (FORMAT PARQUET)")
    con.close()


def test_ew_benchmark_staggered_entry_carry_forward_and_warmup_exclusion(tmp_path: Path) -> None:
    day = dt.date(2024, 6, 14)  # Standard 23,400s RTH session
    derived = LocalStorage(tmp_path / "derived")
    config = PipelineConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    refdata = _make_refdata(
        day=day,
        active_figis=[("FIGI_A", "AAA"), ("FIGI_B", "BBB")],
        warmup_only=[("FIGI_W", "WWW")],
    )
    _write_trades_1s(
        derived,
        day,
        [
            # Pre-market print must be ignored.
            ("FIGI_A", "AAA", 0, False, 50.0, 500.0, 1),
            # Sec 1: A enters at 100.0 (ret=0.0, active=1)
            ("FIGI_A", "AAA", 1, True, 100.0, 1000.0, 1),
            # Sec 2: A moves +10%, B enters at 200.0 (ret=0.0) -> active=2, ew_ret=0.05
            ("FIGI_A", "AAA", 2, True, 110.0, 2200.0, 1),
            ("FIGI_B", "BBB", 2, True, 200.0, 4000.0, 1),
            # Sec 3: A quiet (carry-forward 0.0), B moves -2% -> active=2, ew_ret=-0.01
            ("FIGI_B", "BBB", 3, True, 196.0, 1960.0, 1),
            # Sec 4: Non-price-eligible print (pe_cnt=0) must be ignored.
            ("FIGI_A", "AAA", 4, True, 999.0, 999.0, 0),
            # Warmup-only member WWW must be excluded even though it moves +100%.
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
               traded_constituents, ew_ret_1s, ew_index, ew_cum_log_ret, ew_dollar_volume_1s
        FROM read_parquet('{out_path}')
        WHERE sec_since_open <= 5
        ORDER BY sec_since_open
        """
    ).fetchall()
    con.close()

    assert len(rows) == 5
    # Sec 1
    assert rows[0][1:4] == (2, 1, 1)
    assert rows[0][4] == pytest.approx(0.0)
    assert rows[0][5] == pytest.approx(1.0)
    assert rows[0][7] == pytest.approx(1000.0)
    # Sec 2: (0.10 + 0.0) / 2 = 0.05
    assert rows[1][1:4] == (2, 2, 2)
    assert rows[1][4] == pytest.approx(0.05)
    assert rows[1][5] == pytest.approx(1.05)
    assert rows[1][6] == pytest.approx(math.log(1.05))
    assert rows[1][7] == pytest.approx(6200.0)
    # Sec 3: (0.0 + -0.02) / 2 = -0.01
    assert rows[2][1:4] == (2, 2, 1)
    assert rows[2][4] == pytest.approx(-0.01)
    assert rows[2][5] == pytest.approx(1.05 * 0.99)
    assert rows[2][7] == pytest.approx(1960.0)
    # Sec 4: pe_cnt=0 ignored -> carry-forward 0.0 return
    assert rows[3][1:4] == (2, 2, 0)
    assert rows[3][4] == pytest.approx(0.0)
    assert rows[3][5] == pytest.approx(1.05 * 0.99)
    assert rows[3][7] == pytest.approx(0.0)

    report = validate_derived_dates([day], config=config, derived_storage=derived)
    assert report.ok, report.issues


def test_ew_benchmark_early_close_and_idempotent_pipeline_skip(tmp_path: Path) -> None:
    day = dt.date(2024, 11, 29)  # Black Friday early close (12,600s)
    derived = LocalStorage(tmp_path / "derived")
    config = PipelineConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    refdata = _make_refdata(day=day, active_figis=[("FIGI_A", "AAA")])
    _write_trades_1s(
        derived,
        day,
        [
            ("FIGI_A", "AAA", 1, True, 100.0, 1000.0, 1),
            ("FIGI_A", "AAA", 12_600, True, 101.0, 1010.0, 1),
        ],
    )

    pipe = CandidatePipeline(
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

    # Re-running with matching receipt skips cleanly.
    s2 = pipe.run_stage(EW_BENCHMARK_STAGE, [day])
    assert s2.built == 0
    assert s2.skipped == 1

    report = validate_derived_dates([day], config=config, derived_storage=derived)
    assert report.ok, report.issues
