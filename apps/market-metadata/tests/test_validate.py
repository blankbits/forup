"""Offline unit tests for Massive trading-calendar gap validation."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

from market_metadata.validate import classify_interval_gaps

CAL = [
    "2024-01-02",
    "2024-01-03",
    "2024-01-04",
    "2024-01-05",
    "2024-01-08",
    "2024-01-09",
    "2024-01-10",
    "2024-01-11",
    "2024-01-12",
]


def test_clean_interval_returns_no_findings() -> None:
    findings = classify_interval_gaps(
        symbol="AAPL",
        valid_from=dt.date(2024, 1, 2),
        valid_to=dt.date(2024, 1, 10),
        name="Apple Inc.",
        trading_calendar=CAL,
        actual_dates={
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-05",
            "2024-01-08",
            "2024-01-09",
        },
    )
    assert findings == []


def test_all_missing_is_hard_error() -> None:
    findings = classify_interval_gaps(
        symbol="GONE",
        valid_from=dt.date(2024, 1, 2),
        valid_to=dt.date(2024, 1, 5),
        name="Missing Corp",
        trading_calendar=CAL,
        actual_dates=set(),
    )
    assert len(findings) == 1
    assert findings[0].kind == "all_missing"
    assert findings[0].is_error is True


def test_leading_gap_is_hard_error() -> None:
    findings = classify_interval_gaps(
        symbol="LATE",
        valid_from=dt.date(2024, 1, 2),
        valid_to=dt.date(2024, 1, 8),
        name="Late Ticker",
        trading_calendar=CAL,
        actual_dates={"2024-01-04", "2024-01-05"},
    )
    assert len(findings) == 1
    assert findings[0].kind == "leading_gap"
    assert findings[0].is_error is True
    assert findings[0].missing_days == 2


def test_short_interior_halt_is_exception_not_error() -> None:
    findings = classify_interval_gaps(
        symbol="BIIB",
        valid_from=dt.date(2024, 1, 2),
        valid_to=None,
        name="Biogen Inc.",
        trading_calendar=CAL,
        actual_dates=set(CAL) - {"2024-01-05"},
    )
    assert len(findings) == 1
    assert findings[0].kind == "short_halt"
    assert findings[0].is_error is False


def test_long_interior_gap_is_hard_error() -> None:
    findings = classify_interval_gaps(
        symbol="FISV",
        valid_from=dt.date(2024, 1, 2),
        valid_to=None,
        name="Fiserv",
        trading_calendar=CAL,
        actual_dates=set(CAL) - {"2024-01-04", "2024-01-05", "2024-01-08"},
    )
    assert len(findings) == 1
    assert findings[0].kind == "interior_gap"
    assert findings[0].is_error is True
    assert findings[0].missing_days == 3


def test_closed_short_trailing_gap_strict_default_vs_override() -> None:
    strict_findings = classify_interval_gaps(
        symbol="ATVI",
        valid_from=dt.date(2024, 1, 2),
        valid_to=dt.date(2024, 1, 10),
        name="Activision Blizzard",
        trading_calendar=CAL,
        actual_dates={"2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"},
    )
    assert len(strict_findings) == 1
    assert strict_findings[0].kind == "trailing_gap"
    assert strict_findings[0].is_error is True
    assert strict_findings[0].missing_days == 2

    relaxed_findings = classify_interval_gaps(
        symbol="ATVI",
        valid_from=dt.date(2024, 1, 2),
        valid_to=dt.date(2024, 1, 10),
        name="Activision Blizzard",
        trading_calendar=CAL,
        actual_dates={"2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"},
        max_delist_lag_days=2,
    )
    assert len(relaxed_findings) == 1
    assert relaxed_findings[0].kind == "delist_lag"
    assert relaxed_findings[0].is_error is False
    assert relaxed_findings[0].missing_days == 2


def test_active_trailing_gap_is_hard_error() -> None:
    findings = classify_interval_gaps(
        symbol="STALE",
        valid_from=dt.date(2024, 1, 2),
        valid_to=None,
        name="Stale Active",
        trading_calendar=CAL,
        actual_dates=set(CAL) - {"2024-01-12"},
    )
    assert len(findings) == 1
    assert findings[0].kind == "trailing_gap"
    assert findings[0].is_error is True


def test_validate_universe_offline_duckdb_with_minute_halt_check(tmp_path: Path) -> None:
    import json

    import duckdb

    from market_metadata.build import build_refdata
    from market_metadata.validate import validate_universe

    seeds_root = tmp_path / "seeds"
    u_dir = seeds_root / "testu"
    u_dir.mkdir(parents=True)
    (u_dir / "coverage.json").write_text(
        json.dumps(
            {
                "universe_id": "TESTU",
                "coverage_start": "2024-01-02",
                "coverage_end": "2024-01-05",
                "count_bounds": [1, 5],
            }
        ),
        encoding="utf-8",
    )
    (u_dir / "memberships.csv").write_text(
        "symbol,valid_from,valid_to,instrument_id,share_class_figi,cik,name\n"
        "AAPL,2024-01-02,,BBG000B9XRY4,,,Apple Inc.\n"
        "BIIB,2024-01-02,,BBG000BJHV11,,,Biogen Inc.\n"
        "MISS,2024-01-02,,BBG000MISS01,,,Missing Corp.\n",
        encoding="utf-8",
    )
    refdata_dir = tmp_path / "refdata"
    build_refdata(seeds_root=seeds_root, storage_uri=refdata_dir)

    massive_dir = tmp_path / "massive"

    def _write_bar_file(prefix: str, day_iso: str, tickers: list[str]) -> None:
        d = dt.date.fromisoformat(day_iso)
        dest = (
            massive_dir
            / "silver"
            / "us_stocks_sip"
            / prefix
            / f"year={d:%Y}"
            / f"month={d:%m}"
            / f"date={d:%Y-%m-%d}"
            / "data.parquet"
        )
        dest.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute("CREATE TABLE t (ticker VARCHAR)")
            con.executemany("INSERT INTO t VALUES (?)", [(t,) for t in tickers])
            con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
        finally:
            con.close()

    # SPY present all 4 days; AAPL clean; BIIB halted 2024-01-04 (present in minute_aggs_v1);
    # MISS absent on 2024-01-05 (trailing gap hard error).
    _write_bar_file("day_aggs_v1", "2024-01-02", ["SPY", "AAPL", "BIIB", "MISS"])
    _write_bar_file("day_aggs_v1", "2024-01-03", ["SPY", "AAPL", "BIIB", "MISS"])
    _write_bar_file("day_aggs_v1", "2024-01-04", ["SPY", "AAPL", "MISS"])
    _write_bar_file("day_aggs_v1", "2024-01-05", ["SPY", "AAPL", "BIIB"])
    _write_bar_file("minute_aggs_v1", "2024-01-04", ["BIIB"])

    report = validate_universe("TESTU", storage_uri=refdata_dir, massive_uri=massive_dir)
    assert report.ok is False
    assert report.clean_intervals == 1
    assert len(report.exceptions) == 1
    assert report.exceptions[0].symbol == "BIIB"
    assert report.exceptions[0].kind == "short_halt"
    assert "Verified present in Massive minute bars." in report.exceptions[0].detail
    assert len(report.errors) == 1
    assert report.errors[0].symbol == "MISS"
    assert report.errors[0].kind == "trailing_gap"


def test_no_massive_api_references_in_market_metadata_src() -> None:
    src_root = Path(__file__).resolve().parents[1] / "src"
    hits: list[str] = []
    for py_file in sorted(src_root.rglob("*.py")):
        text = py_file.read_text(encoding="utf-8")
        for forbidden in ("api.massive.com", "MASSIVE_API_KEY"):
            if forbidden in text:
                hits.append(f"{py_file}: contains {forbidden!r}")
    assert hits == []


def test_validate_universe_case_sensitive_preferred_does_not_mask_missing_common(
    tmp_path: Path,
) -> None:
    import json

    import duckdb

    from market_metadata.build import build_refdata
    from market_metadata.validate import validate_universe

    seeds_root = tmp_path / "seeds"
    u_dir = seeds_root / "casetest"
    u_dir.mkdir(parents=True)
    (u_dir / "coverage.json").write_text(
        json.dumps(
            {
                "universe_id": "CASETEST",
                "coverage_start": "2016-01-06",
                "coverage_end": "2016-01-07",
                "count_bounds": [1, 5],
            }
        ),
        encoding="utf-8",
    )
    (u_dir / "memberships.csv").write_text(
        "symbol,valid_from,valid_to,instrument_id,share_class_figi,cik,name\n"
        "AAP,2016-01-06,,BBG000AAP001,,,Advance Auto Parts\n",
        encoding="utf-8",
    )
    refdata_dir = tmp_path / "refdata"
    build_refdata(seeds_root=seeds_root, storage_uri=refdata_dir)
    massive_dir = tmp_path / "massive"

    for day_iso, tickers in (
        ("2016-01-06", ["SPY", "AAP"]),
        ("2016-01-07", ["SPY", "AAp"]),
    ):
        d = dt.date.fromisoformat(day_iso)
        dest = (
            massive_dir
            / "silver"
            / "us_stocks_sip"
            / "day_aggs_v1"
            / f"year={d:%Y}"
            / f"month={d:%m}"
            / f"date={d:%Y-%m-%d}"
            / "data.parquet"
        )
        dest.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute("CREATE TABLE t (ticker VARCHAR)")
            con.executemany("INSERT INTO t VALUES (?)", [(t,) for t in tickers])
            con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
        finally:
            con.close()

    report = validate_universe(
        "CASETEST",
        storage_uri=refdata_dir,
        massive_uri=massive_dir,
        check_intraday=False,
    )
    assert report.ok is False
    assert len(report.errors) == 1
    assert report.errors[0].symbol == "AAP"
    assert report.errors[0].kind == "trailing_gap"
    assert report.errors[0].gap_start == "2016-01-07"
