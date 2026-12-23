"""Offline unit tests for Massive trading-calendar gap validation."""

from __future__ import annotations

import datetime as dt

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
