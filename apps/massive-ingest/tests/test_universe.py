"""Tests for date-specification parsing and refdata URI resolution in `massive-ingest`."""

from __future__ import annotations

import datetime as dt

import pytest

from massive_ingest.config import resolve_refdata_uri
from massive_ingest.universe import parse_dates_spec


def test_resolve_refdata_uri(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FORUP_REFDATA_URI", raising=False)
    assert (
        resolve_refdata_uri("gs://blankbits-forup-market-data/massive", None)
        == "gs://blankbits-forup-market-data/refdata"
    )
    assert resolve_refdata_uri("./data", None) == "./data/refdata"
    assert (
        resolve_refdata_uri("gs://bucket/massive", "gs://other/refdata/")
        == "gs://other/refdata"
    )


def test_parse_dates_spec_lists_spans_and_ranges() -> None:
    d_min, d_max, explicit = parse_dates_spec(
        start=dt.date(2026, 12, 1),
        end=dt.date(2026, 12, 5),
    )
    assert (d_min, d_max, explicit) == (dt.date(2026, 12, 1), dt.date(2026, 12, 5), None)

    d_min, d_max, explicit = parse_dates_spec(
        ["2026-12-18,2026-12-21", "2026-12-01..2026-12-03"]
    )
    assert d_min == dt.date(2026, 12, 1)
    assert d_max == dt.date(2026, 12, 21)
    assert explicit == frozenset(
        {
            dt.date(2026, 12, 1),
            dt.date(2026, 12, 2),
            dt.date(2026, 12, 3),
            dt.date(2026, 12, 18),
            dt.date(2026, 12, 21),
        }
    )

    with pytest.raises(ValueError, match="colon|span|YYYY-MM-DD|end precedes"):
        parse_dates_spec(["2026-12-05:2026-12-01"])

    with pytest.raises(ValueError):
        parse_dates_spec(start=dt.date(2026, 12, 5), end=None)
    with pytest.raises(ValueError):
        parse_dates_spec(start=dt.date(2026, 12, 5), end=dt.date(2026, 12, 1))
    with pytest.raises(ValueError):
        parse_dates_spec([])


def test_parse_dates_spec_merges_explicit_and_range() -> None:
    d_min, d_max, explicit = parse_dates_spec(
        ["2026-12-10"],
        start=dt.date(2026, 12, 1),
        end=dt.date(2026, 12, 3),
    )
    assert d_min == dt.date(2026, 12, 1)
    assert d_max == dt.date(2026, 12, 10)
    assert explicit == frozenset(
        {
            dt.date(2026, 12, 1),
            dt.date(2026, 12, 2),
            dt.date(2026, 12, 3),
            dt.date(2026, 12, 10),
        }
    )
