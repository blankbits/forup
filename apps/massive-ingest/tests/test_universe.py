"""Tests for point-in-time multi-index UniverseCatalog, symbol/date parsing, and bounds."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import duckdb
import pytest

from massive_ingest.config import resolve_refdata_uri
from massive_ingest.universe import (
    CoverageError,
    UniverseCatalog,
    normalize_symbols,
    normalize_universe_names,
    parse_dates_spec,
    resolve_symbols_for_date,
)


def write_test_refdata(refdata_dir: Path) -> Path:
    """Create a minimal market-metadata Parquet + manifest layout with SP500 and NDX."""
    silver_dir = refdata_dir / "silver"
    meta_dir = refdata_dir / "_meta"
    silver_dir.mkdir(parents=True, exist_ok=True)
    meta_dir.mkdir(parents=True, exist_ok=True)

    parquet_path = silver_dir / "universe_memberships.parquet"
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            """
            CREATE TABLE universe_memberships (
                universe_id VARCHAR NOT NULL,
                symbol VARCHAR NOT NULL,
                valid_from DATE NOT NULL,
                valid_to DATE,
                name VARCHAR NOT NULL,
                instrument_id VARCHAR,
                share_class_figi VARCHAR,
                cik VARCHAR
            )
            """
        )
        rows = [
            # SP500: AAPL always in; OLD dropped on 2026-12-21; NEW added on 2026-12-21.
            ("SP500", "AAPL", dt.date(2026, 12, 1), None, "Apple Inc.", None, None, None),
            (
                "SP500",
                "OLD",
                dt.date(2026, 12, 1),
                dt.date(2026, 12, 21),
                "Old Co",
                None,
                None,
                None,
            ),
            ("SP500", "NEW", dt.date(2026, 12, 21), None, "New Co", None, None, None),
            # NDX: overlaps AAPL and adds QQQX.
            ("NDX", "AAPL", dt.date(2026, 12, 1), None, "Apple Inc.", None, None, None),
            ("NDX", "QQQX", dt.date(2026, 12, 1), None, "QQQX Corp", None, None, None),
        ]
        con.executemany("INSERT INTO universe_memberships VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(
            f"COPY universe_memberships TO '{parquet_path}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    finally:
        con.close()

    manifest = {
        "format_version": 2,
        "schema_version": 1,
        "tables": {"universe_memberships": "silver/universe_memberships.parquet"},
        "universes": {
            "SP500": {"coverage_start": "2026-12-01", "coverage_end": "2026-12-22"},
            "NDX": {"coverage_start": "2026-12-01", "coverage_end": "2026-12-22"},
        },
    }
    (meta_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return refdata_dir


def test_normalize_and_resolve_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FORUP_REFDATA_URI", raising=False)
    assert normalize_universe_names(None) == ()
    assert normalize_universe_names(["all"]) == ()
    assert normalize_universe_names(["NONE"]) == ()
    assert normalize_universe_names(["ndx,sp500", "SP500"]) == ("NDX", "SP500")
    assert normalize_symbols(["aapl, msft", "BRK.B;AAPL"]) == ("AAPL", "BRK.B", "MSFT")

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

    with pytest.raises(ValueError):
        parse_dates_spec(start=dt.date(2026, 12, 5), end=None)
    with pytest.raises(ValueError):
        parse_dates_spec([])


def test_universe_catalog_point_in_time_union_and_bounds(tmp_path: Path) -> None:
    refdata_dir = write_test_refdata(tmp_path / "refdata")
    catalog = UniverseCatalog.load(refdata_dir)
    assert catalog.available_universes == ("NDX", "SP500")

    before = catalog.resolve(dt.date(2026, 12, 18), ["SP500"])
    after = catalog.resolve(dt.date(2026, 12, 21), ["SP500"])
    assert before.symbols == ("AAPL", "OLD")
    assert after.symbols == ("AAPL", "NEW")
    assert before.universe_hash != after.universe_hash
    assert before.carried_forward is False

    # Symbols-only requires NO catalog.
    sym_only = resolve_symbols_for_date(
        dt.date(2026, 12, 21),
        explicit_symbols=["spy", "qqq"],
        catalog=None,
    )
    assert sym_only is not None
    assert sym_only.universes == ()
    assert sym_only.symbols == ("QQQ", "SPY")

    # Combined universe + explicit symbols takes the sorted deduplicated union.
    combined = resolve_symbols_for_date(
        dt.date(2026, 12, 21),
        universes=["SP500"],
        explicit_symbols=["SPY", "AAPL"],
        catalog=catalog,
    )
    assert combined is not None
    assert combined.universes == ("SP500",)
    assert combined.symbols == ("AAPL", "NEW", "SPY")

    # Unfiltered returns None.
    assert resolve_symbols_for_date(dt.date(2026, 12, 21)) is None

    # Dates before coverage_start always raise CoverageError.
    with pytest.raises(CoverageError):
        catalog.resolve(dt.date(2026, 11, 30), ["SP500"], carry_forward_latest=True)

    # Dates after coverage_end carry forward when allowed, fail when disallowed.
    carried = catalog.resolve(dt.date(2026, 12, 28), ["SP500"], carry_forward_latest=True)
    assert carried.symbols == ("AAPL", "NEW")
    assert carried.carried_forward is True

    with pytest.raises(CoverageError):
        catalog.resolve(dt.date(2026, 12, 28), ["SP500"], carry_forward_latest=False)

    with pytest.raises(KeyError, match="RUT"):
        catalog.resolve(dt.date(2026, 12, 21), ["RUT"])
