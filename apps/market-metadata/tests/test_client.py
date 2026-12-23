"""Unit tests for the MarketMetadata DuckDB read client."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from market_metadata import CoverageError, MarketMetadata, build_refdata

SEEDS_ROOT = Path(__file__).resolve().parents[1] / "seeds"


@pytest.fixture()
def built_refdata(tmp_path: Path) -> Path:
    refdata_dir = tmp_path / "refdata"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)
    return refdata_dir


def test_universe_members_across_key_dates(built_refdata: Path) -> None:
    meta = MarketMetadata(built_refdata)
    assert meta.universe_coverage("SP500") == (dt.date(2015, 12, 29), dt.date(2026, 12, 22))

    # Start date
    start_members = meta.universe_members("sp500", as_of="2015-12-29")
    assert len(start_members) == 504
    assert "AAPL" in start_members

    # Day before UA ticker swap
    pre_swap = meta.universe_members("SP500", as_of=dt.date(2016, 12, 6))
    assert "UA" in pre_swap
    assert "UA.C" in pre_swap
    assert "UAA" not in pre_swap

    # Day of UA ticker swap
    post_swap = meta.universe_members("SP500", as_of=dt.date(2016, 12, 7))
    assert "UA" in post_swap
    assert "UAA" in post_swap
    assert "UA.C" not in post_swap

    # Corrected holiday effective dates appear on the next NYSE trading day
    assert "EXR" not in meta.universe_members("SP500", as_of=dt.date(2016, 1, 18))
    assert "EXR" in meta.universe_members("SP500", as_of=dt.date(2016, 1, 19))
    assert "FTV" not in meta.universe_members("SP500", as_of=dt.date(2016, 7, 4))
    assert "FTV" in meta.universe_members("SP500", as_of=dt.date(2016, 7, 5))

    # Mid-period checks (pre-TSLA, FB->META, FISV->FI->FISV)
    mid_members = meta.universe_members("SP500", as_of=dt.date(2020, 6, 1))
    assert "FB" in mid_members
    assert "TSLA" not in mid_members

    fi_members = meta.universe_members("SP500", as_of=dt.date(2024, 6, 3))
    assert "FI" in fi_members
    assert "FISV" not in fi_members

    end_members = meta.universe_members("SP500", as_of=dt.date(2026, 12, 22))
    assert len(end_members) == 503
    assert "META" in end_members
    assert "FB" not in end_members
    assert "FISV" in end_members
    assert "FI" not in end_members
    assert "LNG" in end_members
    assert "ROIV" in end_members
    assert "ARE" not in end_members
    assert "MOS" not in end_members


def test_coverage_bounds_enforced(built_refdata: Path) -> None:
    meta = MarketMetadata(built_refdata)

    with pytest.raises(CoverageError, match="outside SP500 coverage"):
        meta.universe_members("SP500", as_of=dt.date(2015, 12, 28))

    with pytest.raises(CoverageError, match="outside SP500 coverage"):
        meta.universe_members("SP500", as_of=dt.date(2026, 12, 23))

    # Bypass returns active snapshot cleanly when explicitly requested.
    bypassed = meta.universe_members(
        "SP500", as_of=dt.date(2027, 1, 1), allow_out_of_coverage=True
    )
    assert len(bypassed) == 503

    with pytest.raises(KeyError, match="Unknown universe"):
        meta.universe_coverage("NDX")


def test_id_type_figi_strict_and_non_strict(tmp_path: Path) -> None:
    refdata_dir = tmp_path / "refdata"
    (refdata_dir / "silver").mkdir(parents=True)
    (refdata_dir / "_meta").mkdir(parents=True)
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE universe_memberships (
            universe_id VARCHAR,
            symbol VARCHAR,
            valid_from DATE,
            valid_to DATE,
            name VARCHAR,
            instrument_id VARCHAR,
            share_class_figi VARCHAR,
            cik VARCHAR
        );
        INSERT INTO universe_memberships VALUES
            (
                'SP500', 'AAPL', DATE '2020-01-02', NULL,
                'Apple Inc.', 'BBG000B9XRY4', 'BBG001S5N8V8', NULL
            ),
            ('SP500', 'UNKN', DATE '2020-01-02', NULL, 'Unknown Corp', NULL, NULL, NULL);
        """
    )
    parquet_path = refdata_dir / "silver" / "universe_memberships.parquet"
    con.execute(f"COPY universe_memberships TO '{parquet_path}' (FORMAT PARQUET)")
    con.close()

    (refdata_dir / "_meta" / "manifest.json").write_text(
        """{
  "format_version": 1,
  "schema_version": 1,
  "built_at_utc": "2026-12-23T00:00:00+00:00",
  "tables": {"universe_memberships": "silver/universe_memberships.parquet"},
  "universes": {
    "SP500": {
      "coverage_start": "2020-01-02",
      "coverage_end": "2020-01-10",
      "row_count": 2,
      "active_count": 2,
      "distinct_symbols": 2,
      "figi_resolved_rows": 1,
      "figi_total_rows": 2,
      "sources": {}
    }
  }
}
""",
        encoding="utf-8",
    )

    meta = MarketMetadata(refdata_dir)
    with pytest.raises(ValueError, match="Missing FIGI.*UNKN"):
        meta.universe_members("SP500", as_of="2020-01-05", id_type="figi", strict_figi=True)

    figis = meta.universe_members("SP500", as_of="2020-01-05", id_type="figi", strict_figi=False)
    assert figis == ["BBG000B9XRY4"]


def test_register_views_joins_with_silver_day_aggs(built_refdata: Path, tmp_path: Path) -> None:
    aggs_dir = tmp_path / "massive" / "silver" / "us_stocks_sip" / "day_aggs_v1"
    aggs_dir.mkdir(parents=True)
    aggs_path = aggs_dir / "mock.parquet"

    con = duckdb.connect(":memory:")
    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                (DATE '2016-12-06', 'UA.C', 100.0),
                (DATE '2016-12-06', 'UAA', 101.0),
                (DATE '2016-12-07', 'UA.C', 102.0),
                (DATE '2016-12-07', 'UAA', 103.0),
                (DATE '2016-12-07', 'NOTSP500', 50.0)
            ) t(date, ticker, close)
        ) TO '{aggs_path}' (FORMAT PARQUET)
        """
    )

    meta = MarketMetadata(built_refdata)
    meta.register_views(con)
    joined = con.sql(
        f"""
        SELECT d.date, d.ticker
        FROM read_parquet('{aggs_path}') d
        JOIN universe_memberships m
          ON m.universe_id = 'SP500'
         AND m.symbol = d.ticker
         AND d.date >= m.valid_from
         AND (m.valid_to IS NULL OR d.date < m.valid_to)
        ORDER BY d.date, d.ticker
        """
    ).fetchall()
    con.close()

    assert joined == [
        (dt.date(2016, 12, 6), "UA.C"),
        (dt.date(2016, 12, 7), "UAA"),
    ]


def test_export_universe_tsv_string_and_file(built_refdata: Path, tmp_path: Path) -> None:
    meta = MarketMetadata(built_refdata)

    tsv_text = meta.export_universe_tsv("SP500", as_of="2026-12-22")
    assert isinstance(tsv_text, str)
    lines = tsv_text.strip().split("\n")
    assert lines[0] == (
        "as_of_date\tuniverse_id\tsymbol\tinstrument_id\t"
        "share_class_figi\tcik\tname\tvalid_from\tvalid_to"
    )
    assert len(lines) == 504  # 1 header + 503 constituents
    aapl_row = next(line for line in lines[1:] if line.split("\t")[2] == "AAPL")
    cols = aapl_row.split("\t")
    assert cols[0] == "2026-12-22"
    assert cols[1] == "SP500"
    assert cols[3] == "BBG000B9XRY4"
    assert cols[8] == ""  # NULL valid_to rendered as empty string

    out_path = tmp_path / "exports" / "sp500_2026-12-22.tsv"
    written = meta.export_universe_tsv(
        "SP500",
        as_of=dt.date(2026, 12, 22),
        output_path=out_path,
        columns=("symbol", "instrument_id", "as_of_date"),
    )
    assert written == out_path
    file_lines = out_path.read_text(encoding="utf-8").strip().split("\n")
    assert file_lines[0] == "symbol\tinstrument_id\tas_of_date"
    assert len(file_lines) == 504

    with pytest.raises(ValueError, match="Unknown export column"):
        meta.export_universe_tsv("SP500", as_of="2026-12-22", columns=("bogus",))

    with pytest.raises(CoverageError, match="outside SP500 coverage"):
        meta.export_universe_tsv("SP500", as_of="2027-01-01")


def test_list_universes_rows_and_symbol_history(built_refdata: Path) -> None:
    meta = MarketMetadata(built_refdata)

    universes = meta.list_universes()
    assert len(universes) == 1
    sp500 = universes[0]
    assert sp500["universe_id"] == "SP500"
    assert sp500["name"] == "S&P 500"
    assert sp500["active_count"] == 503
    assert "S&P 500" in str(sp500["description"])
    assert "massive" not in str(sp500["description"]).lower()
    assert isinstance(sp500["reference_sources"], list)

    rows = meta.universe_members_rows("SP500", as_of="2026-12-22")
    assert len(rows) == 503
    aapl = next(row for row in rows if row["symbol"] == "AAPL")
    assert aapl["as_of_date"] == "2026-12-22"
    assert aapl["instrument_id"] == "BBG000B9XRY4"
    assert aapl["valid_to"] is None

    history = meta.symbol_history_rows("sp500", "fisv")
    assert len(history) == 2
    assert (history[0]["valid_from"], history[0]["valid_to"]) == ("2015-12-29", "2023-06-07")
    assert (history[1]["valid_from"], history[1]["valid_to"]) == ("2025-11-11", None)

    with pytest.raises(ValueError, match="non-empty"):
        meta.symbol_history_rows("SP500", "   ")

