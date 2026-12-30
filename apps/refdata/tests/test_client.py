"""Unit tests for the RefdataClient DuckDB read client."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from refdata import CoverageError, RefdataClient, build_refdata

SEEDS_ROOT = Path(__file__).resolve().parents[1] / "seeds"


@pytest.fixture()
def built_refdata(tmp_path: Path) -> Path:
    refdata_dir = tmp_path / "refdata"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)
    return refdata_dir


def test_universe_members_across_key_dates(built_refdata: Path) -> None:
    meta = RefdataClient(built_refdata)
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
    meta = RefdataClient(built_refdata)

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
            ticker VARCHAR,
            valid_from DATE,
            valid_to DATE,
            name VARCHAR,
            composite_figi VARCHAR,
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

    meta = RefdataClient(refdata_dir)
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

    meta = RefdataClient(built_refdata)
    meta.register_views(con)
    joined = con.sql(
        f"""
        SELECT d.date, d.ticker
        FROM read_parquet('{aggs_path}') d
        JOIN universe_memberships m
          ON m.universe_id = 'SP500'
         AND m.ticker = d.ticker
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
    meta = RefdataClient(built_refdata)

    tsv_text = meta.export_universe_tsv("SP500", as_of="2026-12-22")
    assert isinstance(tsv_text, str)
    lines = tsv_text.strip().split("\n")
    assert lines[0] == (
        "as_of_date\tuniverse_id\tsymbol\tcomposite_figi\t"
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
        columns=("symbol", "composite_figi", "as_of_date"),
    )
    assert written == out_path
    file_lines = out_path.read_text(encoding="utf-8").strip().split("\n")
    assert file_lines[0] == "symbol\tcomposite_figi\tas_of_date"
    assert len(file_lines) == 504

    with pytest.raises(ValueError, match="Unknown export column"):
        meta.export_universe_tsv("SP500", as_of="2026-12-22", columns=("bogus",))

    with pytest.raises(CoverageError, match="outside SP500 coverage"):
        meta.export_universe_tsv("SP500", as_of="2027-01-01")


def test_list_universes_rows_and_symbol_history(built_refdata: Path) -> None:
    meta = RefdataClient(built_refdata)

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
    assert aapl["composite_figi"] == "BBG000B9XRY4"
    assert aapl["valid_to"] is None

    history = meta.symbol_history_rows("sp500", "fisv")
    assert len(history) == 2
    assert (history[0]["valid_from"], history[0]["valid_to"]) == ("2015-12-29", "2023-06-07")
    assert (history[1]["valid_from"], history[1]["valid_to"]) == ("2025-11-11", None)

    with pytest.raises(ValueError, match="non-empty"):
        meta.symbol_history_rows("SP500", "   ")


def _write_synthetic_splits(refdata_dir: Path) -> None:
    splits_path = refdata_dir / "silver" / "splits.parquet"
    splits_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE splits (
            split_id VARCHAR,
            composite_figi VARCHAR,
            ticker VARCHAR,
            execution_date DATE,
            split_from DOUBLE,
            split_to DOUBLE,
            split_ratio DOUBLE,
            price_factor DOUBLE,
            volume_factor DOUBLE,
            adjustment_type VARCHAR,
            vendor_historical_adjustment_factor DOUBLE,
            figi_resolution_source VARCHAR,
            validation_status VARCHAR,
            observed_price_jump_ratio DOUBLE,
            source VARCHAR
        );
        INSERT INTO splits VALUES
            (
                's1', 'BBG000B9XRY4', 'AAPL', DATE '2020-08-31',
                1.0, 4.0, 4.0, 0.25, 4.0, 'forward_split',
                0.25, 'universe_memberships', 'verified', 0.251, 'massive'
            ),
            (
                's2', 'BBG000B9XRY4', 'AAPL', DATE '2014-06-09',
                1.0, 7.0, 7.0, 0.142857142857, 7.0, 'forward_split',
                0.142857142857, 'universe_memberships_ticker', 'unverified_no_bars', NULL, 'massive'
            ),
            (
                's3', NULL, 'XYZQ', DATE '2023-05-01',
                10.0, 1.0, 0.1, 10.0, 0.1, 'reverse_split',
                10.0, 'unresolved', 'out_of_scope', NULL, 'massive'
            );
        """
    )
    con.execute(f"COPY splits TO '{splits_path}' (FORMAT PARQUET)")
    con.close()

    import json

    manifest_path = refdata_dir / "_meta" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["tables"]["splits"] = "silver/splits.parquet"
    manifest["splits"] = {
        "schema_version": 1,
        "synced_at_utc": "2026-12-25T00:00:00+00:00",
        "bronze_uri": "/secret/local/path/splits.json",
        "bronze_sha256": "abc123",
        "row_count": 3,
        "figi_resolved_rows": 2,
        "in_scope_rows": 1,
        "min_execution_date": "2014-06-09",
        "max_execution_date": "2023-05-01",
        "validation": {
            "ok": True,
            "universe_id": "SP500",
            "bar_start_date": "2020-01-01",
            "bar_end_date": "2025-12-31",
            "splits_checked": 1,
            "verified_count": 1,
            "verified_small_ratio_count": 0,
            "mismatch_count": 0,
            "unexplained_jump_count": 0,
        },
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")


def test_splits_queries_and_export_tsv(built_refdata: Path) -> None:
    meta = RefdataClient(built_refdata)
    assert meta.has_splits() is False
    assert meta.splits_summary()["available"] is False
    assert meta.splits_rows() == ([], 0)

    _write_synthetic_splits(built_refdata)
    meta.refresh()
    assert meta.has_splits() is True

    summary = meta.splits_summary()
    assert summary["available"] is True
    assert summary["row_count"] == 3
    assert "bronze_uri" not in summary

    # In-scope SP500 excludes 2014 pre-coverage AAPL split and XYZQ.
    sp500_rows, sp500_total = meta.splits_rows(universe_id="SP500")
    assert sp500_total == 1
    assert sp500_rows[0]["ticker"] == "AAPL"
    assert sp500_rows[0]["execution_date"] == "2020-08-31"

    # Full market with pagination + search filter.
    all_page, all_total = meta.splits_rows(limit=2, offset=0)
    assert all_total == 3
    assert len(all_page) == 2
    assert all_page[0]["execution_date"] == "2023-05-01"

    rev_rows, rev_total = meta.splits_rows(query="reverse")
    assert rev_total == 1
    assert rev_rows[0]["ticker"] == "XYZQ"

    # Linked by composite_figi returns both 2020 and 2014 AAPL splits.
    aapl_splits = meta.instrument_splits_rows(composite_figis=["BBG000B9XRY4"])
    assert [s["execution_date"] for s in aapl_splits] == ["2020-08-31", "2014-06-09"]

    tsv = meta.export_splits_tsv(universe_id="SP500")
    lines = tsv.strip().split("\n")
    assert len(lines) == 2
    assert lines[0].startswith("execution_date\tticker\tcomposite_figi\t")
    assert "2020-08-31\tAAPL\tBBG000B9XRY4" in lines[1]


def test_gcs_storage_uses_local_parquet_cache(built_refdata: Path) -> None:
    downloads: list[str] = []

    class FakeGCSStorage:
        root_uri = "gs://fake-bucket/refdata"

        def uri_for(self, rel: str) -> str:
            return f"{self.root_uri}/{rel.lstrip('/')}"

        def exists(self, rel: str) -> bool:
            return (built_refdata / rel).is_file()

        def read_text(self, rel: str) -> str | None:
            p = built_refdata / rel
            return p.read_text(encoding="utf-8") if p.is_file() else None

        def download_file(self, rel: str, local_path: Path) -> Path:
            downloads.append(rel)
            local_path.write_bytes((built_refdata / rel).read_bytes())
            return local_path

    meta = RefdataClient(built_refdata, cache_ttl_seconds=60.0)
    meta._storage = FakeGCSStorage()  # type: ignore[assignment]
    meta._is_gcs = True

    first = meta.universe_members("SP500", as_of="2026-12-22")
    second = meta.universe_members("SP500", as_of="2020-01-01")
    assert len(first) == 503
    assert len(second) == 505
    # Downloaded once and reused from local cache on second query.
    assert downloads == ["silver/universe_memberships.parquet"]


def test_universe_changes_and_export_tsv(built_refdata: Path) -> None:
    meta = RefdataClient(built_refdata)

    all_events = meta.universe_changes_rows("SP500")
    counts = {"ADDED": 0, "REMOVED": 0, "RENAMED": 0}
    for ev in all_events:
        counts[str(ev["action"])] += 1
    assert counts == {"ADDED": 244, "REMOVED": 245, "RENAMED": 37}

    renames = meta.universe_changes_rows("sp500", action="renamed")
    pairs = {(ev["date"], ev["prev_symbol"], ev["symbol"]) for ev in renames}
    # Under Armour same-day swap, FISV -> FI -> FISV round-trip, RE -> EG, WLTW -> WTW.
    assert ("2016-12-07", "UA", "UAA") in pairs
    assert ("2016-12-07", "UA.C", "UA") in pairs
    assert ("2022-01-10", "WLTW", "WTW") in pairs
    assert ("2023-06-07", "FISV", "FI") in pairs
    assert ("2023-07-10", "RE", "EG") in pairs
    assert ("2025-11-11", "FI", "FISV") in pairs

    # Date range + search filters.
    recent_adds = meta.universe_changes_rows("SP500", action="ADDED", start="2026-12-21")
    assert {ev["symbol"] for ev in recent_adds} == {"LNG", "ROIV"}

    meta_hits = meta.universe_changes_rows("SP500", query="META")
    assert any(ev["action"] == "RENAMED" and ev["prev_symbol"] == "FB" for ev in meta_hits)

    with pytest.raises(ValueError, match="Unsupported action"):
        meta.universe_changes_rows("SP500", action="BOGUS")

    tsv = meta.export_universe_changes_tsv("SP500", action="RENAMED")
    lines = tsv.strip().split("\n")
    assert len(lines) == 38  # 1 header + 37 renames
    assert lines[0] == (
        "date\tuniverse_id\taction\tsymbol\tprev_symbol\tname\t"
        "composite_figi\tshare_class_figi\tcik"
    )


def test_instrument_history_by_figi_matches_ticker_scoped_cik_key(tmp_path: Path) -> None:
    import duckdb

    mem_path = tmp_path / "silver" / "universe_memberships.parquet"
    mem_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE m (
                universe_id VARCHAR, ticker VARCHAR, valid_from DATE, valid_to DATE,
                name VARCHAR, composite_figi VARCHAR, share_class_figi VARCHAR, cik VARCHAR
            );
            INSERT INTO m VALUES
              ('SP500', 'FOX',  DATE '2015-12-29', DATE '2019-03-19',
               '21CF B', NULL, NULL, '0001308161'),
              ('SP500', 'FOXA', DATE '2015-12-29', DATE '2019-03-19',
               '21CF A', NULL, NULL, '0001308161');
            """
        )
        con.execute(f"COPY m TO '{mem_path}' (FORMAT PARQUET)")
    finally:
        con.close()

    meta = RefdataClient(tmp_path)
    fox_rows = meta.instrument_history_by_figi("CIK:0001308161:FOX")
    assert [r["symbol"] for r in fox_rows] == ["FOX"]
    foxa_rows = meta.instrument_history_by_figi("CIK:0001308161:FOXA")
    assert [r["symbol"] for r in foxa_rows] == ["FOXA"]
    both_rows = meta.instrument_history_by_figi("CIK:0001308161")
    assert sorted(r["symbol"] or "" for r in both_rows) == ["FOX", "FOXA"]



