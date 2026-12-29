"""Tests for out-of-core DuckDB .csv.gz -> sorted ZSTD Parquet V2 and 1s NBBO conversion."""

from __future__ import annotations

import gzip
from pathlib import Path

import duckdb

from massive_ingest.config import ParquetConfig
from massive_ingest.convert import convert_csv_gz_to_parquet
from massive_ingest.datasets import get_dataset_spec


def _write_gz(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, mode="wt", encoding="utf-8", newline="") as fh:
        fh.write(text)


def test_convert_trades_preserves_types_sorting_and_nulls(tmp_path: Path) -> None:
    csv_text = (
        "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
        "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
        'MSFT,"12,37",,4,tr-2,1766154600000000200,450.25,20,1766154600000000300,100,3,,\n'
        'AAPL,37,,12,tr-1,1766154600000000500,255.10,2,1766154600000000600,50,3,,\n'
        'AAPL,"12,14",0,4,tr-0,1766154600000000100,255.05,1,1766154600000000150,200,3,202,1766154600000000140\n'
    )
    csv_gz = tmp_path / "2026-12-19.csv.gz"
    parquet_out = tmp_path / "out" / "data.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/trades_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=2),
        temp_dir=tmp_path / "tmp",
    )

    assert stats.row_count == 3
    assert stats.distinct_tickers == 2
    assert stats.parquet_size_bytes > 0

    con = duckdb.connect(":memory:")
    try:
        schema = {
            row[0]: row[1]
            for row in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{parquet_out}')"
            ).fetchall()
        }
        # Nanosecond timestamps MUST stay BIGINT (int64), never DOUBLE.
        assert schema["sip_timestamp"] == "BIGINT"
        assert schema["participant_timestamp"] == "BIGINT"
        assert schema["trf_timestamp"] == "BIGINT"
        assert schema["sequence_number"] == "BIGINT"
        assert schema["price"] == "DOUBLE"
        assert schema["size"] == "UINTEGER"
        assert schema["conditions"] == "VARCHAR"
        assert schema["exchange"] == "SMALLINT"
        assert schema["tape"] == "TINYINT"

        rows = con.execute(
            f"SELECT ticker, sip_timestamp, conditions, trf_id, correction "
            f"FROM read_parquet('{parquet_out}')"
        ).fetchall()
        # Sorted by (ticker, sip_timestamp, sequence_number)
        assert [r[0] for r in rows] == ["AAPL", "AAPL", "MSFT"]
        assert rows[0][1] == 1766154600000000150
        assert rows[0][2] == "12,14"
        assert rows[0][3] == 202
        assert rows[0][4] == 0
        assert rows[1][1] == 1766154600000000600
        assert rows[1][3] is None
        assert rows[2][2] == "12,37"

        # Verify Parquet V2 DELTA_BINARY_PACKED encoding & ZSTD compression.
        meta_rows = con.execute(
            f"SELECT path_in_schema, encodings, compression "
            f"FROM parquet_metadata('{parquet_out}')"
        ).fetchall()
        assert {row[2] for row in meta_rows} == {"ZSTD"}
        by_col = {row[0]: row[1] for row in meta_rows}
        assert "DELTA_BINARY_PACKED" in by_col["sip_timestamp"]
    finally:
        con.close()


def test_convert_skip_sort_preserves_input_order(tmp_path: Path) -> None:
    csv_text = (
        "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
        "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
        'ZZZ,37,,4,t-1,1766154600000000100,10.0,1,1766154600000000200,100,3,,\n'
        'AAA,37,,12,t-2,1766154600000000300,20.0,2,1766154600000000400,50,3,,\n'
        'MMM,37,,12,t-3,1766154600000000500,30.0,3,1766154600000000600,25,3,,\n'
    )
    csv_gz = tmp_path / "2026-12-19.csv.gz"
    parquet_out = tmp_path / "stream_order.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/trades_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=1),
        temp_dir=tmp_path / "tmp",
        skip_sort=True,
    )

    assert stats.row_count == 3
    assert stats.distinct_tickers == 3
    con = duckdb.connect(":memory:")
    try:
        tickers = [
            r[0]
            for r in con.execute(f"SELECT ticker FROM read_parquet('{parquet_out}')").fetchall()
        ]
        assert tickers == ["ZZZ", "AAA", "MMM"]
        compressions = {
            row[0]
            for row in con.execute(
                f"SELECT DISTINCT compression FROM parquet_metadata('{parquet_out}')"
            ).fetchall()
        }
        assert compressions == {"ZSTD"}
    finally:
        con.close()


def test_convert_handles_extra_or_missing_columns_gracefully(tmp_path: Path) -> None:
    # Simulate a file missing `transactions` and adding an unexpected column `extra_flag`.
    csv_text = (
        "ticker,volume,open,close,high,low,window_start,extra_flag\n"
        "SPY,1000,600.0,601.5,602.0,599.5,1766154600000000000,yes\n"
    )
    csv_gz = tmp_path / "2026-12-19.csv.gz"
    parquet_out = tmp_path / "aggs.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/day_aggs_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=1),
        temp_dir=tmp_path / "tmp",
    )

    assert stats.row_count == 1
    assert "extra_flag" in stats.columns


def test_convert_handles_late_quoted_conditions_field(tmp_path: Path) -> None:
    header = (
        "ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,"
        "conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,"
        "tape,trf_timestamp\n"
    )
    # 25,000 unquoted rows first (beyond DuckDB's 20,480 sample_size), then a quoted "1,82" row.
    unquoted = "AAAP,19,25.32,1400,7,25.29,1300,1,1,1797987600000000000,1,1797949801623148711,3,0\n"
    late_quoted = (
        'AAAP,19,25.32,1400,7,25.29,1300,"1,82",1,1797987600000000000,'
        "8539104,1797949801623148711,3,0\n"
    )
    csv_gz = tmp_path / "quotes.csv.gz"
    parquet_out = tmp_path / "quotes.parquet"
    _write_gz(csv_gz, header + (unquoted * 25_000) + late_quoted)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/quotes_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=2),
        temp_dir=tmp_path / "tmp",
    )
    # All 25,001 quotes share the same ticker & second; "1,82" is valid (SIPGenerated).
    assert stats.row_count == 1
    assert stats.distinct_tickers == 1
    con = duckdb.connect(":memory:")
    try:
        row = con.execute(
            f"SELECT bucket_end_ts, last_sip_timestamp, quote_updates "
            f"FROM read_parquet('{parquet_out}')"
        ).fetchone()
        assert row == (1797949802000000000, 1797949801623148711, 25_001)
    finally:
        con.close()


def test_convert_quotes_1s_nbbo_cleaning_causality_and_tiebreak(tmp_path: Path) -> None:
    csv_text = (
        "ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,"
        "conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,"
        "tape,trf_timestamp\n"
        # BRK.A ($700k+) must NOT be dropped by stub filter.
        "BRK.A,12,700500.00,1,11,700000.00,1,0,,1766068200500000000,1,1766068200500000000,1,\n"
        # Sec 0: same-ns tie-broken deterministically by sequence_number=2 winning.
        "AAPL,12,250.60,5,11,250.40,7,1,,1766068200000000050,1,1766068200000000100,3,\n"
        'AAPL,12,250.62,8,11,250.42,9,"1,88",,1766068200000000060,2,1766068200000000100,3,\n'
        # Sec 0: NonFirm (20, 1,20), Closed (19), LULD pause (43), crossed, zero, stub ignored.
        "AAPL,12,260.00,1,11,240.00,1,20,,1766068200900000000,3,1766068200900000000,3,\n"
        'AAPL,12,261.00,1,11,241.00,1,"1,20",,1766068200910000000,3,1766068200910000000,3,\n'
        "AAPL,12,262.00,1,11,242.00,1,19,,1766068200920000000,3,1766068200920000000,3,\n"
        "AAPL,12,263.00,1,11,243.00,1,43,,1766068200930000000,3,1766068200930000000,3,\n"
        "AAPL,12,250.00,1,11,251.00,1,1,,1766068200950000000,4,1766068200950000000,3,\n"
        "AAPL,12,250.50,1,11,0.00,0,1,,1766068200955000000,5,1766068200955000000,3,\n"
        "AAPL,12,199999.99,1,11,0.01,1,1,,1766068200960000000,6,1766068200960000000,3,\n"
        # CTA Tape 1/2 auxiliary conditions "1,81" (2025) and "1,94" (2026) MUST be kept!
        'JPM,12,240.20,4,11,240.10,6,"1,81",,1766068200200000000,1,1766068200200000000,1,\n'
        'SPY,12,600.05,10,11,600.00,12,"1,94",,1766068200300000000,1,1766068200300000000,2,\n'
        # Sec 1: locked market (bid == ask) kept with is_locked=True.
        "AAPL,12,250.50,3,11,250.50,4,,,1766068201100000000,7,1766068201100000000,3,\n"
    )
    csv_gz = tmp_path / "quotes_clean.csv.gz"
    parquet_out = tmp_path / "quotes_1s.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/quotes_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=2),
        temp_dir=tmp_path / "tmp",
    )
    assert stats.row_count == 5
    assert stats.distinct_tickers == 4

    con = duckdb.connect(":memory:")
    try:
        rows = con.execute(f"SELECT * FROM read_parquet('{parquet_out}')").fetchall()
        cols = [d[0] for d in con.description]
        records = [dict(zip(cols, r, strict=True)) for r in rows]

        # Sorted by (ticker, bucket_end_ts)
        assert [(r["ticker"], r["bucket_end_ts"]) for r in records] == [
            ("AAPL", 1766068201000000000),
            ("AAPL", 1766068202000000000),
            ("BRK.A", 1766068201000000000),
            ("JPM", 1766068201000000000),
            ("SPY", 1766068201000000000),
        ]
        # Right-closed causal buckets strictly after last_sip_timestamp
        for rec in records:
            assert rec["bucket_end_ts"] > rec["last_sip_timestamp"]

        aapl_s0, aapl_s1, brka, jpm, spy = records
        # Invalid quotes (NonFirm/Closed/LULD/crossed/zero/stub) arrive AFTER valid quotes in sec 0,
        # so v4 MUST emit a tombstone row to block carry-forward of the superseded pre-halt quote.
        assert aapl_s0["is_valid_nbbo"] is False
        assert aapl_s0["bid_price"] is None
        assert aapl_s0["bid_size"] is None
        assert aapl_s0["ask_price"] is None
        assert aapl_s0["ask_size"] is None
        assert aapl_s0["bid_exchange"] is None
        assert aapl_s0["ask_exchange"] is None
        assert aapl_s0["quote_updates"] == 2
        assert aapl_s0["is_locked"] is False

        assert aapl_s1["is_valid_nbbo"] is True
        assert aapl_s1["bid_price"] == 250.50
        assert aapl_s1["ask_price"] == 250.50
        assert aapl_s1["quote_updates"] == 1
        assert aapl_s1["is_locked"] is True

        assert brka["is_valid_nbbo"] is True
        assert brka["bid_price"] == 700000.0
        assert brka["ask_price"] == 700500.0
        assert brka["quote_updates"] == 1

        assert jpm["is_valid_nbbo"] is True
        assert jpm["bid_price"] == 240.10
        assert jpm["ask_price"] == 240.20
        assert jpm["tape"] == 1
        assert spy["is_valid_nbbo"] is True
        assert spy["bid_price"] == 600.00
        assert spy["ask_price"] == 600.05
        assert spy["tape"] == 2

        from forup_lake.catalog import validate_parquet_schema

        assert validate_parquet_schema(parquet_out, "massive.silver.quotes_v1") == []

        meta_rows = con.execute(
            f"SELECT path_in_schema, encodings, compression "
            f"FROM parquet_metadata('{parquet_out}')"
        ).fetchall()
        assert {row[2] for row in meta_rows} == {"ZSTD"}
        by_col = {row[0]: row[1] for row in meta_rows}
        assert "DELTA_BINARY_PACKED" in by_col["bucket_end_ts"]
    finally:
        con.close()


def test_convert_quotes_1s_valid_tiebreak_and_recovery_from_invalid(tmp_path: Path) -> None:
    csv_text = (
        "ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,"
        "conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,"
        "tape,trf_timestamp\n"
        # Sec 0: same-ns valid tie-break (seq=2 wins)
        "AAPL,12,250.60,5,11,250.40,7,1,,1766068200000000050,1,1766068200000000100,3,\n"
        'AAPL,12,250.62,8,11,250.42,9,"1,88",,1766068200000000060,2,1766068200000000100,3,\n'
        # Sec 1: halt (43) followed by valid quote recovery -> is_valid_nbbo=True
        "AAPL,12,251.00,1,11,249.00,1,43,,1766068201100000000,3,1766068201100000000,3,\n"
        "AAPL,12,250.70,6,11,250.50,4,1,,1766068201500000000,4,1766068201500000000,3,\n"
        # Sec 2: valid quote followed by crossed quote -> tombstone
        "AAPL,12,250.80,3,11,250.60,3,1,,1766068202100000000,5,1766068202100000000,3,\n"
        "AAPL,12,250.50,1,11,250.90,1,1,,1766068202400000000,6,1766068202400000000,3,\n"
    )
    csv_gz = tmp_path / "quotes_recover.csv.gz"
    parquet_out = tmp_path / "quotes_recover.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/quotes_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
        temp_dir=tmp_path / "tmp",
    )
    assert stats.row_count == 3

    con = duckdb.connect(":memory:")
    try:
        rows = con.execute(
            f"""
            SELECT bid_price, bid_size, ask_price, ask_size, quote_updates, is_locked, is_valid_nbbo
            FROM read_parquet('{parquet_out}')
            ORDER BY bucket_end_ts
            """
        ).fetchall()
        assert rows == [
            (250.42, 9, 250.62, 8, 2, False, True),
            (250.50, 4, 250.70, 6, 1, False, True),
            (None, None, None, None, 1, False, False),
        ]
    finally:
        con.close()


def test_convert_preserves_existing_parquet_on_failure(tmp_path: Path) -> None:
    import pytest

    parquet_out = tmp_path / "out" / "data.parquet"
    parquet_out.parent.mkdir(parents=True, exist_ok=True)
    sentinel = b"EXISTING_VALID_PARQUET_SENTINEL"
    parquet_out.write_bytes(sentinel)

    bad_gz = tmp_path / "corrupt.csv.gz"
    bad_gz.write_bytes(b"not-a-valid-gzip-stream")

    with pytest.raises((duckdb.Error, OSError, ValueError)):
        convert_csv_gz_to_parquet(
            csv_gz_path=bad_gz,
            parquet_path=parquet_out,
            spec=get_dataset_spec("us_stocks_sip/day_aggs_v1"),
            parquet_config=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
            temp_dir=tmp_path / "tmp",
        )
    assert parquet_out.exists()
    assert parquet_out.read_bytes() == sentinel


def test_convert_quotes_1s_filters_non_finite_prices(tmp_path: Path) -> None:
    csv_text = (
        "ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,"
        "conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,"
        "tape,trf_timestamp\n"
        "AAPL,12,NaN,1,11,100.00,1,1,,1766068200100000000,1,1766068200100000000,3,\n"
        "AAPL,12,100.10,1,11,inf,1,1,,1766068200200000000,2,1766068200200000000,3,\n"
        "AAPL,12,100.10,5,11,100.00,4,1,,1766068200300000000,3,1766068200300000000,3,\n"
    )
    csv_gz = tmp_path / "quotes_nonfinite.csv.gz"
    parquet_out = tmp_path / "quotes_nonfinite.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/quotes_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
        temp_dir=tmp_path / "tmp",
    )
    assert stats.row_count == 1
    con = duckdb.connect(":memory:")
    try:
        row = con.execute(
            f"SELECT bid_price, ask_price, quote_updates FROM read_parquet('{parquet_out}')"
        ).fetchone()
        assert row == (100.00, 100.10, 1)
    finally:
        con.close()


def test_scale_memory_limit() -> None:
    from massive_ingest.convert import scale_memory_limit

    assert scale_memory_limit("20GB", 1) == "20GB"
    assert scale_memory_limit("20GB", 2) == "10000MB"
    assert scale_memory_limit("20GB", 4) == "5000MB"
    assert scale_memory_limit("512MB", 8) == "256MB"
    assert scale_memory_limit("2GiB", 2) == "1073MB"

