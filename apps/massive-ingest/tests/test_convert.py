"""Tests for out-of-core DuckDB .csv.gz -> sorted ZSTD Parquet conversion."""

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
    assert stats.expected_tickers is None
    assert stats.missing_tickers == ()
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

        # Verify ZSTD compression was written.
        compressions = {
            row[0]
            for row in con.execute(
                f"SELECT DISTINCT compression FROM parquet_metadata('{parquet_out}')"
            ).fetchall()
        }
        assert compressions == {"ZSTD"}
    finally:
        con.close()


def test_convert_filters_allowed_tickers_before_sort_and_tracks_missing(tmp_path: Path) -> None:
    csv_text = (
        "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
        "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
        'PENNY,37,,4,t-p,1766154600000000050,1.25,1,1766154600000000060,500,3,,\n'
        'MSFT,"12,37",,4,t-m,1766154600000000200,450.25,20,1766154600000000300,100,3,,\n'
        'AAPL,37,,12,t-a2,1766154600000000500,255.10,2,1766154600000000600,50,3,,\n'
        'AAPL,"12,14",0,4,t-a1,1766154600000000100,255.05,1,1766154600000000150,200,3,202,1766154600000000140\n'
    )
    csv_gz = tmp_path / "2026-12-19.csv.gz"
    parquet_out = tmp_path / "filtered.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/trades_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=2),
        temp_dir=tmp_path / "tmp",
        allowed_tickers=["AAPL", "BRK.B", "MSFT", "AAPL"],
    )

    assert stats.row_count == 3
    assert stats.distinct_tickers == 2
    assert stats.expected_tickers == 3
    assert stats.missing_tickers == ("BRK.B",)

    con = duckdb.connect(":memory:")
    try:
        rows = con.execute(
            f"SELECT ticker, sip_timestamp, conditions, trf_id "
            f"FROM read_parquet('{parquet_out}')"
        ).fetchall()
        assert [r[0] for r in rows] == ["AAPL", "AAPL", "MSFT"]
        assert rows[0][2] == "12,14"
        assert rows[0][3] == 202
    finally:
        con.close()


def test_convert_handles_zero_matching_tickers(tmp_path: Path) -> None:
    csv_text = (
        "ticker,volume,open,close,high,low,window_start,transactions\n"
        "XYZ,100,10.0,11.0,12.0,9.0,1766154600000000000,5\n"
    )
    csv_gz = tmp_path / "2026-12-19.csv.gz"
    parquet_out = tmp_path / "empty.parquet"
    _write_gz(csv_gz, csv_text)

    stats = convert_csv_gz_to_parquet(
        csv_gz_path=csv_gz,
        parquet_path=parquet_out,
        spec=get_dataset_spec("us_stocks_sip/day_aggs_v1"),
        parquet_config=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=1),
        temp_dir=tmp_path / "tmp",
        allowed_tickers=["AAPL", "MSFT"],
    )

    assert stats.row_count == 0
    assert stats.distinct_tickers == 0
    assert stats.expected_tickers == 2
    assert stats.missing_tickers == ("AAPL", "MSFT")
    assert parquet_out.is_file()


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
    assert stats.row_count == 25_001
    con = duckdb.connect(":memory:")
    try:
        conds = {
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT conditions FROM read_parquet('{parquet_out}')"
            ).fetchall()
        }
        assert conds == {"1", "1,82"}
    finally:
        con.close()

