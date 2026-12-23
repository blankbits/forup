"""Out-of-core `.csv.gz` -> sorted ZSTD Parquet conversion powered by DuckDB.

Key design choices for quant tick data:
- Strictly lossless: preserves all raw columns, condition codes, and nanosecond
  UTC timestamps as `BIGINT` (never `DOUBLE`).
- Sorted by `(ticker, sip_timestamp, ...)` inside each daily Parquet file so
  Parquet row-group min/max statistics skip 95-99%+ of data on single-ticker
  queries while keeping full-market scans sequential.
- Out-of-core execution via DuckDB `memory_limit` + `temp_directory` spill so
  multi-GB trade/quote days convert cleanly inside a Cloud Run Job or laptop.
"""

from __future__ import annotations

import csv
import gzip
from dataclasses import dataclass
from pathlib import Path

import duckdb

from flatfile_ingest.config import ParquetConfig
from flatfile_ingest.datasets import DatasetSpec


@dataclass(frozen=True)
class ConversionStats:
    row_count: int
    distinct_tickers: int | None
    parquet_size_bytes: int
    columns: tuple[str, ...]


def _read_csv_gz_header(csv_gz_path: Path) -> list[str]:
    """Read only the header row of a gzipped CSV file."""
    with gzip.open(csv_gz_path, mode="rt", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader, [])
    return [col.strip() for col in header if col.strip()]


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def convert_csv_gz_to_parquet(
    csv_gz_path: Path,
    parquet_path: Path,
    spec: DatasetSpec,
    parquet_config: ParquetConfig,
    temp_dir: Path,
) -> ConversionStats:
    """Convert a Massive `.csv.gz` file into a sorted, ZSTD-compressed Parquet file."""
    header = _read_csv_gz_header(csv_gz_path)
    if not header:
        raise ValueError(f"Empty CSV header in {csv_gz_path}")

    header_set = set(header)
    # Only pass type overrides for columns actually present in this file's header
    # so historical schema additions/omissions never break conversion.
    active_types = {
        col: dtype for col, dtype in spec.column_types.items() if col in header_set
    }
    active_sort_cols = [col for col in spec.sort_columns if col in header_set]

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)

    types_clause = ""
    if active_types:
        pairs = ", ".join(
            f"{_quote_sql_str(col)}: {_quote_sql_str(dtype)}"
            for col, dtype in active_types.items()
        )
        types_clause = f", types={{{pairs}}}"

    order_clause = ""
    if active_sort_cols:
        order_clause = " ORDER BY " + ", ".join(_quote_ident(c) for c in active_sort_cols)

    compression = parquet_config.compression.upper()
    copy_options = [
        "FORMAT PARQUET",
        f"COMPRESSION {_quote_sql_str(compression)}",
        f"ROW_GROUP_SIZE {int(parquet_config.row_group_size)}",
    ]
    if compression == "ZSTD":
        copy_options.append(f"COMPRESSION_LEVEL {int(parquet_config.compression_level)}")

    select_sql = (
        f"SELECT * FROM read_csv({_quote_sql_str(str(csv_gz_path))}, "
        f"header=true, compression='gzip', nullstr='', auto_detect=true{types_clause})"
        f"{order_clause}"
    )
    copy_sql = (
        f"COPY ({select_sql}) TO {_quote_sql_str(str(parquet_path))} "
        f"({', '.join(copy_options)})"
    )

    con = duckdb.connect(database=":memory:")
    try:
        con.execute(f"SET memory_limit = {_quote_sql_str(parquet_config.duckdb_memory_limit)}")
        con.execute(f"SET threads = {int(parquet_config.duckdb_threads)}")
        con.execute(f"SET temp_directory = {_quote_sql_str(str(temp_dir))}")
        con.execute("SET preserve_insertion_order = false")

        con.execute(copy_sql)

        parquet_ref = f"read_parquet({_quote_sql_str(str(parquet_path))})"
        ticker_col = spec.ticker_column
        if ticker_col and ticker_col in header_set:
            row_count, distinct_tickers = con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT {_quote_ident(ticker_col)}) FROM {parquet_ref}"
            ).fetchone()
        else:
            (row_count,) = con.execute(f"SELECT COUNT(*) FROM {parquet_ref}").fetchone()
            distinct_tickers = None
    finally:
        con.close()

    return ConversionStats(
        row_count=int(row_count),
        distinct_tickers=int(distinct_tickers) if distinct_tickers is not None else None,
        parquet_size_bytes=parquet_path.stat().st_size,
        columns=tuple(header),
    )
