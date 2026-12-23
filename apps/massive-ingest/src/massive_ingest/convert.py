"""Out-of-core `.csv.gz` -> sorted ZSTD Parquet conversion powered by DuckDB.

Key design choices for quant tick data:
- Strictly lossless: preserves all raw columns, condition codes, and nanosecond
  UTC timestamps as `BIGINT` (never `DOUBLE`).
- Optional point-in-time universe filtering pushed BEFORE sorting via `SEMI JOIN`
  so only target index constituents are sorted and written.
- Sorted by `(ticker, sip_timestamp, ...)` inside each daily Parquet file so
  Parquet row-group min/max statistics skip 95-99%+ of data on single-ticker
  queries while keeping full-market scans sequential.
- Out-of-core execution via DuckDB `memory_limit` + `temp_directory` spill so
  multi-GB trade/quote days convert cleanly inside a Cloud Run Job or laptop.
- Optional direct S3 streaming via DuckDB `httpfs` for multi-GB files (e.g.
  `quotes_v1`) to avoid filling Cloud Run `/tmp` tmpfs.
"""

from __future__ import annotations

import csv
import gzip
import os
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb

from massive_ingest.config import ParquetConfig
from massive_ingest.datasets import DatasetSpec
from massive_ingest.massive_s3 import DuckDBS3Credentials
from massive_ingest.storage import verify_local_parquet

_CANCEL_POLL_INTERVAL_SECONDS = 0.25


class ConversionCancelledError(RuntimeError):
    """Raised when DuckDB conversion is interrupted because a run was cancelled."""


@dataclass(frozen=True)
class ConversionStats:
    row_count: int
    distinct_tickers: int | None
    parquet_size_bytes: int
    columns: tuple[str, ...]
    expected_tickers: int | None = None
    missing_tickers: tuple[str, ...] = ()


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


def _run_duckdb_conversion(
    con: duckdb.DuckDBPyConnection,
    *,
    source_uri: str,
    header: list[str],
    parquet_path: Path,
    spec: DatasetSpec,
    parquet_config: ParquetConfig,
    temp_dir: Path,
    allowed_tickers: Sequence[str] | None,
    duckdb_threads: int | None,
    should_cancel: Callable[[], bool] | None = None,
) -> ConversionStats:
    if should_cancel is not None and should_cancel():
        raise ConversionCancelledError("Conversion cancelled")
    if not header:
        raise ValueError(f"Empty CSV header in {source_uri}")

    header_set = set(header)
    # Only pass type overrides for columns actually present in this file's header
    # so historical schema additions/omissions never break conversion.
    active_types = {
        col: dtype for col, dtype in spec.column_types.items() if col in header_set
    }
    active_sort_cols = [col for col in spec.sort_columns if col in header_set]
    ticker_col = spec.ticker_column
    filter_active = (
        allowed_tickers is not None
        and ticker_col is not None
        and ticker_col in header_set
    )
    allowed_list = (
        sorted(set(allowed_tickers)) if filter_active and allowed_tickers is not None else []
    )

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    tmp_parquet = parquet_path.with_name(f"{parquet_path.name}.tmp")
    tmp_parquet.unlink(missing_ok=True)

    threads = int(duckdb_threads if duckdb_threads is not None else parquet_config.duckdb_threads)
    con.execute(f"SET memory_limit = {_quote_sql_str(parquet_config.duckdb_memory_limit)}")
    con.execute(f"SET threads = {max(threads, 1)}")
    con.execute(f"SET temp_directory = {_quote_sql_str(str(temp_dir))}")
    con.execute("SET preserve_insertion_order = false")

    if filter_active:
        con.execute("CREATE TEMP TABLE _allowed_tickers (ticker VARCHAR PRIMARY KEY)")
        if allowed_list:
            con.executemany(
                "INSERT INTO _allowed_tickers VALUES (?)",
                [(sym,) for sym in allowed_list],
            )

    types_clause = ""
    if active_types:
        pairs = ", ".join(
            f"{_quote_sql_str(col)}: {_quote_sql_str(dtype)}"
            for col, dtype in active_types.items()
        )
        types_clause = f", types={{{pairs}}}"

    order_clause = ""
    if active_sort_cols:
        order_clause = " ORDER BY " + ", ".join(f"src.{_quote_ident(c)}" for c in active_sort_cols)

    compression = parquet_config.compression.upper()
    copy_options = [
        "FORMAT PARQUET",
        f"COMPRESSION {_quote_sql_str(compression)}",
        f"ROW_GROUP_SIZE {int(parquet_config.row_group_size)}",
    ]
    if compression == "ZSTD":
        copy_options.append(f"COMPRESSION_LEVEL {int(parquet_config.compression_level)}")

    join_clause = ""
    if filter_active and ticker_col is not None:
        join_clause = (
            f" SEMI JOIN _allowed_tickers AS u ON src.{_quote_ident(ticker_col)} = u.ticker"
        )

    select_sql = (
        f"SELECT src.* FROM read_csv({_quote_sql_str(source_uri)}, "
        f"header=true, compression='gzip', delim=',', quote='\"', escape='\"', "
        f"nullstr='', auto_detect=true{types_clause}) AS src"
        f"{join_clause}{order_clause}"
    )
    copy_sql = (
        f"COPY ({select_sql}) TO {_quote_sql_str(str(tmp_parquet))} "
        f"({', '.join(copy_options)})"
    )

    interrupted = threading.Event()
    done_event = threading.Event()
    watcher: threading.Thread | None = None

    def _watch_cancel() -> None:
        assert should_cancel is not None
        while not done_event.wait(_CANCEL_POLL_INTERVAL_SECONDS):
            try:
                if should_cancel():
                    interrupted.set()
                    con.interrupt()
                    return
            except Exception:  # noqa: BLE001
                return

    try:
        if should_cancel is not None:
            watcher = threading.Thread(target=_watch_cancel, daemon=True)
            watcher.start()
        try:
            con.execute(copy_sql)
        except Exception as exc:
            if interrupted.is_set() or (should_cancel is not None and should_cancel()):
                raise ConversionCancelledError("Conversion cancelled") from exc
            raise
        finally:
            done_event.set()
            if watcher is not None:
                watcher.join(timeout=2.0)

        if interrupted.is_set() or (should_cancel is not None and should_cancel()):
            raise ConversionCancelledError("Conversion cancelled")

        ok, reason = verify_local_parquet(tmp_parquet)
        if not ok:
            raise OSError(f"Converted Parquet failed integrity check ({reason}): {tmp_parquet}")

        parquet_ref = f"read_parquet({_quote_sql_str(str(tmp_parquet))})"
        (row_count,) = con.execute(f"SELECT COUNT(*) FROM {parquet_ref}").fetchone()

        distinct_tickers: int | None = None
        missing_tickers: tuple[str, ...] = ()
        expected_tickers: int | None = len(allowed_list) if filter_active else None

        if ticker_col and ticker_col in header_set:
            present_rows = con.execute(
                f"SELECT DISTINCT {_quote_ident(ticker_col)} FROM {parquet_ref}"
            ).fetchall()
            present_tickers = {str(row[0]) for row in present_rows if row[0] is not None}
            distinct_tickers = len(present_tickers)
            if filter_active:
                missing_tickers = tuple(sorted(set(allowed_list) - present_tickers))

        parquet_size = tmp_parquet.stat().st_size
        os.replace(tmp_parquet, parquet_path)

        return ConversionStats(
            row_count=int(row_count),
            distinct_tickers=distinct_tickers,
            parquet_size_bytes=parquet_size,
            columns=tuple(header),
            expected_tickers=expected_tickers,
            missing_tickers=missing_tickers,
        )
    except Exception:
        tmp_parquet.unlink(missing_ok=True)
        parquet_path.unlink(missing_ok=True)
        raise
    finally:
        done_event.set()
        if watcher is not None:
            watcher.join(timeout=2.0)
        tmp_parquet.unlink(missing_ok=True)


def convert_csv_gz_to_parquet(
    csv_gz_path: Path,
    parquet_path: Path,
    spec: DatasetSpec,
    parquet_config: ParquetConfig,
    temp_dir: Path,
    *,
    allowed_tickers: Sequence[str] | None = None,
    duckdb_threads: int | None = None,
    should_cancel: Callable[[], bool] | None = None,
) -> ConversionStats:
    """Convert a local Massive `.csv.gz` file into a sorted, ZSTD-compressed Parquet file."""
    header = _read_csv_gz_header(csv_gz_path)
    con = duckdb.connect(database=":memory:")
    try:
        return _run_duckdb_conversion(
            con,
            source_uri=str(csv_gz_path),
            header=header,
            parquet_path=parquet_path,
            spec=spec,
            parquet_config=parquet_config,
            temp_dir=temp_dir,
            allowed_tickers=allowed_tickers,
            duckdb_threads=duckdb_threads,
            should_cancel=should_cancel,
        )
    finally:
        con.close()


def convert_s3_csv_gz_to_parquet(
    s3_key: str,
    header: list[str],
    s3_creds: DuckDBS3Credentials,
    parquet_path: Path,
    spec: DatasetSpec,
    parquet_config: ParquetConfig,
    temp_dir: Path,
    *,
    allowed_tickers: Sequence[str] | None = None,
    duckdb_threads: int | None = None,
    should_cancel: Callable[[], bool] | None = None,
) -> ConversionStats:
    """Stream a Massive S3 `.csv.gz` object via DuckDB `httpfs` directly to Silver Parquet."""
    s3_uri = f"s3://{s3_creds.bucket}/{s3_key.lstrip('/')}"
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("LOAD httpfs")
        use_ssl_sql = "true" if s3_creds.use_ssl else "false"
        con.execute(
            f"""
            CREATE TEMP SECRET massive_s3 (
                TYPE S3,
                KEY_ID {_quote_sql_str(s3_creds.key_id)},
                SECRET {_quote_sql_str(s3_creds.secret_key)},
                REGION {_quote_sql_str(s3_creds.region)},
                ENDPOINT {_quote_sql_str(s3_creds.endpoint_host)},
                URL_STYLE 'path',
                USE_SSL {use_ssl_sql}
            )
            """
        )
        return _run_duckdb_conversion(
            con,
            source_uri=s3_uri,
            header=header,
            parquet_path=parquet_path,
            spec=spec,
            parquet_config=parquet_config,
            temp_dir=temp_dir,
            allowed_tickers=allowed_tickers,
            duckdb_threads=duckdb_threads,
            should_cancel=should_cancel,
        )
    finally:
        con.close()
