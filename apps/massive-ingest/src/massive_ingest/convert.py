"""Out-of-core `.csv.gz` -> ZSTD Parquet V2 conversion powered by DuckDB.

Key design choices for quant tick data:
- Lossless compression: Parquet V2 (`DELTA_BINARY_PACKED` on nanosecond
  timestamps/sequences, `BYTE_STREAM_SPLIT` on floats) + ZSTD level 9 +
  compact integer column widths, preserving all raw columns, condition codes,
  and nanosecond UTC timestamps as `BIGINT` (never `DOUBLE`).
- Optional sparse 1-second NBBO sampling (`sampling_mode="nbbo_1s"`, `v=4`):
  buckets all quotes into right-closed causal buckets
  `((sip_timestamp // 1e9) + 1) * 1e9` with deterministic
  `(sip_timestamp, sequence_number)` tie-breaking, counts only valid quotes in
  `quote_updates`, and emits `is_valid_nbbo = false` tombstone rows (with
  `NULL` bid/ask prices, sizes, and exchanges) when the latest quote in a
  second is invalid so downstream `ASOF JOIN`s cannot carry forward stale
  pre-halt or pre-crossed NBBOs; valid rows carry `is_valid_nbbo = true` and
  `is_locked`.
- Sorted by `(ticker, sip_timestamp, ...)` / `(ticker, bucket_end_ts)` so
  Parquet row-group min/max statistics skip 95-99%+ of data on single-ticker
  queries.
- Huge non-sampled multi-GB files can pass `skip_sort=True` to stream directly
  with `preserve_insertion_order = true`, avoiding OOM on Cloud Run `/tmp` tmpfs.
- Optional direct S3 streaming via DuckDB `httpfs` to avoid filling `/tmp`.
"""

from __future__ import annotations

import csv
import gzip
import os
import re
import threading
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb
from forup_lake.duckdb_utils import (
    configure_duckdb,
    parquet_copy_options,
)
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.storage import verify_local_parquet

from massive_ingest.config import ParquetConfig
from massive_ingest.datasets import (
    NBBO_1S_OUTPUT_COLUMNS,
    NBBO_EXCLUDED_QUOTE_CONDITIONS,
    DatasetSpec,
)
from massive_ingest.massive_s3 import DuckDBS3Credentials

_CANCEL_POLL_INTERVAL_SECONDS = 0.25
_NBBO_REQUIRED_COLUMNS = frozenset(
    {"ticker", "sip_timestamp", "bid_price", "ask_price", "bid_size", "ask_size"}
)


class ConversionCancelledError(RuntimeError):
    """Raised when DuckDB conversion is interrupted because a run was cancelled."""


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


def _build_nbbo_1s_select_sql(
    *,
    source_uri: str,
    header_set: set[str],
    types_clause: str,
    sort_output: bool,
) -> str:
    """Build DuckDB SQL for cleaned, causal right-closed 1s sparse NBBO snapshots."""
    seq_expr = (
        'COALESCE(src."sequence_number", -1::BIGINT)'
        if "sequence_number" in header_set
        else "-1::BIGINT"
    )
    bid_ex_expr = 'src."bid_exchange"' if "bid_exchange" in header_set else "NULL::SMALLINT"
    ask_ex_expr = 'src."ask_exchange"' if "ask_exchange" in header_set else "NULL::SMALLINT"
    tape_expr = 'src."tape"' if "tape" in header_set else "NULL::TINYINT"

    cond_ok_expr = "true"
    if "conditions" in header_set:
        excluded_codes_sql = ", ".join(
            _quote_sql_str(code) for code in NBBO_EXCLUDED_QUOTE_CONDITIONS
        )
        cond_ok_expr = f"""(
                    src."conditions" IS NULL
                    OR trim(src."conditions") = ''
                    OR NOT list_bool_or(
                        list_transform(
                            string_split(trim(src."conditions"), ','),
                            lambda c: trim(c, ' []') IN ({excluded_codes_sql})
                        )
                    )
                )"""

    order_clause = " ORDER BY ticker, bucket_end_ts" if sort_output else ""

    return f"""
        WITH tagged AS (
            SELECT
                src."ticker" AS ticker,
                ((src."sip_timestamp" // 1000000000) + 1) * 1000000000 AS bucket_end_ts,
                src."sip_timestamp" AS sip_timestamp,
                {seq_expr} AS seq_key,
                src."bid_price" AS bid_price,
                src."bid_size" AS bid_size,
                src."ask_price" AS ask_price,
                src."ask_size" AS ask_size,
                {bid_ex_expr} AS bid_exchange,
                {ask_ex_expr} AS ask_exchange,
                {tape_expr} AS tape,
                (
                    isfinite(src."bid_price")
                    AND isfinite(src."ask_price")
                    AND src."bid_price" > 0
                    AND src."ask_price" > 0
                    AND src."bid_size" > 0
                    AND src."ask_size" > 0
                    AND src."bid_price" <= src."ask_price"
                    AND NOT (src."bid_price" <= 0.01 AND src."ask_price" >= 100.0)
                    AND src."ask_price" <= src."bid_price" * 100.0
                    AND {cond_ok_expr}
                ) AS is_valid_quote
            FROM read_csv(
                {_quote_sql_str(source_uri)},
                header=true, compression='gzip', delim=',', quote='"', escape='"',
                nullstr='', auto_detect=true{types_clause}
            ) AS src
            WHERE src."ticker" IS NOT NULL
              AND src."sip_timestamp" IS NOT NULL
        ),
        sampled AS (
            SELECT
                ticker,
                bucket_end_ts,
                max(sip_timestamp) AS last_sip_timestamp,
                arg_max(
                    struct_pack(
                        bid_price := bid_price,
                        bid_size := bid_size,
                        ask_price := ask_price,
                        ask_size := ask_size,
                        bid_exchange := bid_exchange,
                        ask_exchange := ask_exchange,
                        tape := tape,
                        is_valid_quote := COALESCE(is_valid_quote, false)
                    ),
                    struct_pack(ts := sip_timestamp, seq := seq_key)
                ) AS snap,
                count(*) FILTER (WHERE COALESCE(is_valid_quote, false))::UINTEGER AS quote_updates
            FROM tagged
            GROUP BY ticker, bucket_end_ts
        )
        SELECT
            ticker,
            bucket_end_ts,
            last_sip_timestamp,
            CASE WHEN snap.is_valid_quote THEN snap.bid_price ELSE NULL::DOUBLE END AS bid_price,
            CASE WHEN snap.is_valid_quote THEN snap.bid_size ELSE NULL::UINTEGER END AS bid_size,
            CASE WHEN snap.is_valid_quote THEN snap.ask_price ELSE NULL::DOUBLE END AS ask_price,
            CASE WHEN snap.is_valid_quote THEN snap.ask_size ELSE NULL::UINTEGER END AS ask_size,
            CASE WHEN snap.is_valid_quote THEN snap.bid_exchange ELSE NULL::SMALLINT END
                AS bid_exchange,
            CASE WHEN snap.is_valid_quote THEN snap.ask_exchange ELSE NULL::SMALLINT END
                AS ask_exchange,
            snap.tape AS tape,
            quote_updates,
            CASE WHEN snap.is_valid_quote THEN (snap.bid_price = snap.ask_price) ELSE false END
                AS is_locked,
            snap.is_valid_quote AS is_valid_nbbo
        FROM sampled{order_clause}
    """


_MEMORY_LIMIT_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(B|KB|KIB|MB|MIB|GB|GIB|TB|TIB)\s*$", re.I)
_MEMORY_UNIT_BYTES = {
    "B": 1,
    "KB": 1_000,
    "KIB": 1024,
    "MB": 1_000_000,
    "MIB": 1024**2,
    "GB": 1_000_000_000,
    "GIB": 1024**3,
    "TB": 1_000_000_000_000,
    "TIB": 1024**4,
}


def scale_memory_limit(limit: str, workers: int, *, min_mb: int = 256) -> str:
    """Divide a DuckDB memory limit string across concurrent workers with a floor."""
    eff = max(1, int(workers))
    if eff == 1:
        return limit
    m = _MEMORY_LIMIT_RE.match(limit)
    if not m:
        return limit
    total_bytes = float(m.group(1)) * _MEMORY_UNIT_BYTES[m.group(2).upper()]
    per_worker_mb = max(min_mb, int(total_bytes // (eff * 1_000_000)))
    return f"{per_worker_mb}MB"


def _run_duckdb_conversion(
    con: duckdb.DuckDBPyConnection,
    *,
    source_uri: str,
    header: list[str],
    parquet_path: Path,
    spec: DatasetSpec,
    parquet_config: ParquetConfig,
    temp_dir: Path,
    duckdb_threads: int | None,
    duckdb_memory_limit: str | None = None,
    skip_sort: bool = False,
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
    use_nbbo_1s = spec.sampling_mode == "nbbo_1s" and _NBBO_REQUIRED_COLUMNS.issubset(header_set)

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    tmp_parquet = parquet_path.with_name(
        f"{parquet_path.name}.tmp.{os.getpid()}.{threading.get_ident()}"
    )
    tmp_parquet.unlink(missing_ok=True)

    threads = int(duckdb_threads if duckdb_threads is not None else parquet_config.duckdb_threads)
    memory_limit = duckdb_memory_limit or parquet_config.duckdb_memory_limit
    preserve_order = skip_sort and not use_nbbo_1s
    configure_duckdb(
        con,
        memory_limit=memory_limit,
        threads=max(threads, 1),
        temp_dir=temp_dir,
        preserve_insertion_order=preserve_order,
    )

    types_clause = ""
    if active_types:
        pairs = ", ".join(
            f"{_quote_sql_str(col)}: {_quote_sql_str(dtype)}"
            for col, dtype in active_types.items()
        )
        types_clause = f", types={{{pairs}}}"

    copy_opts_sql = parquet_copy_options(
        parquet_version=parquet_config.parquet_version,
        compression=parquet_config.compression,
        compression_level=parquet_config.compression_level,
        row_group_size=parquet_config.row_group_size,
    )
    copy_options = [copy_opts_sql]

    if use_nbbo_1s:
        select_sql = _build_nbbo_1s_select_sql(
            source_uri=source_uri,
            header_set=header_set,
            types_clause=types_clause,
            sort_output=not skip_sort,
        )
        output_columns: tuple[str, ...] = NBBO_1S_OUTPUT_COLUMNS
    else:
        order_clause = ""
        if not skip_sort and active_sort_cols:
            order_clause = " ORDER BY " + ", ".join(
                f"src.{_quote_ident(c)}" for c in active_sort_cols
            )
        select_sql = (
            f"SELECT src.* FROM read_csv({_quote_sql_str(source_uri)}, "
            f"header=true, compression='gzip', delim=',', quote='\"', escape='\"', "
            f"nullstr='', auto_detect=true{types_clause}) AS src"
            f"{order_clause}"
        )
        output_columns = tuple(header)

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
            except (OSError, duckdb.Error, RuntimeError):
                return

    try:
        if should_cancel is not None:
            watcher = threading.Thread(target=_watch_cancel, daemon=True)
            watcher.start()
        try:
            con.execute(copy_sql)
        except duckdb.Error as exc:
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
        rc_row = con.execute(f"SELECT COUNT(*) FROM {parquet_ref}").fetchone()
        assert rc_row is not None
        (row_count,) = rc_row

        distinct_tickers: int | None = None
        if ticker_col and ticker_col in header_set:
            dt_row = con.execute(
                f"SELECT COUNT(DISTINCT {_quote_ident(ticker_col)}) FROM {parquet_ref}"
            ).fetchone()
            assert dt_row is not None
            (distinct_tickers_val,) = dt_row
            distinct_tickers = int(distinct_tickers_val)

        parquet_size = tmp_parquet.stat().st_size
        os.replace(tmp_parquet, parquet_path)

        return ConversionStats(
            row_count=int(row_count),
            distinct_tickers=distinct_tickers,
            parquet_size_bytes=parquet_size,
            columns=output_columns,
        )
    except Exception:
        tmp_parquet.unlink(missing_ok=True)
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
    duckdb_threads: int | None = None,
    duckdb_memory_limit: str | None = None,
    skip_sort: bool = False,
    should_cancel: Callable[[], bool] | None = None,
) -> ConversionStats:
    """Convert a local Massive `.csv.gz` file into a ZSTD Parquet V2 file."""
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
            duckdb_threads=duckdb_threads,
            duckdb_memory_limit=duckdb_memory_limit,
            skip_sort=skip_sort,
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
    duckdb_threads: int | None = None,
    duckdb_memory_limit: str | None = None,
    skip_sort: bool = False,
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
            duckdb_threads=duckdb_threads,
            duckdb_memory_limit=duckdb_memory_limit,
            skip_sort=skip_sort,
            should_cancel=should_cancel,
        )
    finally:
        con.close()
