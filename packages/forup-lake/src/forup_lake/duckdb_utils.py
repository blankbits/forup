"""Shared DuckDB SQL quoting, tuning, Parquet COPY options, and bulk UNNEST insert helpers."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any, TypeVar

_T = TypeVar("_T")


def quote_sql_str(value: str) -> str:
    """Safely single-quote a string literal for DuckDB SQL."""
    return "'" + value.replace("'", "''") + "'"


def sql_path_list(paths: Sequence[Path | str]) -> str:
    """Render a DuckDB VARCHAR[] path literal."""
    return "[" + ", ".join(quote_sql_str(str(p)) for p in paths) + "]"


def configure_duckdb(
    con: Any,
    *,
    threads: int,
    memory_limit: str,
    temp_dir: Path | None = None,
    preserve_insertion_order: bool | None = None,
) -> None:
    """Apply standard `forup` DuckDB memory, thread, and temp directory pragmas."""
    con.execute(f"PRAGMA threads={max(1, int(threads))}")
    con.execute(f"PRAGMA memory_limit={quote_sql_str(memory_limit)}")
    if temp_dir is not None:
        temp_dir.mkdir(parents=True, exist_ok=True)
        con.execute(f"PRAGMA temp_directory={quote_sql_str(str(temp_dir))}")
    if preserve_insertion_order is not None:
        flag = "true" if preserve_insertion_order else "false"
        con.execute(f"SET preserve_insertion_order = {flag}")


def parquet_copy_options(
    *,
    compression: str = "zstd",
    compression_level: int = 3,
    parquet_version: str = "v2",
    row_group_size: int | None = None,
) -> str:
    """Render standard DuckDB `COPY ... TO ... (...)` options for ZSTD Parquet V2."""
    opts = [
        "FORMAT PARQUET",
        f"COMPRESSION {compression.upper()}",
        f"COMPRESSION_LEVEL {int(compression_level)}",
        f"PARQUET_VERSION {parquet_version.upper()}",
    ]
    if row_group_size is not None:
        opts.append(f"ROW_GROUP_SIZE {int(row_group_size)}")
    return ", ".join(opts)


def bulk_insert_unnest(
    con: Any,
    table_name: str,
    col_types: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> None:
    """Bulk-insert Python row tuples into a DuckDB table via vectorized UNNEST."""
    if not rows:
        return
    cols_data = [list(col) for col in zip(*rows, strict=True)]
    exprs = ", ".join(f"UNNEST(?::{dtype}[])" for dtype in col_types)
    con.execute(f"INSERT INTO {table_name} SELECT {exprs}", cols_data)


def configure_duckdb_from_config(
    con: Any,
    parquet_cfg: Any,
    temp_dir: Path,
    *,
    preserve_insertion_order: bool | None = False,
) -> None:
    """Configure DuckDB directly from a `ParquetConfig`-compatible object."""
    configure_duckdb(
        con,
        threads=parquet_cfg.duckdb_threads,
        memory_limit=parquet_cfg.duckdb_memory_limit,
        temp_dir=temp_dir,
        preserve_insertion_order=preserve_insertion_order,
    )


def slice_contiguous_shard(items: Sequence[_T], shard_index: int, shard_count: int) -> list[_T]:
    """Partition `items` into `shard_count` contiguous slices and return `shard_index`."""
    if shard_count <= 1:
        return list(items)
    n = len(items)
    base, rem = divmod(n, shard_count)
    start = shard_index * base + min(shard_index, rem)
    end = start + base + (1 if shard_index < rem else 0)
    return list(items[start:end])


def settled_bar_exprs(
    con: Any,
    bar_sql: str,
    *,
    table_alias: str = "",
) -> tuple[str, str, str, str, str]:
    """Return `(settled_high, settled_low, settled_close, settled_volume, settled_dollar_volume)`.

    Supports v3 lossless sparse override columns (including exact `settled_dollar_volume_override`
    when present, with proportional ratio fallback for earlier v3 files) and legacy v1/v2 dense
    `settled_*` columns seamlessly.
    """
    p = f"{table_alias}." if table_alias else ""
    cols = {
        str(r[0])
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({bar_sql})").fetchall()
    }
    if "settled_high_override" in cols:
        sh = (
            f"CASE WHEN {p}has_later_corrected_trade "
            f"THEN {p}settled_high_override ELSE {p}high END"
        )
        sl = (
            f"CASE WHEN {p}has_later_corrected_trade "
            f"THEN {p}settled_low_override ELSE {p}low END"
        )
        sc = (
            f"CASE WHEN {p}has_later_corrected_trade "
            f"THEN {p}settled_close_override ELSE {p}close END"
        )
        sv = (
            f"CASE WHEN {p}has_later_corrected_trade "
            f"THEN COALESCE({p}settled_volume_override, 0) ELSE {p}volume END"
        )
        if "settled_dollar_volume_override" in cols:
            sdv = (
                f"CASE WHEN {p}has_later_corrected_trade "
                f"THEN COALESCE({p}settled_dollar_volume_override, 0.0) ELSE {p}dollar_volume END"
            )
        else:
            sdv = (
                f"CASE WHEN {p}volume > 0 "
                f"THEN {p}dollar_volume * (({sv})::DOUBLE / {p}volume) ELSE 0.0 END"
            )
        return (sh, sl, sc, sv, sdv)
    sdv = (
        f"CASE WHEN {p}volume > 0 "
        f"THEN {p}dollar_volume * (({p}settled_volume)::DOUBLE / {p}volume) ELSE 0.0 END"
    )
    return (
        f"{p}settled_high",
        f"{p}settled_low",
        f"{p}settled_close",
        f"{p}settled_volume",
        sdv,
    )


def parquet_copy_options_from_config(
    parquet_cfg: Any,
    *,
    compression_level_override: int | None = None,
) -> str:
    """Render Parquet V2 COPY options directly from a `ParquetConfig`-compatible object."""
    level = (
        int(compression_level_override)
        if compression_level_override is not None
        else int(parquet_cfg.compression_level)
    )
    return parquet_copy_options(
        compression=parquet_cfg.compression,
        compression_level=level,
        parquet_version=parquet_cfg.parquet_version,
        row_group_size=parquet_cfg.row_group_size,
    )

