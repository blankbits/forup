"""DuckDB-backed read API for point-in-time refdata."""

from __future__ import annotations

import csv
import datetime as dt
import io
import json
import os
import shutil
import tempfile
import threading
import time
import weakref
from collections import defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import duckdb
from forup_lake.paths import resolve_lake_uris
from forup_lake.refdata import CoverageError
from forup_lake.refdata import coerce_date as _coerce_date
from forup_lake.storage import create_storage_backend

from refdata._common import to_float as _to_float
from refdata.build import MANIFEST_REL_PATH, MEMBERSHIPS_REL_PATH
from refdata.splits import SPLITS_SILVER_REL_PATH

DEFAULT_GCS_CACHE_TTL_SECONDS = 300.0

_TABLE_PATHS: dict[str, str] = {
    "universe_memberships": MEMBERSHIPS_REL_PATH,
    "splits": SPLITS_SILVER_REL_PATH,
}

DEFAULT_EXPORT_COLUMNS: tuple[str, ...] = (
    "as_of_date",
    "universe_id",
    "symbol",
    "composite_figi",
    "share_class_figi",
    "cik",
    "name",
    "valid_from",
    "valid_to",
)

DEFAULT_SPLITS_EXPORT_COLUMNS: tuple[str, ...] = (
    "execution_date",
    "ticker",
    "composite_figi",
    "split_from",
    "split_to",
    "split_ratio",
    "price_factor",
    "volume_factor",
    "adjustment_type",
    "validation_status",
    "observed_price_jump_ratio",
    "split_id",
)

DEFAULT_CHANGES_EXPORT_COLUMNS: tuple[str, ...] = (
    "date",
    "universe_id",
    "action",
    "symbol",
    "prev_symbol",
    "name",
    "composite_figi",
    "share_class_figi",
    "cik",
)

_VALID_CHANGE_ACTIONS: frozenset[str] = frozenset({"ADDED", "REMOVED", "RENAMED"})


def _format_cell(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, dt.date):
        return value.isoformat()
    return str(value)


def _row_to_split_dict(row: tuple[object, ...]) -> dict[str, object]:
    exec_date = row[0]
    return {
        "execution_date": (
            exec_date.isoformat() if isinstance(exec_date, dt.date) else str(exec_date)
        ),
        "ticker": str(row[1]),
        "composite_figi": str(row[2]) if row[2] is not None else None,
        "split_from": _to_float(row[3]),
        "split_to": _to_float(row[4]),
        "split_ratio": _to_float(row[5]),
        "price_factor": _to_float(row[6]),
        "volume_factor": _to_float(row[7]),
        "adjustment_type": str(row[8]),
        "validation_status": str(row[9]),
        "observed_price_jump_ratio": _to_float(row[10]) if row[10] is not None else None,
        "split_id": str(row[11]),
    }


def _row_to_interval_dict(row: tuple[object, ...]) -> dict[str, str | None]:
    return {
        "universe_id": str(row[0]),
        "symbol": str(row[1]),
        "composite_figi": str(row[2]) if row[2] is not None else None,
        "share_class_figi": str(row[3]) if row[3] is not None else None,
        "cik": str(row[4]) if row[4] is not None else None,
        "name": str(row[5]),
        "valid_from": row[6].isoformat() if isinstance(row[6], dt.date) else str(row[6]),
        "valid_to": (
            row[7].isoformat()
            if isinstance(row[7], dt.date)
            else (str(row[7]) if row[7] is not None else None)
        ),
    }


class RefdataClient:
    """Read-only client for Silver Parquet refdata tables.

    Works identically against local disk (`./data/refdata`) or GCS
    (`gs://<bucket>/refdata`). On GCS, Parquet tables are cached on local disk
    per manifest version with automatic TTL refresh so DuckDB queries run fast
    without requiring the `httpfs` extension.
    """

    def __init__(
        self,
        storage_uri: str | Path | None = None,
        *,
        cache_ttl_seconds: float | None = None,
    ) -> None:
        resolved = str(storage_uri) if storage_uri is not None else resolve_lake_uris().refdata_uri
        self._storage = create_storage_backend(resolved)
        self._is_gcs = self._storage.root_uri.startswith("gs://")
        if cache_ttl_seconds is not None:
            self._cache_ttl: float | None = cache_ttl_seconds
        else:
            self._cache_ttl = DEFAULT_GCS_CACHE_TTL_SECONDS if self._is_gcs else None
        self._lock = threading.Lock()
        self._manifest_cache: dict | None = None
        self._manifest_loaded_at = 0.0
        self._has_splits_cache: tuple[float, bool] | None = None
        self._local_cache_dir: Path | None = None
        self._cache_finalizer: weakref.finalize | None = None
        self._cached_tables: dict[str, tuple[str, Path]] = {}

    def close(self) -> None:
        """Remove any local GCS table cache directory and clear cached state."""
        with self._lock:
            self._manifest_cache = None
            self._manifest_loaded_at = 0.0
            self._has_splits_cache = None
            self._cached_tables.clear()
            fin = self._cache_finalizer
            self._cache_finalizer = None
            self._local_cache_dir = None
        if fin is not None:
            fin()

    def __enter__(self) -> RefdataClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    @property
    def storage_uri(self) -> str:
        return self._storage.root_uri

    def table_uri(self, table: str = "universe_memberships") -> str:
        """Return the URI for a Silver Parquet table."""
        if table not in _TABLE_PATHS:
            known = ", ".join(sorted(_TABLE_PATHS))
            raise KeyError(f"Unknown metadata table {table!r}; known tables: {known}")
        return self._storage.uri_for(_TABLE_PATHS[table])

    def refresh(self) -> None:
        """Clear cached manifest and downloaded local table references."""
        with self._lock:
            self._manifest_cache = None
            self._manifest_loaded_at = 0.0
            self._has_splits_cache = None
            self._cached_tables.clear()

    def manifest(self) -> dict:
        """Load and cache `_meta/manifest.json` (with TTL refresh on GCS)."""
        with self._lock:
            stale = (
                self._cache_ttl is not None
                and (time.monotonic() - self._manifest_loaded_at) >= self._cache_ttl
            )
            if self._manifest_cache is None or stale:
                raw = self._storage.read_text(MANIFEST_REL_PATH)
                if raw is None:
                    raise FileNotFoundError(
                        f"Manifest not found at {self._storage.uri_for(MANIFEST_REL_PATH)}. "
                        "Run `refdata build` first."
                    )
                loaded = json.loads(raw)
                self._manifest_cache = loaded
                self._manifest_loaded_at = time.monotonic()
            assert self._manifest_cache is not None
            return self._manifest_cache

    def _table_version_key(self, table: str) -> str:
        manifest = self.manifest()
        if table == "splits":
            splits_info = manifest.get("splits") or {}
            return (
                f"{splits_info.get('synced_at_utc') or ''}:"
                f"{splits_info.get('bronze_sha256') or ''}"
            )
        return str(manifest.get("built_at_utc") or "")

    def _local_table_path(self, table: str) -> str:
        """Return a local filesystem path for DuckDB `read_parquet(...)`."""
        if table not in _TABLE_PATHS:
            known = ", ".join(sorted(_TABLE_PATHS))
            raise KeyError(f"Unknown metadata table {table!r}; known tables: {known}")
        if not self._is_gcs:
            return self.table_uri(table)

        version_key = self._table_version_key(table)
        with self._lock:
            cached = self._cached_tables.get(table)
            if cached is not None and cached[0] == version_key and cached[1].is_file():
                return str(cached[1])
            if self._local_cache_dir is None:
                cache_dir = Path(tempfile.mkdtemp(prefix="refdata_cache_"))
                self._local_cache_dir = cache_dir
                self._cache_finalizer = weakref.finalize(
                    self, shutil.rmtree, cache_dir, ignore_errors=True
                )
            dest = self._local_cache_dir / f"{table}.parquet"
            tmp = self._local_cache_dir / f".{table}.{os.getpid()}.{time.monotonic_ns()}.tmp"
            try:
                self._storage.download_file(_TABLE_PATHS[table], tmp)
                os.replace(tmp, dest)
            finally:
                if tmp.exists():
                    tmp.unlink()
            self._cached_tables[table] = (version_key, dest)
            return str(dest)

    def has_splits(self) -> bool:
        """Return True if `silver/splits.parquet` is published in the manifest or storage."""
        manifest_tables = self.manifest().get("tables") or {}
        if "splits" in manifest_tables:
            return True
        now = time.monotonic()
        with self._lock:
            cached = self._has_splits_cache
            if cached is not None and (
                self._cache_ttl is None or (now - cached[0]) < self._cache_ttl
            ):
                return cached[1]
        exists = self._storage.exists(SPLITS_SILVER_REL_PATH)
        with self._lock:
            self._has_splits_cache = (now, exists)
        return exists

    def splits_summary(self) -> dict[str, object]:
        """Return public summary metadata for the published splits table."""
        available = self.has_splits()
        info = self.manifest().get("splits")
        if not available or not isinstance(info, dict):
            return {
                "available": available,
                "row_count": 0,
                "figi_resolved_rows": 0,
                "in_scope_rows": 0,
                "min_execution_date": None,
                "max_execution_date": None,
                "synced_at_utc": None,
                "validation": None,
            }
        raw_val = info.get("validation")
        validation = (
            {
                "ok": bool(raw_val.get("ok")),
                "universe_id": raw_val.get("universe_id"),
                "bar_start_date": raw_val.get("bar_start_date"),
                "bar_end_date": raw_val.get("bar_end_date"),
                "splits_checked": int(raw_val.get("splits_checked") or 0),
                "verified_count": int(raw_val.get("verified_count") or 0),
                "verified_small_ratio_count": int(raw_val.get("verified_small_ratio_count") or 0),
                "mismatch_count": int(raw_val.get("mismatch_count") or 0),
                "unexplained_jump_count": int(raw_val.get("unexplained_jump_count") or 0),
            }
            if isinstance(raw_val, dict)
            else None
        )
        return {
            "available": True,
            "row_count": int(info.get("row_count") or 0),
            "figi_resolved_rows": int(info.get("figi_resolved_rows") or 0),
            "in_scope_rows": int(info.get("in_scope_rows") or 0),
            "min_execution_date": info.get("min_execution_date"),
            "max_execution_date": info.get("max_execution_date"),
            "synced_at_utc": info.get("synced_at_utc"),
            "validation": validation,
        }

    def universe_coverage(self, universe_id: str) -> tuple[dt.date, dt.date]:
        """Return `(coverage_start, coverage_end)` for `universe_id`."""
        uid = universe_id.upper()
        universes = self.manifest().get("universes", {})
        if uid not in universes:
            known = ", ".join(sorted(universes)) or "<none>"
            raise KeyError(f"Unknown universe {uid!r}; available universes: {known}")
        info = universes[uid]
        return (
            dt.date.fromisoformat(info["coverage_start"]),
            dt.date.fromisoformat(info["coverage_end"]),
        )

    def _check_coverage(
        self,
        universe_id: str,
        as_of: dt.date,
        allow_out_of_coverage: bool,
    ) -> None:
        start, end = self.universe_coverage(universe_id)
        if allow_out_of_coverage:
            return
        if as_of < start or as_of > end:
            raise CoverageError(
                f"Date {as_of.isoformat()} is outside {universe_id.upper()} coverage "
                f"[{start.isoformat()} .. {end.isoformat()}]. "
                "Pass allow_out_of_coverage=True to bypass."
            )

    def register_views(self, con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
        """Register Silver metadata Parquet tables as DuckDB views on `con`."""
        from forup_lake.duckdb_utils import quote_sql_str

        parquet_sql = quote_sql_str(self._local_table_path("universe_memberships"))
        con.execute(
            f"CREATE OR REPLACE VIEW universe_memberships AS "
            f"SELECT * FROM read_parquet({parquet_sql})"
        )
        if self.has_splits():
            splits_sql = quote_sql_str(self._local_table_path("splits"))
            con.execute(
                f"CREATE OR REPLACE VIEW splits AS SELECT * FROM read_parquet({splits_sql})"
            )
        return con

    def connect(self, threads: int | None = None) -> duckdb.DuckDBPyConnection:
        """Create an in-memory DuckDB connection with metadata views registered."""
        con = duckdb.connect(database=":memory:")
        if threads is not None:
            con.execute(f"SET threads = {int(threads)}")
        return self.register_views(con)

    def splits_relation(
        self,
        *,
        start: dt.date | str | None = None,
        end: dt.date | str | None = None,
        composite_figi: str | None = None,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> duckdb.DuckDBPyRelation:
        """Return a DuckDB relation over `refdata/silver/splits.parquet`."""
        if not self.has_splits():
            raise FileNotFoundError(
                f"Splits table not found at {self.table_uri('splits')}. "
                "Run `refdata sync-splits` first."
            )
        clauses: list[str] = []
        params: dict[str, object] = {"parquet_path": self._local_table_path("splits")}
        if start is not None:
            clauses.append("execution_date >= $start_date")
            params["start_date"] = _coerce_date(start)
        if end is not None:
            clauses.append("execution_date <= $end_date")
            params["end_date"] = _coerce_date(end)
        if composite_figi is not None:
            clauses.append("composite_figi = $composite_figi")
            params["composite_figi"] = composite_figi.strip()
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        conn = con if con is not None else self.connect()
        return conn.sql(
            f"""
            SELECT *
            FROM read_parquet($parquet_path)
            {where_sql}
            ORDER BY composite_figi NULLS LAST, execution_date, split_id
            """,
            params=params,
        )

    def splits_rows(
        self,
        *,
        universe_id: str | None = None,
        start: dt.date | str | None = None,
        end: dt.date | str | None = None,
        composite_figi: str | None = None,
        status: str | None = None,
        query: str | None = None,
        sort_by: str | None = None,
        sort_dir: str | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[list[dict[str, object]], int]:
        """Return `(rows, total_matched)` from `silver/splits.parquet` with filters & sorting."""
        if not self.has_splits():
            return [], 0

        _split_sort_cols = {
            "execution_date": "s.execution_date",
            "ticker": "s.ticker",
            "composite_figi": "s.composite_figi",
            "split_ratio": "s.split_ratio",
            "price_factor": "s.price_factor",
            "volume_factor": "s.volume_factor",
            "adjustment_type": "s.adjustment_type",
            "validation_status": "s.validation_status",
            "observed_price_jump_ratio": "s.observed_price_jump_ratio",
        }
        order_col = _split_sort_cols.get((sort_by or "").strip(), "s.execution_date")
        direction = "ASC" if (sort_dir or "").strip().lower() == "asc" else "DESC"
        if not sort_by:
            order_sql = "ORDER BY s.execution_date DESC, s.ticker ASC, s.split_id ASC"
        else:
            order_sql = f"ORDER BY {order_col} {direction} NULLS LAST, s.ticker ASC, s.split_id ASC"

        clauses: list[str] = []
        params: dict[str, object] = {
            "splits_path": self._local_table_path("splits"),
        }
        if universe_id is not None:
            uid = universe_id.strip().upper()
            self.universe_coverage(uid)
            params["memberships_path"] = self._local_table_path("universe_memberships")
            params["universe_id"] = uid
            clauses.append("COALESCE(s.validation_status, '') != 'out_of_scope'")
            clauses.append(
                """
                EXISTS (
                    SELECT 1
                    FROM read_parquet($memberships_path) m
                    WHERE m.universe_id = $universe_id
                      AND (
                          (
                              m.composite_figi IS NOT NULL
                              AND s.composite_figi IS NOT NULL
                              AND m.composite_figi = s.composite_figi
                          )
                          OR (
                              (m.composite_figi IS NULL OR s.composite_figi IS NULL)
                              AND upper(m.ticker) = upper(s.ticker)
                              AND s.execution_date >= m.valid_from
                          )
                      )
                      AND s.execution_date >= (m.valid_from - INTERVAL 120 DAY)
                      AND (m.valid_to IS NULL OR s.execution_date < m.valid_to)
                )
                """
            )
        if start is not None:
            clauses.append("s.execution_date >= $start_date")
            params["start_date"] = _coerce_date(start)
        if end is not None:
            clauses.append("s.execution_date <= $end_date")
            params["end_date"] = _coerce_date(end)
        if composite_figi is not None and composite_figi.strip():
            clauses.append("s.composite_figi = $composite_figi")
            params["composite_figi"] = composite_figi.strip()
        if status is not None and status.strip():
            clauses.append("s.validation_status = $status")
            params["status"] = status.strip()
        if query is not None and query.strip():
            clauses.append(
                """
                (
                    lower(s.ticker) LIKE $q
                    OR lower(coalesce(s.composite_figi, '')) LIKE $q
                    OR lower(s.adjustment_type) LIKE $q
                    OR lower(s.validation_status) LIKE $q
                )
                """
            )
            params["q"] = f"%{query.strip().lower()}%"

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        limit_sql = ""
        if limit is not None:
            limit_sql = "LIMIT $limit OFFSET $offset"
            params["limit"] = int(limit)
            params["offset"] = max(0, int(offset))

        con = duckdb.connect(database=":memory:")
        try:
            count_params = {k: v for k, v in params.items() if k not in {"limit", "offset"}}
            total_row = con.execute(
                f"SELECT COUNT(*) FROM read_parquet($splits_path) s {where_sql}",
                count_params,
            ).fetchone()
            total_matched = int(total_row[0]) if total_row is not None else 0
            fetched = con.execute(
                f"""
                SELECT s.execution_date, s.ticker, s.composite_figi, s.split_from,
                       s.split_to, s.split_ratio, s.price_factor, s.volume_factor,
                       s.adjustment_type, s.validation_status,
                       s.observed_price_jump_ratio, s.split_id
                FROM read_parquet($splits_path) s
                {where_sql}
                {order_sql}
                {limit_sql}
                """,
                params,
            ).fetchall()
        finally:
            con.close()

        return [_row_to_split_dict(row) for row in fetched], total_matched

    def export_splits_tsv(
        self,
        *,
        universe_id: str | None = None,
        start: dt.date | str | None = None,
        end: dt.date | str | None = None,
        composite_figi: str | None = None,
        status: str | None = None,
        query: str | None = None,
        columns: Sequence[str] | None = None,
    ) -> str:
        """Export all matching rows from `silver/splits.parquet` as a clean TSV."""
        selected = tuple(columns) if columns is not None else DEFAULT_SPLITS_EXPORT_COLUMNS
        if not selected:
            raise ValueError("columns must contain at least one column name")
        unknown = [col for col in selected if col not in DEFAULT_SPLITS_EXPORT_COLUMNS]
        if unknown:
            known = ", ".join(DEFAULT_SPLITS_EXPORT_COLUMNS)
            raise ValueError(
                f"Unknown export column(s): {', '.join(unknown)}; valid columns: {known}"
            )
        rows, _total = self.splits_rows(
            universe_id=universe_id,
            start=start,
            end=end,
            composite_figi=composite_figi,
            status=status,
            query=query,
            limit=None,
        )
        buf = io.StringIO()
        writer = csv.writer(buf, delimiter="\t", lineterminator="\n")
        writer.writerow(selected)
        for row in rows:
            writer.writerow([_format_cell(row.get(col)) for col in selected])
        return buf.getvalue()

    def instrument_splits_rows(
        self,
        *,
        composite_figis: Sequence[str] = (),
        ticker: str | None = None,
    ) -> list[dict[str, object]]:
        """Return corporate splits linked by `composite_figis` (or fallback `ticker`)."""
        if not self.has_splits():
            return []

        figis = sorted({str(f).strip() for f in composite_figis if f and str(f).strip()})
        splits_path = self._local_table_path("splits")
        con = duckdb.connect(database=":memory:")
        try:
            if figis:
                placeholders = ", ".join("?" for _ in figis)
                fetched = con.execute(
                    f"""
                    SELECT execution_date, ticker, composite_figi, split_from,
                           split_to, split_ratio, price_factor, volume_factor,
                           adjustment_type, validation_status,
                           observed_price_jump_ratio, split_id
                    FROM read_parquet(?)
                    WHERE composite_figi IN ({placeholders})
                    ORDER BY execution_date DESC, split_id ASC
                    """,
                    [splits_path, *figis],
                ).fetchall()
            elif ticker and ticker.strip():
                fetched = con.execute(
                    """
                    SELECT execution_date, ticker, composite_figi, split_from,
                           split_to, split_ratio, price_factor, volume_factor,
                           adjustment_type, validation_status,
                           observed_price_jump_ratio, split_id
                    FROM read_parquet(?)
                    WHERE upper(ticker) = upper(?)
                    ORDER BY execution_date DESC, split_id ASC
                    """,
                    [splits_path, ticker.strip()],
                ).fetchall()
            else:
                fetched = []
        finally:
            con.close()

        return [_row_to_split_dict(row) for row in fetched]

    def instrument_history_by_figi(self, composite_figi: str) -> list[dict[str, str | None]]:
        """Return membership intervals matching `composite_figi` (or `CIK:<cik>[:<ticker>]`)."""
        key = composite_figi.strip()
        if not key:
            return []

        memberships_path = self._local_table_path("universe_memberships")
        con = duckdb.connect(database=":memory:")
        try:
            fetched = con.execute(
                """
                SELECT universe_id, ticker, composite_figi, share_class_figi, cik, name,
                       valid_from, valid_to
                FROM read_parquet(?)
                WHERE composite_figi = ?
                   OR ('CIK:' || coalesce(cik, '') || ':' || upper(ticker)) = ?
                   OR ('CIK:' || coalesce(cik, '')) = ?
                ORDER BY universe_id, valid_from
                """,
                [memberships_path, key, key, key],
            ).fetchall()
        finally:
            con.close()

        return [_row_to_interval_dict(row) for row in fetched]

    def universe_members_relation(
        self,
        universe_id: str,
        as_of: dt.date | str,
        *,
        allow_out_of_coverage: bool = False,
        query: str | None = None,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> duckdb.DuckDBPyRelation:
        """Return a DuckDB relation of active rows for `universe_id` on `as_of`."""
        uid = universe_id.upper()
        as_of_date = _coerce_date(as_of)
        self._check_coverage(uid, as_of_date, allow_out_of_coverage)

        params: dict[str, object] = {
            "parquet_path": self._local_table_path("universe_memberships"),
            "universe_id": uid,
            "as_of": as_of_date,
        }
        q_sql = ""
        if query is not None and query.strip():
            params["q"] = f"%{query.strip().lower()}%"
            q_sql = """
              AND (
                  lower(ticker) LIKE $q
                  OR lower(name) LIKE $q
                  OR lower(coalesce(composite_figi, '')) LIKE $q
                  OR lower(coalesce(share_class_figi, '')) LIKE $q
                  OR lower(coalesce(cik, '')) LIKE $q
              )
            """

        conn = con if con is not None else self.connect()
        return conn.sql(
            f"""
            SELECT *
            FROM read_parquet($parquet_path)
            WHERE universe_id = $universe_id
              AND valid_from <= $as_of
              AND (valid_to IS NULL OR $as_of < valid_to)
              {q_sql}
            ORDER BY ticker
            """,
            params=params,
        )

    def universe_members(
        self,
        universe_id: str,
        as_of: dt.date | str,
        *,
        id_type: Literal["symbol", "figi"] = "symbol",
        allow_out_of_coverage: bool = False,
        strict_figi: bool = True,
    ) -> list[str]:
        """Return sorted constituents for `universe_id` on `as_of` as tickers or FIGIs."""
        if id_type not in {"symbol", "figi"}:
            raise ValueError(f"Unsupported id_type {id_type!r}; expected 'symbol' or 'figi'")

        con = self.connect()
        try:
            rel = self.universe_members_relation(
                universe_id,
                as_of,
                allow_out_of_coverage=allow_out_of_coverage,
                con=con,
            )
            if id_type == "symbol":
                rows = rel.project("ticker").fetchall()
                return [str(row[0]) for row in rows]

            rows = rel.project("ticker, composite_figi").fetchall()
            missing = [str(sym) for sym, figi in rows if not figi]
            if missing and strict_figi:
                sample = ", ".join(missing[:10])
                suffix = f" (+{len(missing) - 10} more)" if len(missing) > 10 else ""
                raise ValueError(
                    f"Missing FIGI for {len(missing)} constituent(s) of {universe_id.upper()} "
                    f"on {_coerce_date(as_of).isoformat()}: {sample}{suffix}. "
                    "Pass strict_figi=False to omit unmapped rows."
                )
            return sorted(str(figi) for _sym, figi in rows if figi)
        finally:
            con.close()

    def export_universe_tsv(
        self,
        universe_id: str,
        as_of: dt.date | str,
        output_path: str | Path | None = None,
        *,
        columns: Sequence[str] | None = None,
        query: str | None = None,
        allow_out_of_coverage: bool = False,
    ) -> str | Path:
        """Export active constituents for `universe_id` on `as_of` as a clean TSV.

        Returns the TSV text when `output_path` is `None`, or writes atomically to
        `output_path` and returns the resolved `Path`.
        """
        selected = tuple(columns) if columns is not None else DEFAULT_EXPORT_COLUMNS
        if not selected:
            raise ValueError("columns must contain at least one column name")
        valid_export_cols = (*DEFAULT_EXPORT_COLUMNS, "ticker")
        unknown = [col for col in selected if col not in valid_export_cols]
        if unknown:
            known = ", ".join(valid_export_cols)
            raise ValueError(
                f"Unknown export column(s): {', '.join(unknown)}; valid columns: {known}"
            )

        uid = universe_id.upper()
        as_of_date = _coerce_date(as_of)
        db_cols = [col for col in selected if col != "as_of_date"]
        proj_cols = [
            "ticker AS symbol" if col == "symbol" else col for col in db_cols
        ]

        con = self.connect()
        try:
            rel = self.universe_members_relation(
                uid,
                as_of_date,
                allow_out_of_coverage=allow_out_of_coverage,
                query=query,
                con=con,
            )
            fetched = rel.project(", ".join(proj_cols)).fetchall() if proj_cols else []
            if not proj_cols:
                # Special case: caller requested only `as_of_date`.
                row_count = len(rel.project("ticker").fetchall())
                fetched = [() for _ in range(row_count)]
        finally:
            con.close()

        db_index = {col: idx for idx, col in enumerate(db_cols)}
        buf = io.StringIO()
        writer = csv.writer(buf, delimiter="\t", lineterminator="\n")
        writer.writerow(selected)
        for row in fetched:
            writer.writerow(
                [
                    as_of_date.isoformat()
                    if col == "as_of_date"
                    else _format_cell(row[db_index[col]])
                    for col in selected
                ]
            )
        tsv_text = buf.getvalue()

        if output_path is None:
            return tsv_text

        dest = Path(output_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        import threading

        tmp = dest.with_name(f".{dest.name}.tmp.{os.getpid()}.{threading.get_ident()}")
        try:
            tmp.write_text(tsv_text, encoding="utf-8")
            os.replace(tmp, dest)
        finally:
            if tmp.exists():
                tmp.unlink()
        return dest

    def universe_history(
        self,
        universe_id: str,
        *,
        start: dt.date | str | None = None,
        end: dt.date | str | None = None,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> duckdb.DuckDBPyRelation:
        """Return interval history for `universe_id`, optionally overlapping `[start, end]`."""
        uid = universe_id.upper()
        self.universe_coverage(uid)
        start_date = _coerce_date(start) if start is not None else None
        end_date = _coerce_date(end) if end is not None else None

        clauses = ["universe_id = $universe_id"]
        params: dict[str, object] = {
            "parquet_path": self._local_table_path("universe_memberships"),
            "universe_id": uid,
        }
        if start_date is not None:
            clauses.append("(valid_to IS NULL OR valid_to > $start_date)")
            params["start_date"] = start_date
        if end_date is not None:
            clauses.append("valid_from <= $end_date")
            params["end_date"] = end_date

        where_sql = " AND ".join(clauses)
        conn = con if con is not None else self.connect()
        return conn.sql(
            f"""
            SELECT *
            FROM read_parquet($parquet_path)
            WHERE {where_sql}
            ORDER BY valid_from, ticker
            """,
            params=params,
        )

    def list_universes(self) -> list[dict[str, object]]:
        """Return sorted metadata summaries for all universes in `_meta/manifest.json`."""
        universes = self.manifest().get("universes", {})
        result: list[dict[str, object]] = []
        for uid in sorted(universes):
            info = universes[uid]
            result.append(
                {
                    "universe_id": uid,
                    "name": str(info.get("name") or uid),
                    "coverage_start": info["coverage_start"],
                    "coverage_end": info["coverage_end"],
                    "row_count": int(info.get("row_count", 0)),
                    "active_count": int(info.get("active_count", 0)),
                    "distinct_symbols": int(info.get("distinct_symbols", 0)),
                    "figi_resolved_rows": int(info.get("figi_resolved_rows", 0)),
                    "figi_total_rows": int(info.get("figi_total_rows", 0)),
                    "description": str(info.get("description") or ""),
                    "reference_sources": list(info.get("reference_sources") or []),
                }
            )
        return result

    def universe_members_rows(
        self,
        universe_id: str,
        as_of: dt.date | str,
        *,
        allow_out_of_coverage: bool = False,
    ) -> list[dict[str, str | None]]:
        """Return active constituent dicts matching `DEFAULT_EXPORT_COLUMNS`."""
        uid = universe_id.upper()
        as_of_date = _coerce_date(as_of)
        as_of_iso = as_of_date.isoformat()

        con = self.connect()
        try:
            rel = self.universe_members_relation(
                uid,
                as_of_date,
                allow_out_of_coverage=allow_out_of_coverage,
                con=con,
            )
            fetched = rel.project(
                "universe_id, ticker, composite_figi, share_class_figi, cik, name, "
                "valid_from, valid_to"
            ).fetchall()
        finally:
            con.close()

        return [
            {
                "as_of_date": as_of_iso,
                "universe_id": str(row[0]),
                "symbol": str(row[1]),
                "composite_figi": str(row[2]) if row[2] is not None else None,
                "share_class_figi": str(row[3]) if row[3] is not None else None,
                "cik": str(row[4]) if row[4] is not None else None,
                "name": str(row[5]),
                "valid_from": row[6].isoformat() if isinstance(row[6], dt.date) else str(row[6]),
                "valid_to": (
                    row[7].isoformat()
                    if isinstance(row[7], dt.date)
                    else (str(row[7]) if row[7] is not None else None)
                ),
            }
            for row in fetched
        ]

    def symbol_history_rows(
        self,
        universe_id: str,
        symbol: str,
    ) -> list[dict[str, str | None]]:
        """Return all `[valid_from, valid_to)` intervals for `symbol` in `universe_id`."""
        uid = universe_id.upper()
        sym = symbol.strip().upper()
        self.universe_coverage(uid)
        if not sym:
            raise ValueError("ticker must be non-empty")

        con = self.connect()
        try:
            fetched = con.sql(
                """
                SELECT universe_id, ticker, composite_figi, share_class_figi, cik, name,
                       valid_from, valid_to
                FROM read_parquet($parquet_path)
                WHERE universe_id = $universe_id
                  AND upper(ticker) = $ticker
                ORDER BY valid_from
                """,
                params={
                    "parquet_path": self._local_table_path("universe_memberships"),
                    "universe_id": uid,
                    "ticker": sym,
                },
            ).fetchall()
        finally:
            con.close()

        return [_row_to_interval_dict(row) for row in fetched]

    def universe_changes_rows(
        self,
        universe_id: str,
        *,
        action: str | None = None,
        start: dt.date | str | None = None,
        end: dt.date | str | None = None,
        query: str | None = None,
    ) -> list[dict[str, str | None]]:
        """Derive ADDED, REMOVED, and FIGI/CIK-linked RENAMED events for `universe_id`."""
        uid = universe_id.upper()
        cov_start, _cov_end = self.universe_coverage(uid)

        action_filter: str | None = None
        if action is not None and action.strip() and action.strip().upper() != "ALL":
            normalized = action.strip().upper()
            if normalized not in _VALID_CHANGE_ACTIONS:
                allowed = ", ".join(sorted(_VALID_CHANGE_ACTIONS))
                raise ValueError(
                    f"Unsupported action {action!r}; expected ALL or one of: {allowed}"
                )
            action_filter = normalized

        start_date = _coerce_date(start) if start is not None else None
        end_date = _coerce_date(end) if end is not None else None
        q = query.strip().lower() if query is not None and query.strip() else None

        memberships_path = self._local_table_path("universe_memberships")
        con = duckdb.connect(database=":memory:")
        try:
            rows = con.execute(
                """
                SELECT ticker, valid_from, valid_to, name, composite_figi, share_class_figi, cik
                FROM read_parquet(?)
                WHERE universe_id = ?
                ORDER BY valid_from, ticker
                """,
                [memberships_path, uid],
            ).fetchall()
        finally:
            con.close()

        def _canonical_key(iid: str | None, cik: str | None) -> str | None:
            if iid:
                return f"FIGI:{iid}"
            if cik:
                return f"CIK:{cik}"
            return None

        opened: dict[
            tuple[dt.date, str | None],
            list[tuple[str, str, str | None, str | None, str | None]],
        ] = defaultdict(list)
        closed: dict[
            tuple[dt.date, str | None],
            list[tuple[str, str, str | None, str | None, str | None]],
        ] = defaultdict(list)

        for row in rows:
            sym = str(row[0])
            vf = row[1] if isinstance(row[1], dt.date) else dt.date.fromisoformat(str(row[1]))
            vt = (
                None
                if row[2] is None
                else (row[2] if isinstance(row[2], dt.date) else dt.date.fromisoformat(str(row[2])))
            )
            name = str(row[3])
            iid = str(row[4]) if row[4] is not None else None
            sc_figi = str(row[5]) if row[5] is not None else None
            cik = str(row[6]) if row[6] is not None else None
            ckey = _canonical_key(iid, cik)

            if vf > cov_start:
                opened[(vf, ckey)].append((sym, name, iid, sc_figi, cik))
            if vt is not None:
                closed[(vt, ckey)].append((sym, name, iid, sc_figi, cik))

        events: list[dict[str, str | None]] = []
        matched_closed_keys: set[tuple[dt.date, str | None]] = set()

        for (ev_date, ckey), o_list in opened.items():
            c_list = closed.get((ev_date, ckey), []) if ckey is not None else []
            if (
                ckey is not None
                and len(o_list) == 1
                and len(c_list) == 1
                and o_list[0][0] != c_list[0][0]
            ):
                new_sym, new_name, iid, sc_figi, cik = o_list[0]
                old_sym = c_list[0][0]
                matched_closed_keys.add((ev_date, ckey))
                events.append(
                    {
                        "date": ev_date.isoformat(),
                        "universe_id": uid,
                        "action": "RENAMED",
                        "symbol": new_sym,
                        "prev_symbol": old_sym,
                        "name": new_name,
                        "composite_figi": iid,
                        "share_class_figi": sc_figi,
                        "cik": cik,
                    }
                )
            else:
                for sym, name, iid, sc_figi, cik in o_list:
                    events.append(
                        {
                            "date": ev_date.isoformat(),
                            "universe_id": uid,
                            "action": "ADDED",
                            "symbol": sym,
                            "prev_symbol": None,
                            "name": name,
                            "composite_figi": iid,
                            "share_class_figi": sc_figi,
                            "cik": cik,
                        }
                    )

        for (ev_date, ckey), c_list in closed.items():
            if (ev_date, ckey) in matched_closed_keys:
                continue
            for sym, name, iid, sc_figi, cik in c_list:
                events.append(
                    {
                        "date": ev_date.isoformat(),
                        "universe_id": uid,
                        "action": "REMOVED",
                        "symbol": sym,
                        "prev_symbol": None,
                        "name": name,
                        "composite_figi": iid,
                        "share_class_figi": sc_figi,
                        "cik": cik,
                    }
                )

        filtered: list[dict[str, str | None]] = []
        for ev in events:
            ev_dt = dt.date.fromisoformat(str(ev["date"]))
            if action_filter is not None and ev["action"] != action_filter:
                continue
            if start_date is not None and ev_dt < start_date:
                continue
            if end_date is not None and ev_dt > end_date:
                continue
            if q is not None:
                hay = (
                    ev["symbol"],
                    ev["prev_symbol"],
                    ev["name"],
                    ev["composite_figi"],
                    ev["share_class_figi"],
                    ev["cik"],
                    ev["action"],
                )
                if not any(v and q in v.lower() for v in hay):
                    continue
            filtered.append(ev)

        filtered.sort(key=lambda r: (str(r["action"]), str(r["symbol"])))
        filtered.sort(key=lambda r: str(r["date"]), reverse=True)
        return filtered

    def export_universe_changes_tsv(
        self,
        universe_id: str,
        *,
        action: str | None = None,
        start: dt.date | str | None = None,
        end: dt.date | str | None = None,
        query: str | None = None,
        columns: Sequence[str] | None = None,
    ) -> str:
        """Export filtered change events for `universe_id` as a clean TSV."""
        selected = tuple(columns) if columns is not None else DEFAULT_CHANGES_EXPORT_COLUMNS
        if not selected:
            raise ValueError("columns must contain at least one column name")
        unknown = [col for col in selected if col not in DEFAULT_CHANGES_EXPORT_COLUMNS]
        if unknown:
            known = ", ".join(DEFAULT_CHANGES_EXPORT_COLUMNS)
            raise ValueError(
                f"Unknown export column(s): {', '.join(unknown)}; valid columns: {known}"
            )

        rows = self.universe_changes_rows(
            universe_id,
            action=action,
            start=start,
            end=end,
            query=query,
        )
        buf = io.StringIO()
        writer = csv.writer(buf, delimiter="\t", lineterminator="\n")
        writer.writerow(selected)
        for row in rows:
            writer.writerow([_format_cell(row.get(col)) for col in selected])
        return buf.getvalue()

