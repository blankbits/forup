"""Shared internal helpers for `refdata` (float coercion and `day_aggs_v1` staging)."""

from __future__ import annotations

import datetime as dt
import re
from pathlib import Path

from forup_lake.paths import massive_dataset_rel_path
from forup_lake.storage import StorageBackend, stage_local_inputs_parallel

DAY_AGGS_REL_PREFIX = "silver/us_stocks_sip/day_aggs_v1/"
MINUTE_AGGS_REL_PREFIX = "silver/us_stocks_sip/minute_aggs_v1/"
_DATE_IN_PATH_RE = re.compile(r"date=(\d{4}-\d{2}-\d{2})(?:/|__|$)")


def to_float(value: object) -> float:
    """Convert numeric/string DuckDB or JSON scalar to `float`."""
    if isinstance(value, (int, float, str)):
        return float(value)
    return float(str(value))


def day_aggs_rel_path(trading_date: dt.date) -> str:
    """Return canonical lake-relative path for `day_aggs_v1` on `trading_date`."""
    return massive_dataset_rel_path("us_stocks_sip/day_aggs_v1", trading_date)


def minute_aggs_rel_path(iso_date: str) -> str:
    """Return canonical lake-relative path for `minute_aggs_v1` on `iso_date`."""
    return massive_dataset_rel_path("us_stocks_sip/minute_aggs_v1", dt.date.fromisoformat(iso_date))


def list_day_aggs_files(
    massive_storage: StorageBackend,
    *,
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
) -> list[tuple[dt.date, str]]:
    """Discover `(trading_date, rel_path)` pairs under `silver/us_stocks_sip/day_aggs_v1`."""
    out: list[tuple[dt.date, str]] = []
    for rel in massive_storage.list_files(DAY_AGGS_REL_PREFIX):
        if not rel.endswith(".parquet"):
            continue
        match = _DATE_IN_PATH_RE.search(rel)
        if not match:
            continue
        day = dt.date.fromisoformat(match.group(1))
        if start_date is not None and day < start_date:
            continue
        if end_date is not None and day > end_date:
            continue
        out.append((day, rel))
    out.sort(key=lambda item: item[0])
    return out


def stage_day_aggs_paths(
    massive_storage: StorageBackend,
    day_files: list[tuple[dt.date, str]],
    tmpdir: str | Path,
    *,
    max_workers: int = 24,
) -> list[str]:
    """Return local Parquet paths for `day_files`, downloading GCS objects in parallel."""
    rels = [rel for _day, rel in day_files]
    staged = stage_local_inputs_parallel(
        massive_storage,
        rels,
        Path(tmpdir),
        max_workers=max_workers,
    )
    return [str(staged[rel]) for rel in rels]
