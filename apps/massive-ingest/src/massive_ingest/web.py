"""Stdlib HTTP server & JSON API for monitoring and controlling `massive-ingest` runs.

All run mutations (start, pause, resume, delete) delegate directly to the
`massive-ingest` CLI (`python -m massive_ingest.cli runs ... --json`), so the
Web UX and CLI share a single control path.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse
from zoneinfo import ZoneInfo

from massive_ingest.config import DEFAULT_DATASETS, PipelineConfig, resolve_refdata_uri
from massive_ingest.datasets import get_dataset_spec
from massive_ingest.manifest import DatasetManifest, ManifestEntry
from massive_ingest.massive_s3 import MassiveS3Client, iter_year_months
from massive_ingest.pipeline import silver_relative_path
from massive_ingest.runs import RunManager, validate_run_id
from massive_ingest.storage import create_storage_backend
from massive_ingest.universe import (
    CoverageError,
    UniverseCatalog,
    normalize_symbols,
    normalize_universe_names,
    parse_dates_spec,
    resolve_symbols_for_date,
)

logger = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).resolve().parent / "static"
MARKET_TZ = ZoneInfo("America/New_York")

_MIME_TYPES: dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
    ".png": "image/png",
}

DATASET_CATALOG: list[dict[str, Any]] = [
    {
        "id": "us_stocks_sip/trades_v1",
        "label": "Trades (Raw Ticks)",
        "short": "trades_v1",
        "description": (
            "Unaltered SIP trade ticks (price, size, exchange, conditions, ns timestamps)"
        ),
        "default": True,
    },
    {
        "id": "us_stocks_sip/quotes_v1",
        "label": "Quotes (Raw NBBO)",
        "short": "quotes_v1",
        "description": (
            "Unaltered SIP NBBO quote updates (bid/ask price, size, exchange, ns timestamps)"
        ),
        "default": True,
    },
    {
        "id": "us_stocks_sip/minute_aggs_v1",
        "label": "Minute Bars",
        "short": "minute_aggs_v1",
        "description": "1-minute OHLCV aggregates with transaction counts",
        "default": True,
    },
    {
        "id": "us_stocks_sip/day_aggs_v1",
        "label": "Daily Bars",
        "short": "day_aggs_v1",
        "description": "Daily OHLCV aggregates with transaction counts",
        "default": True,
    },
]

_CACHE_TTL_SECONDS = 30.0
_S3_MONTH_CACHE_TTL_SECONDS = 300.0
_MAX_S3_ESTIMATE_MONTHS = 4


def _easter_sunday(year: int) -> dt.date:
    """Anonymous Gregorian algorithm for Easter Sunday."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l_val = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l_val) // 451
    month = (h + l_val - 7 * m + 114) // 31
    day = ((h + l_val - 7 * m + 114) % 31) + 1
    return dt.date(year, month, day)


def _observed_holiday(day: dt.date) -> dt.date:
    if day.weekday() == 5:  # Saturday -> Friday
        return day - dt.timedelta(days=1)
    if day.weekday() == 6:  # Sunday -> Monday
        return day + dt.timedelta(days=1)
    return day


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> dt.date:
    first = dt.date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + dt.timedelta(days=offset + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> dt.date:
    if month == 12:
        nxt = dt.date(year + 1, 1, 1)
    else:
        nxt = dt.date(year, month + 1, 1)
    last = nxt - dt.timedelta(days=1)
    offset = (last.weekday() - weekday) % 7
    return last - dt.timedelta(days=offset)


def _nyse_holidays(year: int) -> set[dt.date]:
    holidays: set[dt.date] = {
        _observed_holiday(dt.date(year, 1, 1)),  # New Year's Day
        _nth_weekday(year, 1, 0, 3),  # MLK Day
        _nth_weekday(year, 2, 0, 3),  # Presidents' Day
        _easter_sunday(year) - dt.timedelta(days=2),  # Good Friday
        _last_weekday(year, 5, 0),  # Memorial Day
        _observed_holiday(dt.date(year, 7, 4)),  # Independence Day
        _nth_weekday(year, 9, 0, 1),  # Labor Day
        _nth_weekday(year, 11, 3, 4),  # Thanksgiving
        _observed_holiday(dt.date(year, 12, 25)),  # Christmas
    }
    if year >= 2022:
        holidays.add(_observed_holiday(dt.date(year, 6, 19)))  # Juneteenth
    return holidays


def _estimate_trading_dates(
    start_date: dt.date,
    end_date: dt.date,
    explicit_dates: frozenset[dt.date] | None,
    *,
    cap_today: bool = True,
) -> list[dt.date]:
    today_et = dt.datetime.now(MARKET_TZ).date()
    effective_end = min(end_date, today_et) if cap_today else end_date
    if effective_end < start_date:
        return []
    holiday_cache: dict[int, set[dt.date]] = {}
    out: list[dt.date] = []
    if explicit_dates is not None:
        candidates = [d for d in sorted(explicit_dates) if start_date <= d <= effective_end]
    else:
        candidates = []
        cur = start_date
        while cur <= effective_end:
            candidates.append(cur)
            cur += dt.timedelta(days=1)

    for day in candidates:
        if day.weekday() >= 5:
            continue
        hols = holiday_cache.get(day.year)
        if hols is None:
            hols = _nyse_holidays(day.year)
            holiday_cache[day.year] = hols
        if day in hols:
            continue
        out.append(day)
    return out


def _invoke_cli_runs(
    args: list[str],
    *,
    config_path: Path | None,
    backend_override: str | None,
) -> tuple[int, dict[str, Any]]:
    """Execute `massive-ingest runs ... --json` as a subprocess and parse its JSON response."""
    cmd = [sys.executable, "-m", "massive_ingest.cli"]
    if config_path is not None:
        cmd.extend(["--config", str(config_path)])
    cmd.extend(["runs", *args])
    if backend_override:
        cmd.extend(["--backend", backend_override])
    cmd.append("--json")

    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if proc.returncode != 0:
        err_msg = (proc.stderr or proc.stdout or f"CLI exited {proc.returncode}").strip()
        if err_msg.startswith("ERROR:"):
            err_msg = err_msg[len("ERROR:") :].strip()
        status = HTTPStatus.NOT_FOUND if "not found" in err_msg.lower() else HTTPStatus.BAD_REQUEST
        return int(status), {"error": err_msg}

    try:
        payload = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError:
        return int(HTTPStatus.INTERNAL_SERVER_ERROR), {
            "error": f"Invalid JSON from CLI: {(proc.stdout or '')[:200]}"
        }
    return int(HTTPStatus.OK), payload


def _build_storage_tree(files: list[dict[str, Any]]) -> dict[str, Any]:
    """Build a nested folder tree mirroring `silver/<group>/<dataset>/year=/month=/date=`."""
    root: dict[str, Any] = {
        "name": "silver",
        "path": "silver/",
        "file_count": 0,
        "total_rows": 0,
        "total_bytes": 0,
        "latest_ingested_at_utc": "",
        "children_map": {},
    }

    for rec in files:
        storage_path = str(rec["storage_path"])
        parts = storage_path.split("/")
        # Exclude filename (`data.parquet`) from folder nodes.
        folder_parts = parts[:-1] if len(parts) > 1 else parts
        if folder_parts and folder_parts[0] == "silver":
            folder_parts = folder_parts[1:]

        node = root
        node["file_count"] += 1
        node["total_rows"] += int(rec["row_count"])
        node["total_bytes"] += int(rec["silver_size_bytes"])
        ing_ts = str(rec.get("ingested_at_utc") or "")
        if ing_ts > node["latest_ingested_at_utc"]:
            node["latest_ingested_at_utc"] = ing_ts

        acc = ["silver"]
        for segment in folder_parts:
            acc.append(segment)
            cmap = node["children_map"]
            child = cmap.get(segment)
            if child is None:
                child = {
                    "name": segment,
                    "path": "/".join(acc) + "/",
                    "file_count": 0,
                    "total_rows": 0,
                    "total_bytes": 0,
                    "latest_ingested_at_utc": "",
                    "children_map": {},
                }
                cmap[segment] = child
            child["file_count"] += 1
            child["total_rows"] += int(rec["row_count"])
            child["total_bytes"] += int(rec["silver_size_bytes"])
            if ing_ts > child["latest_ingested_at_utc"]:
                child["latest_ingested_at_utc"] = ing_ts
            node = child

    def _finalize(node: dict[str, Any]) -> dict[str, Any]:
        cmap = node.pop("children_map")
        children = [_finalize(cmap[k]) for k in sorted(cmap)]
        # Sort date/month/year segments descending while keeping dataset names ascending.
        if children and any(
            c["name"].startswith(("year=", "month=", "date=")) for c in children
        ):
            children.sort(key=lambda c: c["name"], reverse=True)
        node["children"] = children
        return node

    return _finalize(root)


def _make_handler(
    config: PipelineConfig,
    *,
    config_path: Path | None,
    backend_override: str | None,
) -> type[BaseHTTPRequestHandler]:
    static_root = STATIC_DIR.resolve()
    storage = create_storage_backend(config.storage.root_uri)
    manager = RunManager.from_config(
        config,
        backend_override=backend_override,
        config_path=config_path,
    )
    refdata_uri = resolve_refdata_uri(config.storage.root_uri, config.universe.refdata_uri)

    index_lock = threading.Lock()
    index_cache: dict[str, Any] = {"ts": 0.0, "data": None}
    s3_month_lock = threading.Lock()
    s3_month_cache: dict[tuple[str, int, int], tuple[float, dict[dt.date, str]]] = {}

    def _invalidate_index() -> None:
        with index_lock:
            index_cache["ts"] = 0.0
            index_cache["data"] = None

    def _load_s3_month_etags(
        dataset: str,
        year: int,
        month: int,
    ) -> dict[dt.date, str] | None:
        if not (
            os.getenv("MASSIVE_S3_ACCESS_KEY_ID")
            and os.getenv("MASSIVE_S3_SECRET_ACCESS_KEY")
        ):
            return None
        key = (dataset, year, month)
        now = time.monotonic()
        with s3_month_lock:
            cached = s3_month_cache.get(key)
            if cached is not None and (now - cached[0]) < _S3_MONTH_CACHE_TTL_SECONDS:
                return cached[1]
        try:
            client = MassiveS3Client(config.massive)
            m_start = dt.date(year, month, 1)
            if month == 12:
                m_end = dt.date(year, 12, 31)
            else:
                m_end = dt.date(year, month + 1, 1) - dt.timedelta(days=1)
            found = client.list_files(dataset, m_start, m_end)
            etag_map = {rf.trading_date: rf.etag for rf in found}
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "S3 calendar lookup failed for %s %04d-%02d: %s",
                dataset,
                year,
                month,
                exc,
            )
            return None
        with s3_month_lock:
            s3_month_cache[key] = (now, etag_map)
        return etag_map

    def _load_lake_index(force_refresh: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        with index_lock:
            if (
                not force_refresh
                and index_cache["data"] is not None
                and (now - float(index_cache["ts"])) < _CACHE_TTL_SECONDS
            ):
                return index_cache["data"]

        catalog: UniverseCatalog | None = None
        universes_summary: list[dict[str, Any]] = []
        universe_error: str | None = None
        try:
            catalog = UniverseCatalog.load(refdata_uri)
            universes_summary = catalog.list_universe_summaries()
        except Exception as exc:  # noqa: BLE001
            universe_error = str(exc)
            logger.warning("Failed loading market-metadata catalog: %s", exc)

        known_dataset_ids = [item["id"] for item in DATASET_CATALOG]
        for ds in config.sync.datasets:
            if ds not in known_dataset_ids:
                known_dataset_ids.append(ds)

        manifests: dict[str, DatasetManifest] = {}
        silver_sizes_by_ds: dict[str, dict[str, int]] = {}
        records: list[dict[str, Any]] = []
        symbol_sets_by_key: dict[tuple[str, str], frozenset[str] | None] = {}
        lake_summary: list[dict[str, Any]] = []
        total_rows = 0
        total_silver_bytes = 0

        for ds_id in known_dataset_ids:
            try:
                manifest = DatasetManifest.load(ds_id, storage)
                silver_sizes = storage.list_files_with_sizes(f"silver/{ds_id}/")
            except Exception as exc:  # noqa: BLE001
                logger.warning("Failed loading lake summary for %s: %s", ds_id, exc)
                continue

            manifests[ds_id] = manifest
            silver_sizes_by_ds[ds_id] = silver_sizes
            dates = sorted(manifest.fingerprints)
            if not dates:
                lake_summary.append(
                    {
                        "dataset": ds_id,
                        "days": 0,
                        "start_date": None,
                        "end_date": None,
                        "rows": 0,
                        "silver_bytes": 0,
                    }
                )
                continue

            # Fetch full receipt JSONs in parallel so we always have ingested_at_utc & symbols.
            missing_entries = [d for d in dates if d not in manifest.entries]
            if missing_entries:
                with ThreadPoolExecutor(max_workers=16) as pool:
                    list(pool.map(manifest.read_entry, missing_entries))

            ds_rows = 0
            ds_bytes = 0
            for d_str in dates:
                entry: ManifestEntry | None = manifest.entries.get(d_str)
                fp = manifest.fingerprints[d_str]
                trading_date = dt.date.fromisoformat(d_str)
                rel_path = silver_relative_path(ds_id, trading_date)
                actual_size = silver_sizes.get(rel_path)

                expected_size = (
                    entry.silver_size_bytes if entry is not None else fp.silver_size_bytes
                )
                verified = bool(
                    actual_size is not None
                    and actual_size > 0
                    and (expected_size <= 0 or actual_size == expected_size)
                )

                universes_list = list(entry.universes if entry is not None else fp.universes)
                explicit_list = list(entry.explicit_symbols if entry is not None else ())
                u_hash = entry.universe_hash if entry is not None else fp.universe_hash
                is_full_market = u_hash == "" and not universes_list

                covered_set: frozenset[str] | None = None
                if not is_full_market:
                    sym_acc: set[str] = set()
                    if entry is not None and entry.covered_symbols:
                        sym_acc.update(entry.covered_symbols)
                    else:
                        sym_acc.update(explicit_list)
                        if universes_list and catalog is not None:
                            try:
                                resolved = catalog.resolve(
                                    trading_date,
                                    universes_list,
                                    carry_forward_latest=True,
                                )
                                sym_acc.update(resolved.symbols)
                            except Exception:  # noqa: BLE001
                                pass
                    covered_set = frozenset(sym_acc)

                symbol_sets_by_key[(ds_id, d_str)] = covered_set
                row_count = entry.row_count if entry is not None else fp.row_count
                silver_bytes = (
                    actual_size
                    if actual_size is not None
                    else (entry.silver_size_bytes if entry is not None else fp.silver_size_bytes)
                )
                ds_rows += row_count
                ds_bytes += silver_bytes
                preview = sorted(covered_set)[:8] if covered_set is not None else []
                sym_count = (
                    len(covered_set)
                    if covered_set is not None
                    else (entry.distinct_tickers if entry is not None else fp.distinct_tickers)
                )

                records.append(
                    {
                        "storage_path": rel_path,
                        "silver_uri": (
                            entry.silver_uri if entry is not None else storage.uri_for(rel_path)
                        ),
                        "dataset": ds_id,
                        "trading_date": d_str,
                        "ingested_at_utc": (
                            entry.ingested_at_utc if entry is not None else fp.ingested_at_utc
                        ),
                        "universes": universes_list,
                        "explicit_symbols": explicit_list,
                        "is_full_market": is_full_market,
                        "symbol_count": sym_count,
                        "symbol_preview": preview,
                        "row_count": row_count,
                        "distinct_tickers": (
                            entry.distinct_tickers if entry is not None else fp.distinct_tickers
                        ),
                        "expected_tickers": (
                            entry.expected_tickers if entry is not None else fp.expected_tickers
                        ),
                        "missing_tickers": list(entry.missing_tickers) if entry is not None else [],
                        "silver_size_bytes": silver_bytes,
                        "source_size_bytes": (
                            entry.source_size_bytes if entry is not None else 0
                        ),
                        "source_etag": entry.source_etag if entry is not None else fp.source_etag,
                        "verified": verified,
                    }
                )

            total_rows += ds_rows
            total_silver_bytes += ds_bytes
            lake_summary.append(
                {
                    "dataset": ds_id,
                    "days": len(dates),
                    "start_date": dates[0],
                    "end_date": dates[-1],
                    "rows": ds_rows,
                    "silver_bytes": ds_bytes,
                }
            )

        records.sort(key=lambda r: (r["trading_date"], r["dataset"]), reverse=True)
        index_data = {
            "catalog": catalog,
            "universes": universes_summary,
            "universe_error": universe_error,
            "manifests": manifests,
            "silver_sizes": silver_sizes_by_ds,
            "records": records,
            "symbol_sets": symbol_sets_by_key,
            "lake_summary": lake_summary,
            "totals": {"rows": total_rows, "silver_bytes": total_silver_bytes},
        }
        with index_lock:
            index_cache["ts"] = now
            index_cache["data"] = index_data
        return index_data

    def _build_ingested_payload(query: dict[str, list[str]]) -> dict[str, Any]:
        force_refresh = query.get("refresh", [""])[0] == "1"
        raw_symbols = query.get("symbol", [""])[0]
        raw_prefix = query.get("prefix", [""])[0].strip().lstrip("/")
        raw_dataset = query.get("dataset", [""])[0].strip("/")

        idx = _load_lake_index(force_refresh=force_refresh)
        filter_symbols = normalize_symbols([raw_symbols]) if raw_symbols.strip() else ()
        symbol_sets: dict[tuple[str, str], frozenset[str] | None] = idx["symbol_sets"]

        matched: list[dict[str, Any]] = []
        per_symbol_dates: dict[str, dict[str, set[str]]] = {
            sym: {} for sym in filter_symbols
        }

        for rec in idx["records"]:
            if raw_dataset and rec["dataset"] != raw_dataset:
                continue
            if raw_prefix and not rec["storage_path"].startswith(raw_prefix):
                continue

            covered = symbol_sets.get((rec["dataset"], rec["trading_date"]))
            if filter_symbols:
                present_syms: list[str] = []
                for sym in filter_symbols:
                    if covered is None or sym in covered:
                        present_syms.append(sym)
                        ds_map = per_symbol_dates[sym]
                        ds_map.setdefault(rec["dataset"], set()).add(rec["trading_date"])
                if not present_syms:
                    continue

            matched.append(rec)

        symbol_summary = [
            {
                "symbol": sym,
                "datasets": {
                    ds: sorted(date_set, reverse=True)
                    for ds, date_set in sorted(per_symbol_dates[sym].items())
                },
            }
            for sym in filter_symbols
        ]

        return {
            "storage_uri": storage.root_uri,
            "symbol_filter": list(filter_symbols),
            "prefix_filter": raw_prefix,
            "dataset_filter": raw_dataset,
            "total_files": len(matched),
            "total_rows": sum(int(r["row_count"]) for r in matched),
            "total_silver_bytes": sum(int(r["silver_size_bytes"]) for r in matched),
            "tree": _build_storage_tree(matched),
            "symbol_summary": symbol_summary,
            "files": matched,
        }

    def _build_estimate_payload(body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        raw_datasets = body.get("datasets")
        if not isinstance(raw_datasets, list) or not raw_datasets:
            return int(HTTPStatus.BAD_REQUEST), {"error": "Select at least one dataset."}
        datasets = list(dict.fromkeys(str(d).strip("/") for d in raw_datasets if str(d).strip()))
        if not datasets:
            return int(HTTPStatus.BAD_REQUEST), {"error": "Select at least one dataset."}

        raw_universes = body.get("universes")
        target_universes = (
            normalize_universe_names([str(u) for u in raw_universes])
            if isinstance(raw_universes, list) and raw_universes
            else ()
        )
        raw_syms = body.get("symbols")
        if isinstance(raw_syms, str):
            target_symbols = normalize_symbols([raw_syms]) if raw_syms.strip() else ()
        elif isinstance(raw_syms, list):
            target_symbols = normalize_symbols([str(s) for s in raw_syms])
        else:
            target_symbols = ()

        raw_dates = body.get("dates")
        date_tokens: list[str] | None = None
        if isinstance(raw_dates, str) and raw_dates.strip():
            date_tokens = [raw_dates.strip()]
        elif isinstance(raw_dates, list) and raw_dates:
            date_tokens = [str(d).strip() for d in raw_dates if str(d).strip()]

        start_raw = str(body.get("start_date") or "").strip()
        end_raw = str(body.get("end_date") or "").strip()
        try:
            start_d = dt.date.fromisoformat(start_raw) if start_raw else None
            end_d = dt.date.fromisoformat(end_raw) if end_raw else None
            min_d, max_d, explicit = parse_dates_spec(date_tokens, start=start_d, end=end_d)
        except ValueError as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": str(exc)}

        force = bool(body.get("force", False))
        carry_forward = body.get("carry_forward_latest") is not False
        force_refresh = bool(body.get("refresh", False))

        idx = _load_lake_index(force_refresh=force_refresh)
        catalog: UniverseCatalog | None = idx["catalog"]
        manifests: dict[str, DatasetManifest] = idx["manifests"]
        silver_sizes_by_ds: dict[str, dict[str, int]] = idx["silver_sizes"]

        if target_universes and catalog is None:
            return int(HTTPStatus.BAD_REQUEST), {
                "error": idx["universe_error"] or "market-metadata catalog unavailable."
            }

        months = iter_year_months(min_d, max_d)
        use_s3_calendar = len(months) <= _MAX_S3_ESTIMATE_MONTHS
        calendar_source = "nyse_estimate"

        # Precompute fallback NYSE trading dates once for multi-year ranges.
        fallback_dates = _estimate_trading_dates(min_d, max_d, explicit)
        universe_cache: dict[dt.date, Any] = {}

        total_files = 0
        skipped_files = 0
        to_ingest_files = 0
        expanding_files = 0
        by_dataset: list[dict[str, Any]] = []
        all_dates_seen: set[dt.date] = set()

        for ds_id in datasets:
            spec = get_dataset_spec(ds_id)
            manifest = manifests.get(ds_id)
            silver_sizes = silver_sizes_by_ds.get(ds_id, {})

            etag_by_date: dict[dt.date, str] = {}
            s3_ok = False
            if use_s3_calendar:
                s3_ok = True
                for y, m in months:
                    month_map = _load_s3_month_etags(ds_id, y, m)
                    if month_map is None:
                        s3_ok = False
                        break
                    for d_val, etag_val in month_map.items():
                        if min_d <= d_val <= max_d and (explicit is None or d_val in explicit):
                            etag_by_date[d_val] = etag_val

            if s3_ok:
                ds_dates = sorted(etag_by_date)
                calendar_source = "massive_s3"
            else:
                known_ingested = set()
                if manifest is not None:
                    for d_str in manifest.fingerprints:
                        d_val = dt.date.fromisoformat(d_str)
                        if min_d <= d_val <= max_d and (explicit is None or d_val in explicit):
                            known_ingested.add(d_val)
                ds_dates = sorted(set(fallback_dates) | known_ingested)

            ds_total = 0
            ds_skipped = 0
            ds_ingest = 0
            ds_expanding = 0

            for trading_date in ds_dates:
                all_dates_seen.add(trading_date)
                if trading_date not in universe_cache:
                    try:
                        universe_cache[trading_date] = resolve_symbols_for_date(
                            trading_date,
                            universes=target_universes,
                            explicit_symbols=target_symbols,
                            catalog=catalog,
                            carry_forward_latest=carry_forward,
                        )
                    except CoverageError as exc:
                        return int(HTTPStatus.BAD_REQUEST), {"error": str(exc)}
                resolved = universe_cache[trading_date]

                ds_total += 1
                if force or manifest is None:
                    ds_ingest += 1
                    continue

                silver_rel = silver_relative_path(ds_id, trading_date)
                should_ingest, reason, _merged = manifest.check_existing(
                    trading_date=trading_date,
                    source_etag=etag_by_date.get(trading_date, ""),
                    schema_version=spec.schema_version,
                    silver_rel_path=silver_rel,
                    silver_sizes=silver_sizes,
                    target_universe=resolved,
                    catalog=catalog,
                    force=False,
                )
                if not should_ingest:
                    ds_skipped += 1
                else:
                    ds_ingest += 1
                    if reason == "expanding_symbols":
                        ds_expanding += 1

            total_files += ds_total
            skipped_files += ds_skipped
            to_ingest_files += ds_ingest
            expanding_files += ds_expanding
            by_dataset.append(
                {
                    "dataset": ds_id,
                    "total": ds_total,
                    "skipped": ds_skipped,
                    "to_ingest": ds_ingest,
                    "expanding": ds_expanding,
                }
            )

        skip_fraction = (skipped_files / total_files) if total_files > 0 else 0.0
        return int(HTTPStatus.OK), {
            "total_files": total_files,
            "skipped_files": skipped_files,
            "to_ingest_files": to_ingest_files,
            "expanding_files": expanding_files,
            "skip_fraction": round(skip_fraction, 4),
            "skip_percent": round(skip_fraction * 100.0, 1),
            "calendar_source": calendar_source,
            "date_count": len(all_dates_seen),
            "force": force,
            "by_dataset": by_dataset,
        }

    class MassiveIngestHandler(BaseHTTPRequestHandler):
        server_version = "forup-massive-ingest/0.3"

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def _send_bytes(
            self,
            status: int,
            body: bytes,
            content_type: str,
            *,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            if extra_headers:
                for key, value in extra_headers.items():
                    self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self._send_bytes(
                status,
                body,
                "application/json; charset=utf-8",
                extra_headers={"Cache-Control": "no-store"},
            )

        def _send_error_json(self, status: int, message: str) -> None:
            self._send_json(status, {"error": message})

        def _read_json_body(self) -> dict[str, Any]:
            length_raw = self.headers.get("Content-Length", "0").strip()
            try:
                length = int(length_raw)
            except ValueError as exc:
                raise ValueError("Invalid Content-Length header") from exc
            if length <= 0:
                return {}
            if length > 1024 * 1024:
                raise ValueError("Request body too large")
            raw = self.rfile.read(length).decode("utf-8")
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError("Expected JSON object")
            return parsed

        def _serve_static(self, filename: str) -> None:
            candidate = (static_root / filename).resolve()
            if candidate.parent != static_root or not candidate.is_file():
                self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")
                return
            mime = _MIME_TYPES.get(candidate.suffix.lower(), "application/octet-stream")
            body = candidate.read_bytes()
            cache = (
                "no-store"
                if candidate.suffix.lower() in {".html", ".js", ".css"}
                else "public, max-age=300"
            )
            self._send_bytes(
                HTTPStatus.OK,
                body,
                mime,
                extra_headers={"Cache-Control": cache},
            )

        def _handle_start_run(self) -> None:
            try:
                body = self._read_json_body()
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                return

            cli_args: list[str] = ["start"]

            name = str(body.get("name") or "").strip()
            if name:
                cli_args.extend(["--name", name])

            universes = body.get("universes")
            if isinstance(universes, list) and universes:
                cleaned_u = [str(u).strip() for u in universes if str(u).strip()]
                if cleaned_u:
                    cli_args.extend(["--universes", *cleaned_u])

            symbols = body.get("symbols")
            if isinstance(symbols, str) and symbols.strip():
                cli_args.extend(["--symbols", symbols.strip()])
            elif isinstance(symbols, list) and symbols:
                cleaned_s = [str(s).strip() for s in symbols if str(s).strip()]
                if cleaned_s:
                    cli_args.extend(["--symbols", *cleaned_s])

            dates = body.get("dates")
            start_date = str(body.get("start_date") or "").strip()
            end_date = str(body.get("end_date") or "").strip()
            if isinstance(dates, str) and dates.strip():
                cli_args.extend(["--dates", dates.strip()])
            elif isinstance(dates, list) and dates:
                cleaned_d = [str(d).strip() for d in dates if str(d).strip()]
                if cleaned_d:
                    cli_args.extend(["--dates", *cleaned_d])
            elif start_date or end_date:
                if start_date:
                    cli_args.extend(["--start", start_date])
                if end_date:
                    cli_args.extend(["--end", end_date])

            datasets = body.get("datasets")
            if isinstance(datasets, list) and datasets:
                cleaned_ds = [str(d).strip() for d in datasets if str(d).strip()]
                if cleaned_ds:
                    cli_args.extend(["--datasets", *cleaned_ds])

            tasks = body.get("tasks")
            if tasks is not None:
                try:
                    cli_args.extend(["--tasks", str(max(1, int(tasks)))])
                except ValueError:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, "Invalid tasks value")
                    return

            workers = body.get("workers")
            if workers is not None:
                try:
                    cli_args.extend(["--workers", str(max(1, int(workers)))])
                except ValueError:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, "Invalid workers value")
                    return

            if body.get("force"):
                cli_args.append("--force")
            if body.get("keep_bronze"):
                cli_args.append("--keep-bronze")
            if body.get("dry_run"):
                cli_args.append("--dry-run")
            if body.get("carry_forward_latest") is False:
                cli_args.append("--no-carry-forward")

            status, payload = _invoke_cli_runs(
                cli_args,
                config_path=config_path,
                backend_override=backend_override,
            )
            if status == HTTPStatus.OK:
                status = HTTPStatus.CREATED
                _invalidate_index()
            self._send_json(status, payload)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            query = parse_qs(parsed.query)

            if path == "/":
                self._serve_static("index.html")
                return

            if path.startswith("/assets/"):
                rel = unquote(path[len("/assets/") :])
                if "/" in rel or "\\" in rel or not rel:
                    self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")
                    return
                self._serve_static(rel)
                return

            if path == "/api/health":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "service": "massive-ingest",
                        "backend": manager.backend_name,
                        "storage_uri": storage.root_uri,
                        "refdata_uri": refdata_uri,
                    },
                )
                return

            if path == "/api/meta":
                force_refresh = query.get("refresh", [""])[0] == "1"
                idx = _load_lake_index(force_refresh=force_refresh)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "storage_uri": storage.root_uri,
                        "refdata_uri": refdata_uri,
                        "backend": manager.backend_name,
                        "default_datasets": list(DEFAULT_DATASETS),
                        "datasets": DATASET_CATALOG,
                        "universes": idx["universes"],
                        "universe_error": idx["universe_error"],
                        "lake_summary": idx["lake_summary"],
                        "totals": idx["totals"],
                        "keep_bronze_default": config.storage.keep_bronze,
                    },
                )
                return

            if path == "/api/ingested":
                self._send_json(HTTPStatus.OK, _build_ingested_payload(query))
                return

            if path == "/api/ingested/symbols":
                ds_id = query.get("dataset", [""])[0].strip("/")
                d_str = query.get("date", [""])[0].strip()
                if not ds_id or not d_str:
                    self._send_error_json(
                        HTTPStatus.BAD_REQUEST,
                        "Query parameters 'dataset' and 'date' are required.",
                    )
                    return
                idx = _load_lake_index(force_refresh=False)
                rec = next(
                    (
                        r
                        for r in idx["records"]
                        if r["dataset"] == ds_id and r["trading_date"] == d_str
                    ),
                    None,
                )
                if rec is None:
                    self._send_error_json(HTTPStatus.NOT_FOUND, "Ingested file not found.")
                    return
                covered = idx["symbol_sets"].get((ds_id, d_str))
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "file": rec,
                        "is_full_market": covered is None,
                        "symbols": sorted(covered) if covered is not None else [],
                    },
                )
                return

            if path == "/api/runs":
                runs = manager.list_runs(reconcile=True)
                self._send_json(
                    HTTPStatus.OK,
                    {"backend": manager.backend_name, "runs": runs},
                )
                return

            if path.startswith("/api/runs/"):
                rest = path[len("/api/runs/") :].strip("/")
                if rest and "/" not in rest:
                    try:
                        rid = validate_run_id(unquote(rest))
                        data = manager.get_run(rid, reconcile=True)
                        self._send_json(HTTPStatus.OK, data)
                    except FileNotFoundError as exc:
                        self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                    except ValueError as exc:
                        self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                    return

            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

        def do_HEAD(self) -> None:  # noqa: N802
            self.do_GET()

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/api/runs/estimate":
                try:
                    body = self._read_json_body()
                except ValueError as exc:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                    return
                status, payload = _build_estimate_payload(body)
                self._send_json(status, payload)
                return

            if path == "/api/runs":
                self._handle_start_run()
                return

            if path.startswith("/api/runs/"):
                parts = path[len("/api/runs/") :].strip("/").split("/")
                if len(parts) == 2 and parts[1] in {"pause", "resume"}:
                    try:
                        rid = validate_run_id(unquote(parts[0]))
                    except ValueError as exc:
                        self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                        return
                    status, payload = _invoke_cli_runs(
                        [parts[1], rid],
                        config_path=config_path,
                        backend_override=backend_override,
                    )
                    if status == HTTPStatus.OK:
                        _invalidate_index()
                    self._send_json(status, payload)
                    return

            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

        def do_DELETE(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            query = parse_qs(parsed.query)

            if path == "/api/runs":
                cli_args = ["clear"]
                if query.get("include_active", [""])[0] == "1":
                    cli_args.append("--all")
                status, payload = _invoke_cli_runs(
                    cli_args,
                    config_path=config_path,
                    backend_override=backend_override,
                )
                if status == HTTPStatus.OK:
                    _invalidate_index()
                self._send_json(status, payload)
                return

            if path.startswith("/api/runs/"):
                parts = path[len("/api/runs/") :].strip("/").split("/")
                if len(parts) == 1 and parts[0]:
                    try:
                        rid = validate_run_id(unquote(parts[0]))
                    except ValueError as exc:
                        self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                        return
                    status, payload = _invoke_cli_runs(
                        ["delete", rid],
                        config_path=config_path,
                        backend_override=backend_override,
                    )
                    if status == HTTPStatus.OK:
                        _invalidate_index()
                    self._send_json(status, payload)
                    return

            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

    return MassiveIngestHandler


def create_server(
    config: PipelineConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    config_path: Path | None = None,
    backend_override: str | None = None,
) -> ThreadingHTTPServer:
    """Create a `ThreadingHTTPServer` serving the Massive Ingest monitor & control Web UX."""
    handler = _make_handler(
        config,
        config_path=config_path,
        backend_override=backend_override,
    )
    return ThreadingHTTPServer((host, port), handler)


def serve(
    config: PipelineConfig,
    *,
    host: str = "0.0.0.0",
    port: int = 8080,
    config_path: Path | None = None,
    backend_override: str | None = None,
) -> None:
    """Run the Massive Ingest Web UX until interrupted."""
    server = create_server(
        config,
        host=host,
        port=port,
        config_path=config_path,
        backend_override=backend_override,
    )
    bound_host, bound_port = server.server_address[:2]
    print(f"Massive Ingest Monitor listening at http://{bound_host}:{bound_port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
