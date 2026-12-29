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
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from forup_lake.paths import massive_dataset_rel_path as silver_relative_path
from forup_lake.storage import create_storage_backend
from forup_web import (
    compose_app_css,
    compose_app_js,
    favicon_svg_bytes,
    method_not_allowed,
    parse_query_params,
    send_bytes,
    send_error_json,
    send_json,
    serve_http_with_graceful_shutdown,
    serve_static_file,
)

from massive_ingest.config import DEFAULT_DATASETS, PipelineConfig
from massive_ingest.datasets import DATASET_REGISTRY, get_dataset_spec
from massive_ingest.dates import parse_dates_spec
from massive_ingest.manifest import DatasetManifest, ManifestEntry
from massive_ingest.nyse_calendar import estimate_trading_dates as _estimate_trading_dates
from massive_ingest.reference import (
    REFERENCE_DATASETS,
    SPLITS_DATASET,
    TICKERS_DATASET,
    is_reference_dataset,
    list_reference_receipts,
)
from massive_ingest.runs import RunManager, validate_run_id
from massive_ingest.runs_backends import STORAGE_ERRORS

logger = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).resolve().parent / "static"

DATASET_CATALOG: list[dict[str, Any]] = [
    {
        "id": "us_stocks_sip/trades_v1",
        "label": "Trades (Raw Ticks)",
        "short": "trades_v1",
        "description": (
            "Full US market SIP trade ticks (lossless Parquet V2 ZSTD-9, ns timestamps)"
        ),
        "default": True,
    },
    {
        "id": "us_stocks_sip/quotes_v1",
        "label": "Quotes (1s NBBO)",
        "short": "quotes_v1",
        "description": (
            "Full US market 1-second sparse NBBO snapshots (cleaned, causal right-closed buckets)"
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
    {
        "id": SPLITS_DATASET,
        "label": "Stock Splits (REST)",
        "short": "splits_v1",
        "kind": "reference",
        "description": (
            "Full-market corporate stock splits from Massive /stocks/v1/splits "
            "-> bronze/reference/splits.json"
        ),
        "default": False,
    },
    {
        "id": TICKERS_DATASET,
        "label": "Tickers Reference (REST)",
        "short": "tickers_v3",
        "kind": "reference",
        "description": (
            "Active + delisted US stock tickers & FIGIs from Massive /v3/reference/tickers "
            "-> bronze/reference/tickers.json"
        ),
        "default": False,
    },
]

_CACHE_TTL_SECONDS = 30.0
_S3_MONTH_CACHE_TTL_SECONDS = 300.0
_MAX_S3_ESTIMATE_MONTHS = 4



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

    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return int(HTTPStatus.GATEWAY_TIMEOUT), {"error": "CLI command timed out"}
    except ValueError as exc:
        return int(HTTPStatus.BAD_REQUEST), {"error": str(exc)}
    except OSError as exc:
        return int(HTTPStatus.SERVICE_UNAVAILABLE), {"error": str(exc)}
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
    """Build a nested folder tree mirroring lake paths (`silver/...` and `bronze/reference/...`)."""
    has_non_silver = any(
        not str(rec["storage_path"]).startswith("silver/") for rec in files
    )
    if has_non_silver:
        root_name = "massive"
        root_path = ""
        base_acc: list[str] = []
    else:
        root_name = "silver"
        root_path = "silver/"
        base_acc = ["silver"]

    root: dict[str, Any] = {
        "name": root_name,
        "path": root_path,
        "file_count": 0,
        "total_rows": 0,
        "total_bytes": 0,
        "latest_ingested_at_utc": "",
        "children_map": {},
    }

    for rec in files:
        storage_path = str(rec["storage_path"])
        parts = storage_path.split("/")
        # Exclude filename (`data.parquet`, `splits.json`) from folder nodes.
        folder_parts = parts[:-1] if len(parts) > 1 else parts
        if not has_non_silver and folder_parts and folder_parts[0] == "silver":
            folder_parts = folder_parts[1:]

        node = root
        node["file_count"] += 1
        node["total_rows"] += int(rec["row_count"])
        node["total_bytes"] += int(rec["silver_size_bytes"])
        ing_ts = str(rec.get("ingested_at_utc") or "")
        if ing_ts > node["latest_ingested_at_utc"]:
            node["latest_ingested_at_utc"] = ing_ts

        acc = list(base_acc)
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



class _MassiveIngestAppState:
    """Shared state, caches, and read/estimate endpoints for `MassiveIngestHandler`."""

    def __init__(
        self,
        config: PipelineConfig,
        *,
        config_path: Path | None,
        backend_override: str | None,
    ) -> None:
        self.config = config
        self.config_path = config_path
        self.backend_override = backend_override
        self.static_root = STATIC_DIR.resolve()
        self.storage = create_storage_backend(config.storage.root_uri)
        self.manager = RunManager.from_config(
            config,
            backend_override=backend_override,
            config_path=config_path,
        )
        self.index_lock = threading.Lock()
        self.index_cache: dict[str, Any] = {"ts": 0.0, "data": None}
        self.s3_month_lock = threading.Lock()
        self.s3_month_cache: dict[tuple[str, int, int], tuple[float, dict[dt.date, str]]] = {}

    def _invalidate_index(self) -> None:
        with self.index_lock:
            self.index_cache["ts"] = 0.0
            self.index_cache["data"] = None

    def _load_s3_month_etags(self,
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
        with self.s3_month_lock:
            cached = self.s3_month_cache.get(key)
            if cached is not None and (now - cached[0]) < _S3_MONTH_CACHE_TTL_SECONDS:
                return cached[1]
        try:
            from massive_ingest.massive_s3 import MassiveS3Client

            client = MassiveS3Client(self.config.massive)
            m_start = dt.date(year, month, 1)
            if month == 12:
                m_end = dt.date(year, 12, 31)
            else:
                m_end = dt.date(year, month + 1, 1) - dt.timedelta(days=1)
            found = client.list_files(dataset, m_start, m_end)
            etag_map = {rf.trading_date: rf.etag for rf in found}
        except STORAGE_ERRORS as exc:
            logger.warning(
                "S3 calendar lookup failed for %s %04d-%02d: %s",
                dataset,
                year,
                month,
                exc,
            )
            return None
        with self.s3_month_lock:
            self.s3_month_cache[key] = (now, etag_map)
        return etag_map

    def _load_lake_index(self, force_refresh: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        with self.index_lock:
            if (
                not force_refresh
                and self.index_cache["data"] is not None
                and (now - float(self.index_cache["ts"])) < _CACHE_TTL_SECONDS
            ):
                return self.index_cache["data"]

        known_s3_ids = [
            item["id"] for item in DATASET_CATALOG if not is_reference_dataset(item["id"])
        ]
        for ds in self.config.sync.datasets:
            if not is_reference_dataset(ds) and ds not in known_s3_ids:
                known_s3_ids.append(ds)

        manifests: dict[str, DatasetManifest] = {}
        silver_sizes_by_ds: dict[str, dict[str, int]] = {}
        records: list[dict[str, Any]] = []
        lake_summary: list[dict[str, Any]] = []
        ref_receipts: list[dict[str, Any]] = []
        total_rows = 0
        total_silver_bytes = 0

        # Fetch all dataset receipt metadata, Silver sizes, and reference receipts concurrently.
        futures_by_ds: dict[str, tuple[Any, Any]] = {}
        max_pool = max(3, min(10, len(known_s3_ids) * 2 + 1))
        with ThreadPoolExecutor(max_workers=max_pool) as pool:
            f_ref = pool.submit(list_reference_receipts, self.storage)
            for ds_id in known_s3_ids:
                f_manifest = pool.submit(DatasetManifest.load, ds_id, self.storage)
                f_sizes = pool.submit(self.storage.list_files_with_sizes, f"silver/{ds_id}/")
                futures_by_ds[ds_id] = (f_manifest, f_sizes)

            for ds_id in known_s3_ids:
                f_manifest, f_sizes = futures_by_ds[ds_id]
                try:
                    manifest = f_manifest.result()
                    silver_sizes = f_sizes.result()
                except STORAGE_ERRORS as exc:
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

                    row_count = entry.row_count if entry is not None else fp.row_count
                    silver_bytes = actual_size if actual_size is not None else expected_size
                    ds_rows += row_count
                    ds_bytes += silver_bytes
                    full_market = entry.full_market if entry is not None else fp.full_market

                    records.append(
                        {
                            "storage_path": rel_path,
                            "silver_uri": (
                                entry.silver_uri
                                if entry is not None
                                else self.storage.uri_for(rel_path)
                            ),
                            "dataset": ds_id,
                            "trading_date": d_str,
                            "ingested_at_utc": (
                                entry.ingested_at_utc if entry is not None else fp.ingested_at_utc
                            ),
                            "full_market": full_market,
                            "row_count": row_count,
                            "distinct_tickers": (
                                entry.distinct_tickers if entry is not None else fp.distinct_tickers
                            ),
                            "silver_size_bytes": silver_bytes,
                            "source_size_bytes": (
                                entry.source_size_bytes
                                if entry is not None
                                else fp.source_size_bytes
                            ),
                            "source_etag": (
                                entry.source_etag if entry is not None else fp.source_etag
                            ),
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

            try:
                ref_receipts = f_ref.result()
            except STORAGE_ERRORS as exc:
                logger.warning("Failed loading reference receipts: %s", exc)
                ref_receipts = []

        for rec in ref_receipts:
            bronze_rel = str(rec.get("bronze_rel_path") or "")
            ing_ts = str(rec.get("ingested_at_utc") or "")
            rec_count = int(rec.get("record_count") or 0)
            b_size = int(rec.get("bronze_size_bytes") or 0)
            total_rows += rec_count
            total_silver_bytes += b_size
            records.append(
                {
                    "storage_path": bronze_rel,
                    "silver_uri": self.storage.uri_for(bronze_rel),
                    "dataset": str(rec["dataset"]),
                    "trading_date": ing_ts[:10] if ing_ts else "reference",
                    "ingested_at_utc": ing_ts,
                    "full_market": True,
                    "row_count": rec_count,
                    "distinct_tickers": None,
                    "silver_size_bytes": b_size,
                    "source_size_bytes": b_size,
                    "source_etag": str(rec.get("bronze_sha256") or ""),
                    "verified": bool(rec.get("verified", True)),
                }
            )
            lake_summary.append(
                {
                    "dataset": str(rec["dataset"]),
                    "days": 1,
                    "start_date": ing_ts[:10] if ing_ts else None,
                    "end_date": ing_ts[:10] if ing_ts else None,
                    "rows": rec_count,
                    "silver_bytes": b_size,
                    "kind": "reference",
                }
            )

        records.sort(key=lambda r: (r["trading_date"], r["dataset"]), reverse=True)
        index_data = {
            "manifests": manifests,
            "silver_sizes": silver_sizes_by_ds,
            "records": records,
            "lake_summary": lake_summary,
            "reference_snapshots": ref_receipts,
            "totals": {"rows": total_rows, "silver_bytes": total_silver_bytes},
        }
        with self.index_lock:
            self.index_cache["ts"] = now
            self.index_cache["data"] = index_data
        return index_data

    def _build_ingested_payload(self, query: dict[str, list[str]]) -> dict[str, Any]:
        force_refresh = query.get("refresh", [""])[0] == "1"
        raw_prefix = query.get("prefix", [""])[0].strip().lstrip("/")
        raw_dataset = query.get("dataset", [""])[0].strip("/")

        idx = self._load_lake_index(force_refresh=force_refresh)
        matched: list[dict[str, Any]] = []
        for rec in idx["records"]:
            if raw_dataset and rec["dataset"] != raw_dataset:
                continue
            if raw_prefix and not rec["storage_path"].startswith(raw_prefix):
                continue
            matched.append(rec)

        return {
            "storage_uri": self.storage.root_uri,
            "prefix_filter": raw_prefix,
            "dataset_filter": raw_dataset,
            "total_files": len(matched),
            "total_rows": sum(int(r["row_count"]) for r in matched),
            "total_silver_bytes": sum(int(r["silver_size_bytes"]) for r in matched),
            "reference_snapshots": idx.get("reference_snapshots", []),
            "tree": _build_storage_tree(idx["records"]),
            "files": matched,
        }

    def _build_estimate_payload(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        raw_datasets = body.get("datasets")
        if not isinstance(raw_datasets, list) or not raw_datasets:
            return int(HTTPStatus.BAD_REQUEST), {"error": "Select at least one dataset."}
        datasets = list(dict.fromkeys(str(d).strip("/") for d in raw_datasets if str(d).strip()))
        if not datasets:
            return int(HTTPStatus.BAD_REQUEST), {"error": "Select at least one dataset."}
        allowed_datasets = set(DATASET_REGISTRY) | set(REFERENCE_DATASETS)
        invalid = [d for d in datasets if d not in allowed_datasets]
        if invalid:
            return int(HTTPStatus.BAD_REQUEST), {
                "error": f"Unknown dataset(s): {', '.join(invalid)}"
            }

        raw_dates = body.get("dates")
        date_tokens: list[str] | None = None
        if isinstance(raw_dates, str) and raw_dates.strip():
            date_tokens = [raw_dates.strip()]
        elif isinstance(raw_dates, list) and raw_dates:
            date_tokens = [str(d).strip() for d in raw_dates if str(d).strip()]

        start_raw = str(body.get("start_date") or "").strip()
        end_raw = str(body.get("end_date") or "").strip()
        all_reference = all(is_reference_dataset(d) for d in datasets)
        if all_reference and not date_tokens and not start_raw and not end_raw:
            min_d = max_d = dt.datetime.now(dt.UTC).date()
            explicit = None
        else:
            try:
                start_d = dt.date.fromisoformat(start_raw) if start_raw else None
                end_d = dt.date.fromisoformat(end_raw) if end_raw else None
                min_d, max_d, explicit = parse_dates_spec(date_tokens, start=start_d, end=end_d)
            except ValueError as exc:
                return int(HTTPStatus.BAD_REQUEST), {"error": str(exc)}

        force = bool(body.get("force", False))
        force_refresh = bool(body.get("refresh", False))

        idx = self._load_lake_index(force_refresh=force_refresh)
        manifests: dict[str, DatasetManifest] = idx["manifests"]
        silver_sizes_by_ds: dict[str, dict[str, int]] = idx["silver_sizes"]

        has_s3 = any(not is_reference_dataset(d) for d in datasets)
        months: list[tuple[int, int]] = []
        use_s3_calendar = False
        calendar_source = "reference_snapshot" if all_reference else "nyse_estimate"
        fallback_dates: list[dt.date] = []
        if has_s3:
            from massive_ingest.massive_s3 import iter_year_months

            months = iter_year_months(min_d, max_d)
            use_s3_calendar = len(months) <= _MAX_S3_ESTIMATE_MONTHS
            calendar_source = "nyse_estimate"
            # Precompute fallback NYSE trading dates once for multi-year ranges.
            fallback_dates = _estimate_trading_dates(min_d, max_d, explicit)

        total_files = 0
        skipped_files = 0
        to_ingest_files = 0
        legacy_upgrade_files = 0
        by_dataset: list[dict[str, Any]] = []
        all_dates_seen: set[dt.date] = set()

        for ds_id in datasets:
            if is_reference_dataset(ds_id):
                total_files += 1
                to_ingest_files += 1
                by_dataset.append(
                    {
                        "dataset": ds_id,
                        "total": 1,
                        "skipped": 0,
                        "to_ingest": 1,
                        "legacy_upgrade": 0,
                    }
                )
                continue

            spec = get_dataset_spec(ds_id)
            manifest = manifests.get(ds_id)
            silver_sizes = silver_sizes_by_ds.get(ds_id, {})

            etag_by_date: dict[dt.date, str] = {}
            s3_ok = False
            if use_s3_calendar:
                s3_ok = True
                for y, m in months:
                    month_map = self._load_s3_month_etags(ds_id, y, m)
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
            ds_legacy = 0

            for trading_date in ds_dates:
                all_dates_seen.add(trading_date)
                ds_total += 1
                if force or manifest is None:
                    ds_ingest += 1
                    continue

                silver_rel = silver_relative_path(ds_id, trading_date)
                should_ingest, reason = manifest.check_existing(
                    trading_date=trading_date,
                    source_etag=etag_by_date.get(trading_date, ""),
                    schema_version=spec.schema_version,
                    silver_rel_path=silver_rel,
                    silver_sizes=silver_sizes,
                    force=False,
                )
                if not should_ingest:
                    ds_skipped += 1
                else:
                    ds_ingest += 1
                    if reason == "legacy_filtered":
                        ds_legacy += 1

            total_files += ds_total
            skipped_files += ds_skipped
            to_ingest_files += ds_ingest
            legacy_upgrade_files += ds_legacy
            by_dataset.append(
                {
                    "dataset": ds_id,
                    "total": ds_total,
                    "skipped": ds_skipped,
                    "to_ingest": ds_ingest,
                    "legacy_upgrade": ds_legacy,
                }
            )

        skip_fraction = (skipped_files / total_files) if total_files > 0 else 0.0
        return int(HTTPStatus.OK), {
            "total_files": total_files,
            "skipped_files": skipped_files,
            "to_ingest_files": to_ingest_files,
            "legacy_upgrade_files": legacy_upgrade_files,
            "skip_fraction": round(skip_fraction, 4),
            "skip_percent": round(skip_fraction * 100.0, 1),
            "calendar_source": calendar_source,
            "date_count": len(all_dates_seen),
            "force": force,
            "by_dataset": by_dataset,
        }



class MassiveIngestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "forup-massive-ingest/0.3"
    app: _MassiveIngestAppState

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        send_json(self, status, payload)

    def _send_error_json(self, status: int, message: str) -> None:
        send_error_json(self, status, message)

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
        if filename == "favicon.svg":
            send_bytes(
                self,
                HTTPStatus.OK,
                favicon_svg_bytes(),
                "image/svg+xml",
                cache_control="public, max-age=86400",
            )
            return
        transform = None
        if filename == "app.css":
            transform = compose_app_css
        elif filename == "app.js":
            transform = compose_app_js
        cache = (
            "no-store"
            if filename.endswith((".html", ".js", ".css"))
            else "public, max-age=300"
        )
        if not serve_static_file(
            self, self.app.static_root, filename, cache_control=cache, transform=transform
        ):
            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

    def _handle_start_run(self) -> None:
        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        cli_args: list[str] = ["start"]
        iso_date_re = re.compile(r"^\d{4}-\d{2}-\d{2}$")
        date_token_re = re.compile(r"^\d{4}-\d{2}-\d{2}(?:\.\.\d{4}-\d{2}-\d{2})?$")
        allowed_datasets = set(DATASET_REGISTRY) | set(REFERENCE_DATASETS)

        name = str(body.get("name") or "").strip()
        if any(ord(ch) < 32 for ch in name):
            self._send_error_json(
                HTTPStatus.BAD_REQUEST, "Run name contains invalid control characters"
            )
            return
        if name:
            cli_args.append(f"--name={name}")

        dates = body.get("dates")
        start_date = str(body.get("start_date") or "").strip()
        end_date = str(body.get("end_date") or "").strip()
        if isinstance(dates, str) and dates.strip():
            tokens = [part.strip() for part in re.split(r"[\s,;]+", dates) if part.strip()]
            for tok in tokens:
                if tok.startswith("-") or not date_token_re.match(tok):
                    self._send_error_json(HTTPStatus.BAD_REQUEST, f"Invalid date token: {tok}")
                    return
            if tokens:
                cli_args.extend(["--dates", *tokens])
        elif isinstance(dates, list) and dates:
            tokens: list[str] = []
            for raw_item in dates:
                parts = [p.strip() for p in re.split(r"[\s,;]+", str(raw_item)) if p.strip()]
                if not parts or any(p.startswith("-") or not date_token_re.match(p) for p in parts):
                    self._send_error_json(HTTPStatus.BAD_REQUEST, f"Invalid date token: {raw_item}")
                    return
                tokens.extend(parts)
            if tokens:
                cli_args.extend(["--dates", *tokens])
        elif start_date or end_date:
            if start_date:
                if not iso_date_re.match(start_date):
                    self._send_error_json(
                        HTTPStatus.BAD_REQUEST, f"Invalid start_date: {start_date}"
                    )
                    return
                cli_args.append(f"--start={start_date}")
            if end_date:
                if not iso_date_re.match(end_date):
                    self._send_error_json(HTTPStatus.BAD_REQUEST, f"Invalid end_date: {end_date}")
                    return
                cli_args.append(f"--end={end_date}")

        datasets = body.get("datasets")
        if isinstance(datasets, list) and datasets:
            cleaned_ds = [str(d).strip() for d in datasets if str(d).strip()]
            for ds in cleaned_ds:
                if ds.startswith("-") or ds not in allowed_datasets:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, f"Invalid dataset: {ds}")
                    return
            if cleaned_ds:
                cli_args.extend(["--datasets", *cleaned_ds])

        tasks = body.get("tasks")
        if tasks is not None:
            try:
                cli_args.append(f"--tasks={max(1, int(tasks))}")
            except (TypeError, ValueError):
                self._send_error_json(HTTPStatus.BAD_REQUEST, "Invalid tasks value")
                return

        workers = body.get("workers")
        if workers is not None:
            try:
                cli_args.append(f"--workers={max(1, int(workers))}")
            except (TypeError, ValueError):
                self._send_error_json(HTTPStatus.BAD_REQUEST, "Invalid workers value")
                return

        if body.get("force"):
            cli_args.append("--force")
        if body.get("keep_bronze"):
            cli_args.append("--keep-bronze")
        if body.get("dry_run"):
            cli_args.append("--dry-run")

        status, payload = _invoke_cli_runs(
            cli_args,
            config_path=self.app.config_path,
            backend_override=self.app.backend_override,
        )
        if status == HTTPStatus.OK:
            status = HTTPStatus.CREATED
            self.app._invalidate_index()
        self._send_json(status, payload)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_query_params(parsed.query)

        if path == "/":
            self._serve_static("index.html")
            return

        if path == "/favicon.svg":
            self._serve_static("favicon.svg")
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
                    "status": "ok",
                    "service": "massive-ingest",
                    "backend": self.app.manager.backend_name,
                    "storage_uri": self.app.storage.root_uri,
                },
            )
            return

        try:
            if path == "/api/meta":
                payload: dict[str, Any] = {
                    "storage_uri": self.app.storage.root_uri,
                    "backend": self.app.manager.backend_name,
                    "default_datasets": list(DEFAULT_DATASETS),
                    "datasets": DATASET_CATALOG,
                    "keep_bronze_default": self.app.config.storage.keep_bronze,
                }
                if query.get("include_summary", [""])[0] == "1":
                    force_refresh = query.get("refresh", [""])[0] == "1"
                    idx = self.app._load_lake_index(force_refresh=force_refresh)
                    payload["lake_summary"] = idx["lake_summary"]
                    payload["totals"] = idx["totals"]
                self._send_json(HTTPStatus.OK, payload)
                return

            if path == "/api/ingested":
                self._send_json(HTTPStatus.OK, self.app._build_ingested_payload(query))
                return

            if path == "/api/runs":
                runs = self.app.manager.list_runs(reconcile=True, include_details=False)
                self._send_json(
                    HTTPStatus.OK,
                    {"backend": self.app.manager.backend_name, "runs": runs},
                )
                return

            if path.startswith("/api/runs/"):
                rest = path[len("/api/runs/") :].strip("/")
                if rest and "/" not in rest:
                    try:
                        rid = validate_run_id(unquote(rest))
                        data = self.app.manager.get_run(rid, reconcile=True)
                        self._send_json(HTTPStatus.OK, data)
                    except FileNotFoundError as exc:
                        self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                    except ValueError as exc:
                        self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                    return
        except Exception as exc:
            logger.warning("GET %s failed: %s", path, exc)
            self._send_error_json(
                HTTPStatus.SERVICE_UNAVAILABLE,
                "Storage or control plane unavailable",
            )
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
            try:
                status, payload = self.app._build_estimate_payload(body)
            except STORAGE_ERRORS as exc:
                logger.warning("POST %s storage error: %s", path, exc)
                self._send_error_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    "Storage temporarily unavailable.",
                )
                return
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
                    config_path=self.app.config_path,
                    backend_override=self.app.backend_override,
                )
                if status == HTTPStatus.OK:
                    self.app._invalidate_index()
                self._send_json(status, payload)
                return

        if path in {
            "/",
            "/favicon.svg",
            "/api/health",
            "/api/meta",
            "/api/ingested",
        } or path.startswith("/assets/"):
            method_not_allowed(self, "GET, HEAD")
            return
        self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

    def do_DELETE(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_query_params(parsed.query)

        if path == "/api/runs":
            cli_args = ["clear"]
            if query.get("include_active", [""])[0] == "1":
                cli_args.append("--all")
            status, payload = _invoke_cli_runs(
                cli_args,
                config_path=self.app.config_path,
                backend_override=self.app.backend_override,
            )
            if status == HTTPStatus.OK:
                self.app._invalidate_index()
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
                    config_path=self.app.config_path,
                    backend_override=self.app.backend_override,
                )
                if status == HTTPStatus.OK:
                    self.app._invalidate_index()
                self._send_json(status, payload)
                return

        if path in {
            "/",
            "/favicon.svg",
            "/api/health",
            "/api/meta",
            "/api/ingested",
        } or path.startswith("/assets/"):
            method_not_allowed(self, "GET, HEAD")
            return
        self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

    def do_PUT(self) -> None:  # noqa: N802
        method_not_allowed(self, "GET, HEAD, POST, DELETE")

    def do_PATCH(self) -> None:  # noqa: N802
        method_not_allowed(self, "GET, HEAD, POST, DELETE")


def _make_handler(
    config: PipelineConfig,
    *,
    config_path: Path | None,
    backend_override: str | None,
) -> type[BaseHTTPRequestHandler]:
    """Bind `_MassiveIngestAppState` onto `MassiveIngestHandler` for `ThreadingHTTPServer`."""
    state = _MassiveIngestAppState(
        config,
        config_path=config_path,
        backend_override=backend_override,
    )
    return type("BoundMassiveIngestHandler", (MassiveIngestHandler,), {"app": state})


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
    serve_http_with_graceful_shutdown(server, label="Massive Ingest Monitor")
