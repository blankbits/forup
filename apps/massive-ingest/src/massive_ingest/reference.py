"""Massive REST reference data ingestion (splits & full active+delisted tickers).

Pure stdlib HTTP client so `massive_ingest.web` can inspect reference receipts and
specs without eagerly importing `duckdb` or `boto3`.

Persists untouched Bronze JSON envelopes + lightweight receipts under `<root_uri>`:
- Bronze JSON:  bronze/reference/{splits,tickers}.json
- Receipt JSON: _meta/reference/{splits_v1,tickers_v3}/latest.json
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

from forup_lake.paths import (
    massive_reference_splits_rel_path,
    massive_reference_tickers_rel_path,
)
from forup_lake.storage import StorageBackend

logger = logging.getLogger(__name__)

DEFAULT_MASSIVE_API_BASE_URL = "https://api.massive.com"
SPLITS_DATASET = "reference/splits_v1"
TICKERS_DATASET = "reference/tickers_v3"
REFERENCE_DATASETS: tuple[str, ...] = (SPLITS_DATASET, TICKERS_DATASET)

SPLITS_BRONZE_REL_PATH = massive_reference_splits_rel_path()
TICKERS_BRONZE_REL_PATH = massive_reference_tickers_rel_path()
REFERENCE_BRONZE_PREFIX = "bronze/reference/"
REFERENCE_META_PREFIX = "_meta/reference"
REFERENCE_SCHEMA_VERSION = "1"


@dataclass(frozen=True)
class ReferenceSpec:
    dataset: str
    endpoint_path: str
    bronze_rel_path: str
    receipt_rel_path: str
    description: str


REFERENCE_SPECS: dict[str, ReferenceSpec] = {
    SPLITS_DATASET: ReferenceSpec(
        dataset=SPLITS_DATASET,
        endpoint_path="/stocks/v1/splits",
        bronze_rel_path=SPLITS_BRONZE_REL_PATH,
        receipt_rel_path=f"{REFERENCE_META_PREFIX}/splits_v1/latest.json",
        description="Full-market corporate stock splits from Massive /stocks/v1/splits.",
    ),
    TICKERS_DATASET: ReferenceSpec(
        dataset=TICKERS_DATASET,
        endpoint_path="/v3/reference/tickers",
        bronze_rel_path=TICKERS_BRONZE_REL_PATH,
        receipt_rel_path=f"{REFERENCE_META_PREFIX}/tickers_v3/latest.json",
        description=(
            "Full active + delisted US stock tickers & FIGIs from Massive /v3/reference/tickers."
        ),
    ),
}


def is_reference_dataset(dataset: str) -> bool:
    return dataset.strip("/") in REFERENCE_SPECS


def get_reference_spec(dataset: str) -> ReferenceSpec:
    clean = dataset.strip("/")
    if clean not in REFERENCE_SPECS:
        known = ", ".join(sorted(REFERENCE_SPECS))
        raise KeyError(f"Unknown reference dataset {dataset!r}. Known: {known}")
    return REFERENCE_SPECS[clean]


@dataclass(frozen=True)
class ReferenceSyncResult:
    dataset: str
    bronze_rel_path: str
    bronze_uri: str
    receipt_uri: str
    bronze_sha256: str
    bronze_size_bytes: int
    record_count: int
    page_count: int
    ingested_at_utc: str
    endpoint: str
    dry_run: bool = False


def _sanitize_url_for_log(url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    redacted = [
        (k, "***" if k.lower() in {"apikey", "api_key", "token"} else v)
        for k, v in query_pairs
    ]
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, urllib.parse.urlencode(redacted), "")
    )


def _sleep_with_cancel(seconds: float, cancel_event: threading.Event | None) -> None:
    if seconds <= 0:
        return
    if cancel_event is not None:
        if cancel_event.wait(seconds):
            raise RuntimeError("Reference sync cancelled")
    else:
        time.sleep(seconds)


def _http_get_json(
    url: str,
    api_key: str,
    *,
    timeout: float = 30.0,
    max_retries: int = 5,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Accept": "application/json",
    }
    safe_url = _sanitize_url_for_log(url)

    for attempt in range(max_retries + 1):
        if cancel_event is not None and cancel_event.is_set():
            raise RuntimeError("Reference sync cancelled")
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                raise RuntimeError(f"Expected JSON object from {safe_url}")
            return payload
        except urllib.error.HTTPError as exc:
            if exc.code == 429 and attempt < max_retries:
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                sleep_s = min(60.0, 2.0 * (attempt + 1))
                if retry_after:
                    try:
                        sleep_s = min(120.0, max(1.0, float(retry_after)))
                    except ValueError:
                        pass
                logger.warning(
                    "Massive REST 429 on %s (attempt %d/%d); sleeping %.1fs",
                    safe_url,
                    attempt + 1,
                    max_retries + 1,
                    sleep_s,
                )
                _sleep_with_cancel(sleep_s, cancel_event)
                continue
            if 500 <= exc.code < 600 and attempt < max_retries:
                sleep_s = min(60.0, 2.0 ** (attempt + 1))
                logger.warning(
                    "Massive REST %d on %s (attempt %d/%d); retrying in %.1fs",
                    exc.code,
                    safe_url,
                    attempt + 1,
                    max_retries + 1,
                    sleep_s,
                )
                _sleep_with_cancel(sleep_s, cancel_event)
                continue
            raise RuntimeError(f"Massive REST HTTP {exc.code} for {safe_url}") from exc
        except urllib.error.URLError as exc:
            if attempt < max_retries:
                sleep_s = min(30.0, 1.5 * (attempt + 1))
                logger.warning(
                    "Massive REST network error on %s (%s); retrying in %.1fs",
                    safe_url,
                    exc.reason,
                    sleep_s,
                )
                _sleep_with_cancel(sleep_s, cancel_event)
                continue
            raise RuntimeError(f"Massive REST network error for {safe_url}: {exc}") from exc
    raise RuntimeError(f"Massive REST exhausted retries for {safe_url}")


def _resolve_next_url(base_url: str, next_url: str) -> str:
    base_parts = urllib.parse.urlsplit(base_url)
    if next_url.startswith(("http://", "https://")):
        resolved = next_url
    else:
        resolved = urllib.parse.urljoin(base_url.rstrip("/") + "/", next_url.lstrip("/"))
    next_parts = urllib.parse.urlsplit(resolved)
    if (
        next_parts.scheme.lower() != base_parts.scheme.lower()
        or next_parts.netloc.lower() != base_parts.netloc.lower()
    ):
        raise RuntimeError(
            f"Refusing cross-origin Massive REST pagination URL: {_sanitize_url_for_log(resolved)}"
        )
    return resolved


def _paginate_massive(
    endpoint: str,
    params: dict[str, str],
    api_key: str,
    *,
    base_url: str,
    timeout: float = 30.0,
    max_retries: int = 5,
    max_pages: int = 1000,
    cancel_event: threading.Event | None = None,
) -> tuple[list[dict[str, Any]], int]:
    url = f"{endpoint}?{urllib.parse.urlencode(params)}"
    results: list[dict[str, Any]] = []
    seen_urls: set[str] = {url}
    page_count = 0

    while url:
        if page_count >= max_pages:
            safe_ep = _sanitize_url_for_log(endpoint)
            raise RuntimeError(
                f"Massive REST pagination exceeded max_pages={max_pages} for {safe_ep}"
            )
        payload = _http_get_json(
            url,
            api_key,
            timeout=timeout,
            max_retries=max_retries,
            cancel_event=cancel_event,
        )
        page_results = payload.get("results") or []
        if isinstance(page_results, list):
            for item in page_results:
                if isinstance(item, dict):
                    results.append(item)
        page_count += 1
        raw_next = payload.get("next_url")
        if raw_next:
            next_url = _resolve_next_url(base_url, str(raw_next))
            if next_url in seen_urls:
                safe_ep = _sanitize_url_for_log(endpoint)
                raise RuntimeError(
                    f"Massive REST pagination returned repeated next_url for {safe_ep}"
                )
            seen_urls.add(next_url)
            url = next_url
        else:
            url = ""
        if page_count % 25 == 0:
            logger.info(
                "Paginating Massive REST | endpoint=%s pages=%d records=%d",
                _sanitize_url_for_log(endpoint),
                page_count,
                len(results),
            )
    return results, page_count


def fetch_massive_splits(
    api_key: str,
    *,
    base_url: str = DEFAULT_MASSIVE_API_BASE_URL,
    limit: int = 5000,
    sort: str = "execution_date.asc",
    execution_date_gte: str | None = None,
    execution_date_lte: str | None = None,
    timeout: float = 30.0,
    max_retries: int = 5,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    """Fetch full-market stock splits from Massive `/stocks/v1/splits`."""
    endpoint = f"{base_url.rstrip('/')}/stocks/v1/splits"
    params: dict[str, str] = {"limit": str(limit), "sort": sort}
    if execution_date_gte:
        params["execution_date.gte"] = execution_date_gte
    if execution_date_lte:
        params["execution_date.lte"] = execution_date_lte

    results, page_count = _paginate_massive(
        endpoint,
        params,
        api_key,
        base_url=base_url,
        timeout=timeout,
        max_retries=max_retries,
        cancel_event=cancel_event,
    )
    return {
        "fetched_at_utc": dt.datetime.now(dt.UTC).isoformat(),
        "endpoint": endpoint,
        "params": params,
        "page_count": page_count,
        "record_count": len(results),
        "results": results,
    }


def _ticker_dedupe_key(rec: dict[str, Any]) -> tuple[str, str, str, str, bool, str]:
    # Never collapse by ticker alone: reused symbols (e.g. UA, FB, DOW, FISV)
    # correspond to distinct historical entities with different FIGIs/CIKs.
    return (
        str(rec.get("ticker") or ""),
        str(rec.get("composite_figi") or ""),
        str(rec.get("share_class_figi") or ""),
        str(rec.get("cik") or ""),
        bool(rec.get("active", False)),
        str(rec.get("delisted_utc") or ""),
    )


def fetch_massive_tickers(
    api_key: str,
    *,
    base_url: str = DEFAULT_MASSIVE_API_BASE_URL,
    limit: int = 1000,
    market: str = "stocks",
    timeout: float = 30.0,
    max_retries: int = 5,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    """Fetch both active and delisted stock tickers from Massive `/v3/reference/tickers`."""
    endpoint = f"{base_url.rstrip('/')}/v3/reference/tickers"
    deduped: dict[tuple[str, str, str, str, bool, str], dict[str, Any]] = {}
    total_pages = 0

    for active_flag in ("true", "false"):
        params = {
            "market": market,
            "limit": str(limit),
            "active": active_flag,
        }
        logger.info(
            "Fetching Massive tickers | market=%s active=%s limit=%d",
            market,
            active_flag,
            limit,
        )
        batch, pages = _paginate_massive(
            endpoint,
            params,
            api_key,
            base_url=base_url,
            timeout=timeout,
            max_retries=max_retries,
            cancel_event=cancel_event,
        )
        total_pages += pages
        for item in batch:
            key = _ticker_dedupe_key(item)
            if key not in deduped:
                deduped[key] = item

    results = sorted(
        deduped.values(),
        key=lambda r: (
            str(r.get("ticker") or ""),
            str(r.get("delisted_utc") or ""),
            str(r.get("composite_figi") or ""),
            str(r.get("cik") or ""),
        ),
    )
    return {
        "fetched_at_utc": dt.datetime.now(dt.UTC).isoformat(),
        "endpoint": endpoint,
        "params": {"market": market, "limit": str(limit), "active": "true,false"},
        "page_count": total_pages,
        "record_count": len(results),
        "results": results,
    }


def sync_reference_dataset(
    dataset: str,
    storage: StorageBackend,
    *,
    api_key: str | None = None,
    base_url: str | None = None,
    dry_run: bool = False,
    cancel_event: threading.Event | None = None,
) -> ReferenceSyncResult:
    """Fetch a Massive REST reference dataset and write its Bronze JSON + receipt."""
    spec = get_reference_spec(dataset)
    resolved_base_url = (
        base_url or os.getenv("MASSIVE_API_BASE_URL", DEFAULT_MASSIVE_API_BASE_URL)
    ).rstrip("/")
    endpoint = f"{resolved_base_url}{spec.endpoint_path}"
    now_iso = dt.datetime.now(dt.UTC).isoformat()

    if dry_run:
        return ReferenceSyncResult(
            dataset=spec.dataset,
            bronze_rel_path=spec.bronze_rel_path,
            bronze_uri=storage.uri_for(spec.bronze_rel_path),
            receipt_uri=storage.uri_for(spec.receipt_rel_path),
            bronze_sha256="",
            bronze_size_bytes=0,
            record_count=0,
            page_count=0,
            ingested_at_utc=now_iso,
            endpoint=endpoint,
            dry_run=True,
        )

    resolved_key = (api_key if api_key is not None else os.getenv("MASSIVE_API_KEY", "")).strip()
    if not resolved_key:
        raise RuntimeError(
            "MASSIVE_API_KEY must be set to sync Massive reference datasets."
        )

    if spec.dataset == SPLITS_DATASET:
        payload = fetch_massive_splits(
            resolved_key,
            base_url=resolved_base_url,
            cancel_event=cancel_event,
        )
    elif spec.dataset == TICKERS_DATASET:
        payload = fetch_massive_tickers(
            resolved_key,
            base_url=resolved_base_url,
            cancel_event=cancel_event,
        )
    else:
        raise KeyError(f"Unsupported reference dataset: {spec.dataset}")

    content = json.dumps(payload, indent=2, sort_keys=False) + "\n"
    raw_bytes = content.encode("utf-8")
    bronze_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    bronze_size_bytes = len(raw_bytes)
    record_count = int(payload.get("record_count") or len(payload.get("results") or []))
    page_count = int(payload.get("page_count") or 0)
    ingested_at_utc = str(payload.get("fetched_at_utc") or now_iso)

    bronze_meta = {
        "dataset": spec.dataset,
        "bronze_sha256": bronze_sha256,
        "record_count": str(record_count),
        "page_count": str(page_count),
        "ingested_at_utc": ingested_at_utc,
        "schema_version": REFERENCE_SCHEMA_VERSION,
    }
    bronze_uri = storage.write_text(spec.bronze_rel_path, content, metadata=bronze_meta)

    receipt_payload: dict[str, Any] = {
        "dataset": spec.dataset,
        "bronze_rel_path": spec.bronze_rel_path,
        "bronze_uri": bronze_uri,
        "bronze_sha256": bronze_sha256,
        "bronze_size_bytes": bronze_size_bytes,
        "record_count": record_count,
        "page_count": page_count,
        "ingested_at_utc": ingested_at_utc,
        "endpoint": endpoint,
        "schema_version": REFERENCE_SCHEMA_VERSION,
    }
    receipt_meta = {k: str(v) for k, v in receipt_payload.items() if k != "bronze_uri"}
    receipt_uri = storage.write_text(
        spec.receipt_rel_path,
        json.dumps(receipt_payload, indent=2, sort_keys=False) + "\n",
        metadata=receipt_meta,
    )

    logger.info(
        "Synced Massive reference dataset | dataset=%s records=%d pages=%d bytes=%d uri=%s",
        spec.dataset,
        record_count,
        page_count,
        bronze_size_bytes,
        bronze_uri,
    )
    return ReferenceSyncResult(
        dataset=spec.dataset,
        bronze_rel_path=spec.bronze_rel_path,
        bronze_uri=bronze_uri,
        receipt_uri=receipt_uri,
        bronze_sha256=bronze_sha256,
        bronze_size_bytes=bronze_size_bytes,
        record_count=record_count,
        page_count=page_count,
        ingested_at_utc=ingested_at_utc,
        endpoint=endpoint,
        dry_run=False,
    )


def list_reference_receipts(storage: StorageBackend) -> list[dict[str, Any]]:
    """List latest reference dataset receipts with Bronze file size verification."""
    meta_map = storage.list_metadata(f"{REFERENCE_META_PREFIX}/")
    if not meta_map:
        return []
    bronze_sizes = storage.list_files_with_sizes(REFERENCE_BRONZE_PREFIX)
    receipts: list[dict[str, Any]] = []

    for rel_path, blob_meta in sorted(meta_map.items()):
        if not rel_path.endswith("/latest.json"):
            continue
        parsed: dict[str, Any]
        if blob_meta.get("dataset") and blob_meta.get("ingested_at_utc"):
            parsed = {
                "dataset": blob_meta["dataset"],
                "bronze_rel_path": blob_meta.get("bronze_rel_path", ""),
                "bronze_sha256": blob_meta.get("bronze_sha256", ""),
                "bronze_size_bytes": int(blob_meta.get("bronze_size_bytes") or 0),
                "record_count": int(blob_meta.get("record_count") or 0),
                "page_count": int(blob_meta.get("page_count") or 0),
                "ingested_at_utc": blob_meta["ingested_at_utc"],
                "endpoint": blob_meta.get("endpoint", ""),
                "schema_version": blob_meta.get("schema_version", REFERENCE_SCHEMA_VERSION),
            }
        else:
            raw = storage.read_text(rel_path)
            if not raw:
                continue
            try:
                loaded = json.loads(raw)
            except json.JSONDecodeError:
                logger.warning("Skipping invalid reference receipt JSON at %s", rel_path)
                continue
            if not isinstance(loaded, dict) or not loaded.get("dataset"):
                continue
            parsed = {
                "dataset": str(loaded["dataset"]),
                "bronze_rel_path": str(loaded.get("bronze_rel_path") or ""),
                "bronze_sha256": str(loaded.get("bronze_sha256") or ""),
                "bronze_size_bytes": int(loaded.get("bronze_size_bytes") or 0),
                "record_count": int(loaded.get("record_count") or 0),
                "page_count": int(loaded.get("page_count") or 0),
                "ingested_at_utc": str(loaded.get("ingested_at_utc") or ""),
                "endpoint": str(loaded.get("endpoint") or ""),
                "schema_version": str(loaded.get("schema_version") or REFERENCE_SCHEMA_VERSION),
            }

        bronze_rel = parsed["bronze_rel_path"]
        actual_size = bronze_sizes.get(bronze_rel)
        expected_size = parsed["bronze_size_bytes"]
        verified = bool(
            actual_size is not None
            and actual_size > 0
            and (expected_size <= 0 or actual_size == expected_size)
        )
        parsed["bronze_size_bytes"] = actual_size if actual_size is not None else expected_size
        parsed["bronze_uri"] = storage.uri_for(bronze_rel) if bronze_rel else ""
        parsed["receipt_rel_path"] = rel_path
        parsed["verified"] = verified
        receipts.append(parsed)

    receipts.sort(key=lambda r: r["dataset"])
    return receipts
