"""Stdlib HTTP server and JSON/TSV API for browsing `forup` refdata."""

from __future__ import annotations

import atexit
import datetime as dt
import logging
import math
import shutil
import tempfile
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlparse

from forup_web import (
    compose_app_css,
    compose_app_js,
    favicon_svg_bytes,
    first_query_param,
    method_not_allowed,
    parse_query_params,
    send_bytes,
    send_error_json,
    send_json,
    serve_http_with_graceful_shutdown,
    serve_static_file,
)

from refdata._common import to_float as _to_float
from refdata.build import MANIFEST_REL_PATH, build_refdata
from refdata.client import (
    DEFAULT_CHANGES_EXPORT_COLUMNS,
    DEFAULT_EXPORT_COLUMNS,
    DEFAULT_SPLITS_EXPORT_COLUMNS,
    CoverageError,
    RefdataClient,
)

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).resolve().parent / "static"
MAX_SPLITS_LIMIT = 2000
DEFAULT_SPLITS_LIMIT = 500


def _resolve_metadata(
    storage_uri: str | Path | None,
    *,
    auto_build: bool,
) -> RefdataClient:
    meta = RefdataClient(storage_uri)
    try:
        meta.manifest()
        return meta
    except FileNotFoundError:
        if not auto_build or meta.storage_uri.startswith("gs://"):
            raise

    try:
        build_refdata(storage_uri=meta.storage_uri)
        return RefdataClient(meta.storage_uri)
    except OSError:
        fallback_dir = Path(tempfile.mkdtemp(prefix="refdata_fallback_"))
        atexit.register(shutil.rmtree, fallback_dir, ignore_errors=True)
        build_refdata(storage_uri=fallback_dir)
        return RefdataClient(fallback_dir)


def _parse_as_of_param(raw_date: str | None, default_date: dt.date) -> dt.date:
    if raw_date is None or not raw_date.strip():
        return default_date
    try:
        return dt.date.fromisoformat(raw_date.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid date {raw_date!r}; expected YYYY-MM-DD") from exc


def _parse_optional_date(raw_date: str | None, *, name: str) -> dt.date | None:
    if raw_date is None or not raw_date.strip():
        return None
    try:
        return dt.date.fromisoformat(raw_date.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid {name} date {raw_date!r}; expected YYYY-MM-DD") from exc


def _parse_columns_param(raw_columns: str | None) -> list[str] | None:
    if raw_columns is None or not raw_columns.strip():
        return None
    cols = [part.strip() for part in raw_columns.split(",") if part.strip()]
    if not cols:
        raise ValueError("columns query parameter must list at least one column")
    return cols


def _parse_int_param(raw_value: str | None, *, default: int, minimum: int, maximum: int) -> int:
    if raw_value is None or not raw_value.strip():
        return default
    try:
        value = int(raw_value.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid integer parameter: {raw_value!r}") from exc
    return max(minimum, min(maximum, value))


def _canonical_keys_from_intervals(intervals: list[dict[str, str | None]]) -> list[str]:
    keys: set[str] = set()
    for iv in intervals:
        iid = iv.get("composite_figi")
        cik = iv.get("cik")
        sym = (iv.get("symbol") or iv.get("ticker") or "").strip().upper()
        if iid:
            keys.add(iid)
        if cik:
            keys.add(f"CIK:{cik}:{sym}" if sym else f"CIK:{cik}")
    return sorted(keys)


def _compute_pit_summary(
    splits: list[dict[str, object]],
    as_of_date: dt.date | None,
) -> dict[str, object] | None:
    if as_of_date is None or not splits:
        return None
    as_of_iso = as_of_date.isoformat()
    valid_splits = [s for s in splits if str(s.get("validation_status") or "") != "mismatch"]
    applied = [s for s in valid_splits if str(s["execution_date"]) <= as_of_iso]
    price_factors = [_to_float(s["price_factor"]) for s in applied]
    volume_factors = [_to_float(s["volume_factor"]) for s in applied]
    return {
        "as_of_date": as_of_iso,
        "applied_count": len(applied),
        "future_count": len(valid_splits) - len(applied),
        "excluded_mismatch_count": len(splits) - len(valid_splits),
        "cumulative_price_factor": math.prod(price_factors) if price_factors else 1.0,
        "cumulative_volume_factor": math.prod(volume_factors) if volume_factors else 1.0,
    }




class RefdataHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "forup-refdata/0.1"
    meta: RefdataClient
    static_root: Path = STATIC_DIR.resolve()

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
        cache_control = "no-store"
        if extra_headers and "Cache-Control" in extra_headers:
            cache_control = extra_headers["Cache-Control"]
        if not extra_headers or (set(extra_headers) <= {"Cache-Control"}):
            send_bytes(self, status, body, content_type, cache_control=cache_control)
            return
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        for key, value in extra_headers.items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, status: int, payload: dict[str, object]) -> None:
        send_json(self, status, payload)

    def _send_error_json(
        self,
        status: int,
        message: str,
        *,
        extra: dict[str, object] | None = None,
    ) -> None:
        send_error_json(self, status, message, **(extra or {}))

    def _serve_static(self, filename: str) -> None:
        if filename == "favicon.svg":
            self._send_bytes(
                HTTPStatus.OK,
                favicon_svg_bytes(),
                "image/svg+xml",
                extra_headers={"Cache-Control": "public, max-age=86400"},
            )
            return
        transform = None
        if filename == "app.css":
            transform = compose_app_css
        elif filename == "app.js":
            transform = compose_app_js
        cache = "no-store" if filename.endswith(".html") else "public, max-age=300"
        if not serve_static_file(
            self, self.static_root, filename, cache_control=cache, transform=transform
        ):
            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

    def _parse_splits_filters(
        self,
        query: dict[str, list[str]],
    ) -> tuple[str, str | None, dt.date | None, dt.date | None, str | None, str | None] | None:
        raw_scope = (first_query_param(query, "scope", "ALL") or "ALL").strip().upper()
        universe_id: str | None = None
        if raw_scope != "ALL":
            try:
                self.meta.universe_coverage(raw_scope)
            except KeyError as exc:
                self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                return None
            universe_id = raw_scope

        try:
            start_date = _parse_optional_date(first_query_param(query, "start"), name="start")
            end_date = _parse_optional_date(first_query_param(query, "end"), name="end")
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return None

        raw_status = (first_query_param(query, "status", "") or "").strip() or None
        raw_q = (first_query_param(query, "q", "") or "").strip() or None
        return raw_scope, universe_id, start_date, end_date, raw_status, raw_q

    def _handle_health(self) -> None:
        try:
            manifest = self.meta.manifest()
            universes = manifest.get("universes", {})
            has_splits = self.meta.has_splits()
        except Exception:
            logger.exception("Health check failed: manifest unavailable")
            self._send_error_json(
                HTTPStatus.SERVICE_UNAVAILABLE,
                "Manifest unavailable",
                extra={"ok": False, "status": "error", "service": "refdata"},
            )
            return
        self._send_json(
            HTTPStatus.OK,
            {
                "ok": True,
                "status": "ok",
                "service": "refdata",
                "built_at_utc": manifest.get("built_at_utc"),
                "universe_count": len(universes),
                "has_splits": has_splits,
                "storage_backend": "gcs" if self.meta.storage_uri.startswith("gs://") else "local",
                "manifest_path": MANIFEST_REL_PATH,
            },
        )

    def _handle_list_universes(self) -> None:
        manifest = self.meta.manifest()
        self._send_json(
            HTTPStatus.OK,
            {
                "built_at_utc": manifest.get("built_at_utc"),
                "default_export_columns": list(DEFAULT_EXPORT_COLUMNS),
                "universes": self.meta.list_universes(),
                "splits": self.meta.splits_summary(),
            },
        )

    def _handle_members(self, raw_uid: str, query: dict[str, list[str]]) -> None:
        uid = unquote(raw_uid).strip().upper()
        try:
            cov_start, cov_end = self.meta.universe_coverage(uid)
        except KeyError as exc:
            self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
            return

        raw_date = first_query_param(query, "date")
        try:
            as_of_date = _parse_as_of_param(raw_date, cov_end)
        except ValueError as exc:
            self._send_error_json(
                HTTPStatus.BAD_REQUEST,
                str(exc),
                extra={
                    "coverage_start": cov_start.isoformat(),
                    "coverage_end": cov_end.isoformat(),
                },
            )
            return

        t0 = time.perf_counter()
        try:
            rows = self.meta.universe_members_rows(uid, as_of_date)
        except CoverageError as exc:
            self._send_error_json(
                HTTPStatus.BAD_REQUEST,
                str(exc),
                extra={
                    "coverage_start": cov_start.isoformat(),
                    "coverage_end": cov_end.isoformat(),
                },
            )
            return
        query_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        figi_count = sum(1 for row in rows if row["composite_figi"])
        cik_count = sum(1 for row in rows if row["cik"])
        self._send_json(
            HTTPStatus.OK,
            {
                "universe_id": uid,
                "as_of_date": as_of_date.isoformat(),
                "coverage_start": cov_start.isoformat(),
                "coverage_end": cov_end.isoformat(),
                "count": len(rows),
                "figi_count": figi_count,
                "cik_count": cik_count,
                "query_ms": query_ms,
                "columns": list(DEFAULT_EXPORT_COLUMNS),
                "rows": rows,
            },
        )

    def _handle_export_tsv(self, raw_uid: str, query: dict[str, list[str]]) -> None:
        uid = unquote(raw_uid).strip().upper()
        try:
            cov_start, cov_end = self.meta.universe_coverage(uid)
        except KeyError as exc:
            self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
            return

        raw_date = first_query_param(query, "date")
        raw_cols = first_query_param(query, "columns")
        raw_q = (first_query_param(query, "q", "") or "").strip() or None
        try:
            as_of_date = _parse_as_of_param(raw_date, cov_end)
            columns = _parse_columns_param(raw_cols)
            tsv_text = str(
                self.meta.export_universe_tsv(uid, as_of_date, columns=columns, query=raw_q)
            )
        except CoverageError as exc:
            self._send_error_json(
                HTTPStatus.BAD_REQUEST,
                str(exc),
                extra={
                    "coverage_start": cov_start.isoformat(),
                    "coverage_end": cov_end.isoformat(),
                },
            )
            return
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        filename = f"{uid.lower()}_{as_of_date.isoformat()}.tsv"
        self._send_bytes(
            HTTPStatus.OK,
            tsv_text.encode("utf-8"),
            "text/tab-separated-values; charset=utf-8",
            extra_headers={
                "Content-Disposition": f'attachment; filename="{filename}"',
                "Cache-Control": "no-store",
            },
        )

    def _handle_history(self, raw_uid: str, query: dict[str, list[str]]) -> None:
        uid = unquote(raw_uid).strip().upper()
        try:
            self.meta.universe_coverage(uid)
        except KeyError as exc:
            self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
            return

        raw_ticker = first_query_param(query, "ticker") or first_query_param(query, "symbol")
        if raw_ticker is None or not raw_ticker.strip():
            self._send_error_json(
                HTTPStatus.BAD_REQUEST,
                "Missing required query parameter: ticker",
            )
            return

        try:
            as_of_date = _parse_optional_date(first_query_param(query, "as_of"), name="as_of")
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        sym = raw_ticker.strip().upper()
        try:
            intervals = self.meta.symbol_history_rows(uid, sym)
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        keys = _canonical_keys_from_intervals(intervals)
        splits = self.meta.instrument_splits_rows(
            composite_figis=keys,
            ticker=sym if not keys else None,
        )
        pit_summary = _compute_pit_summary(splits, as_of_date)

        self._send_json(
            HTTPStatus.OK,
            {
                "universe_id": uid,
                "ticker": sym,
                "symbol": sym,
                "as_of_date": as_of_date.isoformat() if as_of_date else None,
                "intervals": intervals,
                "splits": splits,
                "pit_summary": pit_summary,
            },
        )

    def _handle_splits(self, query: dict[str, list[str]]) -> None:
        parsed = self._parse_splits_filters(query)
        if parsed is None:
            return
        scope, universe_id, start_date, end_date, status, q = parsed
        sort_by = (first_query_param(query, "sort", "") or "").strip() or None
        sort_dir = (first_query_param(query, "dir", "") or "").strip() or None

        try:
            limit = _parse_int_param(
                first_query_param(query, "limit"),
                default=DEFAULT_SPLITS_LIMIT,
                minimum=1,
                maximum=MAX_SPLITS_LIMIT,
            )
            offset = _parse_int_param(
                first_query_param(query, "offset"),
                default=0,
                minimum=0,
                maximum=1_000_000,
            )
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        if not self.meta.has_splits():
            self._send_json(
                HTTPStatus.OK,
                {
                    "available": False,
                    "scope": scope,
                    "total_matched": 0,
                    "returned": 0,
                    "offset": offset,
                    "truncated": False,
                    "columns": list(DEFAULT_SPLITS_EXPORT_COLUMNS),
                    "rows": [],
                    "summary": self.meta.splits_summary(),
                },
            )
            return

        rows, total_matched = self.meta.splits_rows(
            universe_id=universe_id,
            start=start_date,
            end=end_date,
            status=status,
            query=q,
            sort_by=sort_by,
            sort_dir=sort_dir,
            limit=limit,
            offset=offset,
        )
        self._send_json(
            HTTPStatus.OK,
            {
                "available": True,
                "scope": scope,
                "total_matched": total_matched,
                "returned": len(rows),
                "offset": offset,
                "truncated": (offset + len(rows)) < total_matched,
                "columns": list(DEFAULT_SPLITS_EXPORT_COLUMNS),
                "rows": rows,
                "summary": self.meta.splits_summary(),
            },
        )

    def _handle_splits_export_tsv(self, query: dict[str, list[str]]) -> None:
        if not self.meta.has_splits():
            self._send_error_json(HTTPStatus.NOT_FOUND, "Splits table is not available")
            return

        parsed = self._parse_splits_filters(query)
        if parsed is None:
            return
        scope, universe_id, start_date, end_date, status, q = parsed

        try:
            columns = _parse_columns_param(first_query_param(query, "columns"))
            tsv_text = self.meta.export_splits_tsv(
                universe_id=universe_id,
                start=start_date,
                end=end_date,
                status=status,
                query=q,
                columns=columns,
            )
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        filename = f"splits_{scope.lower()}.tsv"
        self._send_bytes(
            HTTPStatus.OK,
            tsv_text.encode("utf-8"),
            "text/tab-separated-values; charset=utf-8",
            extra_headers={
                "Content-Disposition": f'attachment; filename="{filename}"',
                "Cache-Control": "no-store",
            },
        )

    def _handle_splits_instrument(self, query: dict[str, list[str]]) -> None:
        raw_figi = (first_query_param(query, "composite_figi") or "").strip()
        raw_ticker = (
            (first_query_param(query, "ticker") or first_query_param(query, "symbol") or "")
            .strip()
            .upper()
        )
        if not raw_figi and not raw_ticker:
            self._send_error_json(
                HTTPStatus.BAD_REQUEST,
                "Provide composite_figi or ticker query parameter",
            )
            return

        intervals = self.meta.instrument_history_by_figi(raw_figi) if raw_figi else []
        splits = self.meta.instrument_splits_rows(
            composite_figis=[raw_figi] if raw_figi else (),
            ticker=raw_ticker or None,
        )
        self._send_json(
            HTTPStatus.OK,
            {
                "composite_figi": raw_figi or None,
                "ticker": raw_ticker or None,
                "intervals": intervals,
                "splits": splits,
            },
        )

    def _handle_changes(self, raw_uid: str, query: dict[str, list[str]]) -> None:
        uid = unquote(raw_uid).strip().upper()
        try:
            cov_start, cov_end = self.meta.universe_coverage(uid)
        except KeyError as exc:
            self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
            return

        raw_action = (first_query_param(query, "action", "") or "").strip() or None
        raw_q = (first_query_param(query, "q", "") or "").strip() or None
        try:
            start_date = _parse_optional_date(first_query_param(query, "start"), name="start")
            end_date = _parse_optional_date(first_query_param(query, "end"), name="end")
            rows = self.meta.universe_changes_rows(
                uid,
                action=raw_action,
                start=start_date,
                end=end_date,
                query=raw_q,
            )
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        counts = {"ADDED": 0, "REMOVED": 0, "RENAMED": 0}
        for row in rows:
            act = str(row.get("action") or "")
            if act in counts:
                counts[act] += 1

        self._send_json(
            HTTPStatus.OK,
            {
                "universe_id": uid,
                "coverage_start": cov_start.isoformat(),
                "coverage_end": cov_end.isoformat(),
                "count": len(rows),
                "counts": counts,
                "columns": list(DEFAULT_CHANGES_EXPORT_COLUMNS),
                "rows": rows,
            },
        )

    def _handle_changes_export_tsv(self, raw_uid: str, query: dict[str, list[str]]) -> None:
        uid = unquote(raw_uid).strip().upper()
        try:
            self.meta.universe_coverage(uid)
        except KeyError as exc:
            self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
            return

        raw_action = (first_query_param(query, "action", "") or "").strip() or None
        raw_q = (first_query_param(query, "q", "") or "").strip() or None
        try:
            start_date = _parse_optional_date(first_query_param(query, "start"), name="start")
            end_date = _parse_optional_date(first_query_param(query, "end"), name="end")
            columns = _parse_columns_param(first_query_param(query, "columns"))
            tsv_text = self.meta.export_universe_changes_tsv(
                uid,
                action=raw_action,
                start=start_date,
                end=end_date,
                query=raw_q,
                columns=columns,
            )
        except ValueError as exc:
            self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            return

        filename = f"{uid.lower()}_changes.tsv"
        self._send_bytes(
            HTTPStatus.OK,
            tsv_text.encode("utf-8"),
            "text/tab-separated-values; charset=utf-8",
            extra_headers={
                "Content-Disposition": f'attachment; filename="{filename}"',
                "Cache-Control": "no-store",
            },
        )

    def _dispatch(self) -> None:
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
            self._handle_health()
            return

        try:
            if path == "/api/universes":
                self._handle_list_universes()
                return

            if path == "/api/splits":
                self._handle_splits(query)
                return

            if path == "/api/splits/export.tsv":
                self._handle_splits_export_tsv(query)
                return

            if path == "/api/splits/instrument":
                self._handle_splits_instrument(query)
                return

            if path.startswith("/api/universes/"):
                rest = path[len("/api/universes/") :]
                parts = rest.split("/")
                if len(parts) == 2 and parts[0]:
                    raw_uid, action = parts
                    if action == "members":
                        self._handle_members(raw_uid, query)
                        return
                    if action == "export.tsv":
                        self._handle_export_tsv(raw_uid, query)
                        return
                    if action == "history":
                        self._handle_history(raw_uid, query)
                        return
                    if action == "changes":
                        self._handle_changes(raw_uid, query)
                        return
                    if action == "changes.tsv":
                        self._handle_changes_export_tsv(raw_uid, query)
                        return
        except Exception:
            logger.exception("Refdata dispatch failed: %s", path)
            self._send_error_json(
                HTTPStatus.SERVICE_UNAVAILABLE,
                "Refdata storage unavailable",
            )
            return

        if path.startswith("/api/"):
            self._send_error_json(HTTPStatus.NOT_FOUND, f"Unknown endpoint: {path}")
            return

        self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch()

    def do_HEAD(self) -> None:  # noqa: N802
        self._dispatch()

    def _method_not_allowed(self) -> None:
        method_not_allowed(self, "GET, HEAD")

    do_POST = _method_not_allowed  # noqa: N815
    do_PUT = _method_not_allowed  # noqa: N815
    do_DELETE = _method_not_allowed  # noqa: N815
    do_PATCH = _method_not_allowed  # noqa: N815


def _make_handler(meta: RefdataClient) -> type[BaseHTTPRequestHandler]:
    """Bind `meta` onto a subclass of `RefdataHandler` for `ThreadingHTTPServer`."""
    return type("BoundRefdataHandler", (RefdataHandler,), {"meta": meta})


def create_server(
    storage_uri: str | Path | None = None,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    auto_build: bool = True,
) -> ThreadingHTTPServer:
    """Create a `ThreadingHTTPServer` serving the refdata web viewer and API."""
    meta = _resolve_metadata(storage_uri, auto_build=auto_build)
    handler = _make_handler(meta)
    return ThreadingHTTPServer((host, port), handler)


def serve(
    storage_uri: str | Path | None = None,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    auto_build: bool = True,
) -> None:
    """Run the refdata HTTP server until interrupted."""
    server = create_server(storage_uri=storage_uri, host=host, port=port, auto_build=auto_build)
    meta = getattr(server.RequestHandlerClass, "meta", None)
    close_fn = getattr(meta, "close", None)
    serve_http_with_graceful_shutdown(
        server,
        label="Refdata Viewer",
        on_shutdown=close_fn if callable(close_fn) else None,
    )
