"""Stdlib HTTP server and JSON/TSV API for browsing `forup` market metadata."""

from __future__ import annotations

import datetime as dt
import json
import math
import signal
import tempfile
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from market_metadata.build import MANIFEST_REL_PATH, build_refdata
from market_metadata.client import (
    DEFAULT_CHANGES_EXPORT_COLUMNS,
    DEFAULT_EXPORT_COLUMNS,
    DEFAULT_SPLITS_EXPORT_COLUMNS,
    CoverageError,
    MarketMetadata,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"
MAX_SPLITS_LIMIT = 2000
DEFAULT_SPLITS_LIMIT = 500

_MIME_TYPES: dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
    ".png": "image/png",
}


def _resolve_metadata(
    storage_uri: str | Path | None,
    *,
    auto_build: bool,
) -> MarketMetadata:
    meta = MarketMetadata(storage_uri)
    try:
        meta.manifest()
        return meta
    except FileNotFoundError:
        if not auto_build or meta.storage_uri.startswith("gs://"):
            raise

    try:
        build_refdata(storage_uri=meta.storage_uri)
        return MarketMetadata(meta.storage_uri)
    except OSError:
        fallback_dir = Path(tempfile.mkdtemp(prefix="market_metadata_refdata_"))
        build_refdata(storage_uri=fallback_dir)
        return MarketMetadata(fallback_dir)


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
        iid = iv.get("instrument_id")
        cik = iv.get("cik")
        if iid:
            keys.add(iid)
        if cik:
            keys.add(f"CIK:{cik}")
    return sorted(keys)


def _compute_pit_summary(
    splits: list[dict[str, object]],
    as_of_date: dt.date | None,
) -> dict[str, object] | None:
    if as_of_date is None or not splits:
        return None
    as_of_iso = as_of_date.isoformat()
    applied = [s for s in splits if str(s["execution_date"]) <= as_of_iso]
    price_factors = [float(s["price_factor"]) for s in applied]
    volume_factors = [float(s["volume_factor"]) for s in applied]
    return {
        "as_of_date": as_of_iso,
        "applied_count": len(applied),
        "future_count": len(splits) - len(applied),
        "cumulative_price_factor": math.prod(price_factors) if price_factors else 1.0,
        "cumulative_volume_factor": math.prod(volume_factors) if volume_factors else 1.0,
    }


def _make_handler(meta: MarketMetadata) -> type[BaseHTTPRequestHandler]:
    static_root = STATIC_DIR.resolve()

    class MarketMetadataHandler(BaseHTTPRequestHandler):
        server_version = "forup-market-metadata/0.1"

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

        def _send_json(self, status: int, payload: dict[str, object]) -> None:
            body = json.dumps(payload, indent=None, separators=(",", ":")).encode("utf-8")
            self._send_bytes(
                status,
                body,
                "application/json; charset=utf-8",
                extra_headers={"Cache-Control": "no-store"},
            )

        def _send_error_json(
            self,
            status: int,
            message: str,
            *,
            extra: dict[str, object] | None = None,
        ) -> None:
            payload: dict[str, object] = {"error": message}
            if extra:
                payload.update(extra)
            self._send_json(status, payload)

        def _serve_static(self, filename: str) -> None:
            candidate = (static_root / filename).resolve()
            if candidate.parent != static_root or not candidate.is_file():
                self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")
                return
            mime = _MIME_TYPES.get(candidate.suffix.lower(), "application/octet-stream")
            body = candidate.read_bytes()
            cache = "no-store" if candidate.suffix.lower() == ".html" else "public, max-age=300"
            self._send_bytes(
                HTTPStatus.OK,
                body,
                mime,
                extra_headers={"Cache-Control": cache},
            )

        def _parse_splits_filters(
            self,
            query: dict[str, list[str]],
        ) -> tuple[str, str | None, dt.date | None, dt.date | None, str | None, str | None] | None:
            raw_scope = (query.get("scope", ["ALL"])[0] or "ALL").strip().upper()
            universe_id: str | None = None
            if raw_scope != "ALL":
                try:
                    meta.universe_coverage(raw_scope)
                except KeyError as exc:
                    self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                    return None
                universe_id = raw_scope

            try:
                start_date = _parse_optional_date(query.get("start", [None])[0], name="start")
                end_date = _parse_optional_date(query.get("end", [None])[0], name="end")
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                return None

            raw_status = (query.get("status", [""])[0] or "").strip() or None
            raw_q = (query.get("q", [""])[0] or "").strip() or None
            return raw_scope, universe_id, start_date, end_date, raw_status, raw_q

        def _handle_health(self) -> None:
            manifest = meta.manifest()
            universes = manifest.get("universes", {})
            self._send_json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "service": "market-metadata",
                    "built_at_utc": manifest.get("built_at_utc"),
                    "universe_count": len(universes),
                    "has_splits": meta.has_splits(),
                    "storage_backend": "gcs" if meta.storage_uri.startswith("gs://") else "local",
                    "manifest_path": MANIFEST_REL_PATH,
                },
            )

        def _handle_list_universes(self) -> None:
            manifest = meta.manifest()
            self._send_json(
                HTTPStatus.OK,
                {
                    "built_at_utc": manifest.get("built_at_utc"),
                    "default_export_columns": list(DEFAULT_EXPORT_COLUMNS),
                    "universes": meta.list_universes(),
                    "splits": meta.splits_summary(),
                },
            )

        def _handle_members(self, raw_uid: str, query: dict[str, list[str]]) -> None:
            uid = unquote(raw_uid).strip().upper()
            try:
                cov_start, cov_end = meta.universe_coverage(uid)
            except KeyError as exc:
                self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                return

            raw_date = query.get("date", [None])[0]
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
                rows = meta.universe_members_rows(uid, as_of_date)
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

            figi_count = sum(1 for row in rows if row["instrument_id"])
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
                cov_start, cov_end = meta.universe_coverage(uid)
            except KeyError as exc:
                self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                return

            raw_date = query.get("date", [None])[0]
            raw_cols = query.get("columns", [None])[0]
            try:
                as_of_date = _parse_as_of_param(raw_date, cov_end)
                columns = _parse_columns_param(raw_cols)
                tsv_text = str(meta.export_universe_tsv(uid, as_of_date, columns=columns))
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
                meta.universe_coverage(uid)
            except KeyError as exc:
                self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                return

            raw_symbol = query.get("symbol", [None])[0]
            if raw_symbol is None or not raw_symbol.strip():
                self._send_error_json(
                    HTTPStatus.BAD_REQUEST,
                    "Missing required query parameter: symbol",
                )
                return

            try:
                as_of_date = _parse_optional_date(query.get("as_of", [None])[0], name="as_of")
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                return

            sym = raw_symbol.strip().upper()
            try:
                intervals = meta.symbol_history_rows(uid, sym)
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                return

            keys = _canonical_keys_from_intervals(intervals)
            splits = meta.instrument_splits_rows(
                composite_figis=keys,
                ticker=sym if not keys else None,
            )
            pit_summary = _compute_pit_summary(splits, as_of_date)

            self._send_json(
                HTTPStatus.OK,
                {
                    "universe_id": uid,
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

            try:
                limit = _parse_int_param(
                    query.get("limit", [None])[0],
                    default=DEFAULT_SPLITS_LIMIT,
                    minimum=1,
                    maximum=MAX_SPLITS_LIMIT,
                )
                offset = _parse_int_param(
                    query.get("offset", [None])[0],
                    default=0,
                    minimum=0,
                    maximum=1_000_000,
                )
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                return

            if not meta.has_splits():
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
                        "summary": meta.splits_summary(),
                    },
                )
                return

            rows, total_matched = meta.splits_rows(
                universe_id=universe_id,
                start=start_date,
                end=end_date,
                status=status,
                query=q,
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
                    "summary": meta.splits_summary(),
                },
            )

        def _handle_splits_export_tsv(self, query: dict[str, list[str]]) -> None:
            if not meta.has_splits():
                self._send_error_json(HTTPStatus.NOT_FOUND, "Splits table is not available")
                return

            parsed = self._parse_splits_filters(query)
            if parsed is None:
                return
            scope, universe_id, start_date, end_date, status, q = parsed

            try:
                columns = _parse_columns_param(query.get("columns", [None])[0])
                tsv_text = meta.export_splits_tsv(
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
            raw_figi = (query.get("composite_figi", [""])[0] or "").strip()
            raw_ticker = (query.get("ticker", [""])[0] or "").strip().upper()
            if not raw_figi and not raw_ticker:
                self._send_error_json(
                    HTTPStatus.BAD_REQUEST,
                    "Provide composite_figi or ticker query parameter",
                )
                return

            intervals = meta.instrument_history_by_figi(raw_figi) if raw_figi else []
            splits = meta.instrument_splits_rows(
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
                cov_start, cov_end = meta.universe_coverage(uid)
            except KeyError as exc:
                self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                return

            raw_action = (query.get("action", [""])[0] or "").strip() or None
            raw_q = (query.get("q", [""])[0] or "").strip() or None
            try:
                start_date = _parse_optional_date(query.get("start", [None])[0], name="start")
                end_date = _parse_optional_date(query.get("end", [None])[0], name="end")
                rows = meta.universe_changes_rows(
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
                meta.universe_coverage(uid)
            except KeyError as exc:
                self._send_error_json(HTTPStatus.NOT_FOUND, str(exc))
                return

            raw_action = (query.get("action", [""])[0] or "").strip() or None
            raw_q = (query.get("q", [""])[0] or "").strip() or None
            try:
                start_date = _parse_optional_date(query.get("start", [None])[0], name="start")
                end_date = _parse_optional_date(query.get("end", [None])[0], name="end")
                columns = _parse_columns_param(query.get("columns", [None])[0])
                tsv_text = meta.export_universe_changes_tsv(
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
            query = parse_qs(parsed.query)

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

            if path.startswith("/api/"):
                self._send_error_json(HTTPStatus.NOT_FOUND, f"Unknown endpoint: {path}")
                return

            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch()

        def do_HEAD(self) -> None:  # noqa: N802
            self._dispatch()

        def _method_not_allowed(self) -> None:
            self._send_error_json(HTTPStatus.METHOD_NOT_ALLOWED, "Method not allowed")

        do_POST = _method_not_allowed  # noqa: N815
        do_PUT = _method_not_allowed  # noqa: N815
        do_DELETE = _method_not_allowed  # noqa: N815
        do_PATCH = _method_not_allowed  # noqa: N815

    return MarketMetadataHandler


def create_server(
    storage_uri: str | Path | None = None,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    auto_build: bool = True,
) -> ThreadingHTTPServer:
    """Create a `ThreadingHTTPServer` serving the market metadata web viewer and API."""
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
    """Run the market metadata HTTP server until interrupted."""
    server = create_server(storage_uri=storage_uri, host=host, port=port, auto_build=auto_build)
    bound_host, bound_port = server.server_address[:2]
    print(f"Market Metadata Viewer listening at http://{bound_host}:{bound_port}", flush=True)

    if threading.current_thread() is threading.main_thread():

        def _handle_sigterm(signum: int, _frame: object) -> None:
            print(f"Received signal {signum}; shutting down gracefully", flush=True)
            threading.Thread(target=server.shutdown, daemon=True).start()

        signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
