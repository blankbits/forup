"""Stdlib HTTP server and JSON/TSV API for browsing `forup` market metadata."""

from __future__ import annotations

import datetime as dt
import json
import signal
import tempfile
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from market_metadata.build import MANIFEST_REL_PATH, build_refdata
from market_metadata.client import DEFAULT_EXPORT_COLUMNS, CoverageError, MarketMetadata

STATIC_DIR = Path(__file__).resolve().parent / "static"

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


def _parse_columns_param(raw_columns: str | None) -> list[str] | None:
    if raw_columns is None or not raw_columns.strip():
        return None
    cols = [part.strip() for part in raw_columns.split(",") if part.strip()]
    if not cols:
        raise ValueError("columns query parameter must list at least one column")
    return cols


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

            sym = raw_symbol.strip().upper()
            try:
                intervals = meta.symbol_history_rows(uid, sym)
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
                return

            self._send_json(
                HTTPStatus.OK,
                {
                    "universe_id": uid,
                    "symbol": sym,
                    "intervals": intervals,
                },
            )

        def _dispatch(self) -> None:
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
                self._handle_health()
                return

            if path == "/api/universes":
                self._handle_list_universes()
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
