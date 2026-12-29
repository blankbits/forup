"""Read-only, scale-to-zero stdlib HTTP server for browsing the Experiment Ledger.

Hosted on Cloud Run (`forup-be.cloud.run`). Supports GET/HEAD only (405 on mutations),
zero background polling, graceful SIGTERM shutdown, and safe run_id validation.
"""

from __future__ import annotations

import logging
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from forup_lake.storage import create_storage_backend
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
)

from backtest_engine.config import ParquetConfig, load_config
from backtest_engine.ledger import ExperimentLedger, validate_run_id
from backtest_engine.metrics import sanitize_json

STATIC_DIR = Path(__file__).resolve().parent / "static"
logger = logging.getLogger(__name__)


def _parse_limit(raw: str | None, *, default: int = 100, maximum: int = 500) -> int:
    if raw is None or not raw.strip():
        return default
    try:
        val = int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid limit parameter: {raw!r}") from exc
    return max(1, min(maximum, val))


def _make_handler(ledger: ExperimentLedger) -> type[BaseHTTPRequestHandler]:
    static_files = {
        "/": ("index.html", "text/html; charset=utf-8", "no-store"),
        "/index.html": ("index.html", "text/html; charset=utf-8", "no-store"),
        "/assets/app.css": ("app.css", "text/css; charset=utf-8", "public, max-age=300"),
        "/assets/app.js": (
            "app.js",
            "application/javascript; charset=utf-8",
            "public, max-age=300",
        ),
        "/favicon.svg": ("favicon.svg", "image/svg+xml", "public, max-age=86400"),
        "/assets/favicon.svg": ("favicon.svg", "image/svg+xml", "public, max-age=86400"),
    }
    static_bytes = {
        "index.html": (STATIC_DIR / "index.html").read_bytes(),
        "app.css": compose_app_css((STATIC_DIR / "app.css").read_bytes()),
        "app.js": compose_app_js((STATIC_DIR / "app.js").read_bytes()),
        "favicon.svg": favicon_svg_bytes(),
    }

    health_cache_lock = threading.Lock()
    health_cache: dict[str, float | int] = {"ts": 0.0, "count": 0}
    health_cache_ttl_s = 30.0

    class BacktestLedgerHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "forup-backtest-engine/0.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_sanitized(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
            send_json(self, status, sanitize_json(payload))

        def _dispatch(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_query_params(parsed.query)

            if path in static_files:
                fname, content_type, cache_control = static_files[path]
                send_bytes(
                    self,
                    HTTPStatus.OK,
                    static_bytes[fname],
                    content_type,
                    cache_control=cache_control,
                )
                return

            if path == "/api/health":
                try:
                    now = time.monotonic()
                    with health_cache_lock:
                        cached_ts = float(health_cache["ts"])
                        needs_refresh = cached_ts == 0.0 or (now - cached_ts) >= health_cache_ttl_s
                        run_count = int(health_cache["count"])
                    if needs_refresh:
                        refreshed = ledger.count_run_files()
                        with health_cache_lock:
                            health_cache["count"] = refreshed
                            health_cache["ts"] = now
                        run_count = refreshed
                except Exception:
                    logging.getLogger(__name__).exception("Ledger health check failed")
                    send_error_json(
                        self,
                        HTTPStatus.SERVICE_UNAVAILABLE,
                        "Ledger storage unavailable",
                    )
                    return
                self._send_sanitized(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "status": "ok",
                        "service": "backtest-engine",
                        "read_only": True,
                        "storage_uri": ledger.storage.root_uri,
                        "run_count": run_count,
                    },
                )
                return

            try:
                if path == "/api/runs":
                    family_id = (first_query_param(qs, "family_id") or "").strip() or None
                    strategy_id = (first_query_param(qs, "strategy_id") or "").strip() or None
                    try:
                        limit = _parse_limit(first_query_param(qs, "limit"))
                    except ValueError as exc:
                        send_error_json(self, HTTPStatus.BAD_REQUEST, str(exc))
                        return
                    runs = ledger.list_runs(
                        family_id=family_id,
                        strategy_id=strategy_id,
                        limit=limit,
                    )
                    self._send_sanitized(
                        HTTPStatus.OK,
                        {"runs": [r.to_dict() for r in runs], "total": len(runs)},
                    )
                    return

                if path.startswith("/api/runs/"):
                    raw_id = unquote(path[len("/api/runs/") :])
                    try:
                        run_id = validate_run_id(raw_id)
                    except ValueError:
                        self._send_sanitized(
                            HTTPStatus.NOT_FOUND, {"error": f"Run not found: {raw_id}"}
                        )
                        return
                    found = ledger.get_run(run_id)
                    if found is None:
                        self._send_sanitized(
                            HTTPStatus.NOT_FOUND, {"error": f"Run not found: {run_id}"}
                        )
                        return
                    entry, report = found
                    self._send_sanitized(
                        HTTPStatus.OK,
                        {"entry": entry.to_dict(), "report": report},
                    )
                    return

                if path == "/api/lockbox":
                    family_id = (first_query_param(qs, "family_id") or "").strip() or None
                    audits = ledger.list_lockbox_audits(family_id=family_id)
                    self._send_sanitized(
                        HTTPStatus.OK,
                        {"audits": [a.to_dict() for a in audits], "total": len(audits)},
                    )
                    return
            except Exception:
                logger.exception("Ledger storage error handling GET %s", path)
                send_error_json(
                    self,
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    "Experiment ledger temporarily unavailable.",
                )
                return

            self._send_sanitized(HTTPStatus.NOT_FOUND, {"error": f"Not found: {path}"})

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
        do_OPTIONS = _method_not_allowed  # noqa: N815

    return BacktestLedgerHandler


def create_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    experiments_uri: str | None = None,
    parquet_config: ParquetConfig | None = None,
) -> ThreadingHTTPServer:
    """Create a read-only `ThreadingHTTPServer` backed by `ExperimentLedger`."""
    if experiments_uri is None:
        cfg = load_config()
        resolved_uri = cfg.storage.resolved_experiments_uri()
        p_cfg = parquet_config or cfg.parquet
    else:
        resolved_uri = experiments_uri
        p_cfg = parquet_config or ParquetConfig()
    storage = create_storage_backend(resolved_uri)
    ledger = ExperimentLedger(storage, p_cfg)
    handler = _make_handler(ledger)
    return ThreadingHTTPServer((host, port), handler)


def serve(
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    experiments_uri: str | None = None,
    parquet_config: ParquetConfig | None = None,
) -> None:
    """Run the read-only Backtest Ledger HTTP server until interrupted."""
    server = create_server(
        host=host,
        port=port,
        experiments_uri=experiments_uri,
        parquet_config=parquet_config,
    )
    serve_http_with_graceful_shutdown(server, label="forup Backtest Engine Ledger")
