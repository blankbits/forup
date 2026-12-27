"""Read-only, scale-to-zero stdlib HTTP server for browsing the Experiment Ledger.

Hosted on Cloud Run (`forup-be.cloud.run`). Supports GET/HEAD only (405 on mutations),
zero background polling, graceful SIGTERM shutdown, and safe run_id validation.
"""

from __future__ import annotations

import json
import signal
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from backtest_engine.config import ParquetConfig, load_config
from backtest_engine.ledger import ExperimentLedger, validate_run_id
from backtest_engine.metrics import sanitize_json
from backtest_engine.storage import create_storage_backend

STATIC_DIR = Path(__file__).resolve().parent / "static"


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
        name: (STATIC_DIR / name).read_bytes()
        for name in {entry[0] for entry in static_files.values()}
    }

    class BacktestLedgerHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "forup-backtest-engine/0.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(
            self,
            status: HTTPStatus,
            body: bytes,
            content_type: str,
            *,
            cache_control: str = "no-store",
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache_control)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
            body = json.dumps(sanitize_json(payload), separators=(",", ":")).encode("utf-8")
            self._send_bytes(status, body, "application/json; charset=utf-8")

        def _dispatch(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            if path in static_files:
                fname, content_type, cache_control = static_files[path]
                self._send_bytes(
                    HTTPStatus.OK,
                    static_bytes[fname],
                    content_type,
                    cache_control=cache_control,
                )
                return

            if path == "/api/health":
                runs = ledger.list_runs()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "backtest-engine",
                        "read_only": True,
                        "storage_uri": ledger.storage.root_uri,
                        "run_count": len(runs),
                    },
                )
                return

            if path == "/api/runs":
                family_id = (qs.get("family_id", [None])[0] or "").strip() or None
                strategy_id = (qs.get("strategy_id", [None])[0] or "").strip() or None
                try:
                    limit = _parse_limit(qs.get("limit", [None])[0])
                except ValueError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                    return
                runs = ledger.list_runs(
                    family_id=family_id,
                    strategy_id=strategy_id,
                    limit=limit,
                )
                self._send_json(
                    HTTPStatus.OK,
                    {"runs": [r.to_dict() for r in runs], "total": len(runs)},
                )
                return

            if path.startswith("/api/runs/"):
                raw_id = unquote(path[len("/api/runs/") :])
                try:
                    run_id = validate_run_id(raw_id)
                except ValueError:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Run not found: {raw_id}"})
                    return
                found = ledger.get_run(run_id)
                if found is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Run not found: {run_id}"})
                    return
                entry, report = found
                self._send_json(
                    HTTPStatus.OK,
                    {"entry": entry.to_dict(), "report": report},
                )
                return

            if path == "/api/lockbox":
                family_id = (qs.get("family_id", [None])[0] or "").strip() or None
                audits = ledger.list_lockbox_audits(family_id=family_id)
                self._send_json(
                    HTTPStatus.OK,
                    {"audits": [a.to_dict() for a in audits], "total": len(audits)},
                )
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Not found: {path}"})

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch()

        def do_HEAD(self) -> None:  # noqa: N802
            self._dispatch()

        def _method_not_allowed(self) -> None:
            self._send_json(
                HTTPStatus.METHOD_NOT_ALLOWED,
                {"error": "Read-only ledger server: method not allowed"},
            )

        do_POST = _method_not_allowed  # noqa: N815
        do_PUT = _method_not_allowed  # noqa: N815
        do_DELETE = _method_not_allowed  # noqa: N815
        do_PATCH = _method_not_allowed  # noqa: N815

    return BacktestLedgerHandler


def create_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    derived_uri: str | None = None,
    parquet_config: ParquetConfig | None = None,
) -> ThreadingHTTPServer:
    """Create a read-only `ThreadingHTTPServer` backed by `ExperimentLedger`."""
    if derived_uri is None:
        cfg = load_config()
        resolved_uri = cfg.storage.resolved_derived_uri()
        p_cfg = parquet_config or cfg.parquet
    else:
        resolved_uri = derived_uri
        p_cfg = parquet_config or ParquetConfig()
    storage = create_storage_backend(resolved_uri)
    ledger = ExperimentLedger(storage, p_cfg)
    handler = _make_handler(ledger)
    return ThreadingHTTPServer((host, port), handler)


def serve(
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    derived_uri: str | None = None,
    parquet_config: ParquetConfig | None = None,
) -> None:
    """Run the read-only Backtest Ledger HTTP server until interrupted."""
    server = create_server(
        host=host,
        port=port,
        derived_uri=derived_uri,
        parquet_config=parquet_config,
    )
    bound_host, bound_port = server.server_address[:2]
    print(f"forup Backtest Engine Ledger listening at http://{bound_host}:{bound_port}", flush=True)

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
