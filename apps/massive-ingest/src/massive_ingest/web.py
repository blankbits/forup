"""Stdlib HTTP server & JSON API for monitoring and controlling `massive-ingest` runs.

All run mutations (start, pause, resume, delete) delegate directly to the
`massive-ingest` CLI (`python -m massive_ingest.cli runs ... --json`), so the
Web UX and CLI share a single control path.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from massive_ingest.config import DEFAULT_DATASETS, PipelineConfig, resolve_refdata_uri
from massive_ingest.manifest import DatasetManifest
from massive_ingest.runs import RunManager, validate_run_id
from massive_ingest.storage import create_storage_backend
from massive_ingest.universe import UniverseCatalog

logger = logging.getLogger(__name__)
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

    meta_lock = threading.Lock()
    meta_cache: dict[str, Any] = {"ts": 0.0, "payload": None}

    def _build_meta_payload(force_refresh: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        with meta_lock:
            if (
                not force_refresh
                and meta_cache["payload"] is not None
                and (now - float(meta_cache["ts"])) < _CACHE_TTL_SECONDS
            ):
                return meta_cache["payload"]

        universes: list[dict[str, Any]] = []
        universe_error: str | None = None
        try:
            catalog = UniverseCatalog.load(refdata_uri)
            universes = catalog.list_universe_summaries()
        except Exception as exc:  # noqa: BLE001
            universe_error = str(exc)
            logger.warning("Failed loading market-metadata catalog: %s", exc)

        known_dataset_ids = [item["id"] for item in DATASET_CATALOG]
        for ds in config.sync.datasets:
            if ds not in known_dataset_ids:
                known_dataset_ids.append(ds)

        lake_summary: list[dict[str, Any]] = []
        total_rows = 0
        total_silver_bytes = 0
        for ds_id in known_dataset_ids:
            try:
                manifest = DatasetManifest.load(ds_id, storage)
                fps = manifest.fingerprints
                if not fps:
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
                dates = sorted(fps)
                ds_rows = sum(fp.row_count for fp in fps.values())
                ds_bytes = sum(fp.silver_size_bytes for fp in fps.values())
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
            except Exception as exc:  # noqa: BLE001
                logger.warning("Failed loading lake summary for %s: %s", ds_id, exc)

        payload: dict[str, Any] = {
            "storage_uri": storage.root_uri,
            "refdata_uri": refdata_uri,
            "backend": manager.backend_name,
            "default_datasets": list(DEFAULT_DATASETS),
            "datasets": DATASET_CATALOG,
            "universes": universes,
            "universe_error": universe_error,
            "lake_summary": lake_summary,
            "totals": {
                "rows": total_rows,
                "silver_bytes": total_silver_bytes,
            },
            "keep_bronze_default": config.storage.keep_bronze,
        }
        with meta_lock:
            meta_cache["ts"] = now
            meta_cache["payload"] = payload
        return payload

    class MassiveIngestHandler(BaseHTTPRequestHandler):
        server_version = "forup-massive-ingest/0.2"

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
            cache = "no-store" if candidate.suffix.lower() == ".html" else "public, max-age=300"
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
            self._send_json(status, payload)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path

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
                force_refresh = "refresh=1" in (parsed.query or "")
                self._send_json(HTTPStatus.OK, _build_meta_payload(force_refresh=force_refresh))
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
                    self._send_json(status, payload)
                    return

            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

        def do_DELETE(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path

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
