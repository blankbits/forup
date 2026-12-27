"""Shared stdlib HTTP helpers, asset loaders, and graceful SIGTERM shutdown."""

from __future__ import annotations

import json
import signal
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

STATIC_DIR = Path(__file__).resolve().parent / "static"
THEME_CSS_PATH = STATIC_DIR / "theme.css"
FAVICON_SVG_PATH = STATIC_DIR / "favicon.svg"


def theme_css_bytes() -> bytes:
    """Return the canonical `forup` dark theme CSS tokens and reset."""
    return THEME_CSS_PATH.read_bytes()


def favicon_svg_bytes() -> bytes:
    """Return the canonical `forup` double-chevron SVG favicon."""
    return FAVICON_SVG_PATH.read_bytes()


def compose_app_css(app_css: bytes | str) -> bytes:
    """Prepend `theme.css` to app-specific CSS so `/assets/app.css` stays one request."""
    body = app_css.encode("utf-8") if isinstance(app_css, str) else app_css
    return theme_css_bytes() + b"\n" + body


def send_bytes(
    handler: BaseHTTPRequestHandler,
    status: HTTPStatus | int,
    body: bytes,
    content_type: str,
    *,
    cache_control: str = "no-store",
) -> None:
    """Write a complete HTTP response with standard security/caching headers."""
    handler.send_response(int(status))
    handler.send_header("Content-Type", content_type)
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", cache_control)
    handler.send_header("X-Content-Type-Options", "nosniff")
    handler.end_headers()
    handler.wfile.write(body)


def send_json(
    handler: BaseHTTPRequestHandler,
    status: HTTPStatus | int,
    payload: Any,
    *,
    cache_control: str = "no-store",
) -> None:
    """Serialize and write a JSON HTTP response."""
    raw = json.dumps(payload).encode("utf-8")
    send_bytes(
        handler,
        status,
        raw,
        "application/json; charset=utf-8",
        cache_control=cache_control,
    )


def serve_http_with_graceful_shutdown(
    server: ThreadingHTTPServer,
    *,
    label: str = "service",
    on_shutdown: Any = None,
) -> None:
    """Run a `ThreadingHTTPServer` until SIGINT/SIGTERM with clean Cloud Run drain."""
    host, port = server.server_address[0], server.server_address[1]
    print(f"{label} listening on http://{host}:{port}", flush=True)

    prev_sigterm = None
    in_main_thread = threading.current_thread() is threading.main_thread()
    if in_main_thread:
        prev_sigterm = signal.getsignal(signal.SIGTERM)

        def _handle_sigterm(_signum: int, _frame: Any) -> None:
            threading.Thread(target=server.shutdown, daemon=True).start()

        signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if callable(on_shutdown):
            on_shutdown()
        server.server_close()
        if in_main_thread and prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)
