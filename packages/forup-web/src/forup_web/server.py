"""Shared stdlib HTTP helpers, asset loaders, and graceful SIGTERM shutdown."""

from __future__ import annotations

import json
import mimetypes
import signal
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

STATIC_DIR = Path(__file__).resolve().parent / "static"
THEME_CSS_PATH = STATIC_DIR / "theme.css"
ALERT_STRIP_JS_PATH = STATIC_DIR / "alert_strip.js"
FAVICON_SVG_PATH = STATIC_DIR / "favicon.svg"

DEFAULT_CONTENT_TYPES: dict[str, str] = {
    ".css": "text/css; charset=utf-8",
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".mjs": "application/javascript; charset=utf-8",
    ".svg": "image/svg+xml",
    ".txt": "text/plain; charset=utf-8",
}


def theme_css_bytes() -> bytes:
    """Return the canonical `forup` dark theme CSS tokens and reset."""
    return THEME_CSS_PATH.read_bytes()


def alert_strip_js_bytes() -> bytes:
    """Return the canonical `forup` vanilla-JS connection alert strip helper."""
    return ALERT_STRIP_JS_PATH.read_bytes()


def favicon_svg_bytes() -> bytes:
    """Return the canonical `forup` double-chevron SVG favicon."""
    return FAVICON_SVG_PATH.read_bytes()


def compose_app_css(app_css: bytes | str) -> bytes:
    """Prepend `theme.css` to app-specific CSS so `/assets/app.css` stays one request."""
    body = app_css.encode("utf-8") if isinstance(app_css, str) else app_css
    return theme_css_bytes() + b"\n" + body


def compose_app_js(app_js: bytes | str) -> bytes:
    """Prepend `alert_strip.js` to app-specific JS so `/assets/app.js` stays one request."""
    body = app_js.encode("utf-8") if isinstance(app_js, str) else app_js
    return alert_strip_js_bytes() + b"\n" + body


def parse_query_params(raw_query: str) -> dict[str, list[str]]:
    """Parse a raw URL query string into `{key: [values...]}`."""
    return parse_qs(raw_query or "", keep_blank_values=False)


def first_query_param(params: dict[str, list[str]], key: str, default: str = "") -> str:
    """Return the first stripped value for `key`, or `default` if absent."""
    values = params.get(key)
    if not values:
        return default
    return str(values[0]).strip()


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
    if getattr(handler, "command", "GET") != "HEAD":
        handler.wfile.write(body)


def method_not_allowed(
    handler: BaseHTTPRequestHandler,
    allowed: str = "GET, HEAD",
) -> None:
    """Write a JSON 405 Method Not Allowed response with an Allow header."""
    raw = json.dumps({"error": "Method not allowed"}).encode("utf-8")
    handler.send_response(int(HTTPStatus.METHOD_NOT_ALLOWED))
    handler.send_header("Allow", allowed)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(raw)))
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("X-Content-Type-Options", "nosniff")
    handler.end_headers()
    if getattr(handler, "command", "GET") != "HEAD":
        handler.wfile.write(raw)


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


def send_error_json(
    handler: BaseHTTPRequestHandler,
    status: HTTPStatus | int,
    message: str,
    **extra: Any,
) -> None:
    """Write a standardized JSON error response (`{\"error\": message, ...}`)."""
    payload: dict[str, Any] = {"error": message, **extra}
    send_json(handler, status, payload)


def serve_static_file(
    handler: BaseHTTPRequestHandler,
    static_dir: Path,
    rel_path: str,
    *,
    content_types: dict[str, str] | None = None,
    cache_control: str = "no-store",
    transform: Any = None,
) -> bool:
    """Serve a file strictly contained within `static_dir`, rejecting path traversal.

    Returns `True` if served, `False` if missing or outside `static_dir`.
    """
    clean_rel = str(rel_path or "").lstrip("/")
    if not clean_rel or "\x00" in clean_rel:
        return False
    base = static_dir.resolve()
    target = (base / clean_rel).resolve()
    try:
        target.relative_to(base)
    except ValueError:
        return False
    if not target.is_file():
        return False

    suffix = target.suffix.lower()
    mapping = content_types if content_types is not None else DEFAULT_CONTENT_TYPES
    content_type = mapping.get(suffix)
    if content_type is None:
        guessed, _enc = mimetypes.guess_type(target.name)
        content_type = guessed or "application/octet-stream"
    body = target.read_bytes()
    if transform is not None:
        body = transform(body)
    send_bytes(
        handler,
        HTTPStatus.OK,
        body,
        content_type,
        cache_control=cache_control,
    )
    return True


def serve_http_with_graceful_shutdown(
    server: ThreadingHTTPServer,
    *,
    label: str = "service",
    on_shutdown: Any = None,
) -> None:
    """Run a `ThreadingHTTPServer` until SIGINT/SIGTERM with clean Cloud Run drain."""
    host, port = server.server_address[0], server.server_address[1]
    print(f"{label} listening on http://{host}:{port}", flush=True)

    stop_event = threading.Event()
    prev_sigterm = None
    in_main_thread = threading.current_thread() is threading.main_thread()
    watcher: threading.Thread | None = None
    if in_main_thread:
        prev_sigterm = signal.getsignal(signal.SIGTERM)

        def _watch_stop() -> None:
            if stop_event.wait():
                server.shutdown()

        watcher = threading.Thread(target=_watch_stop, daemon=True)
        watcher.start()

        def _handle_sigterm(_signum: int, _frame: Any) -> None:
            stop_event.set()

        signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        if watcher is not None:
            watcher.join(timeout=1.0)
        try:
            if callable(on_shutdown):
                on_shutdown()
        finally:
            server.server_close()
            if in_main_thread and prev_sigterm is not None:
                signal.signal(signal.SIGTERM, prev_sigterm)
