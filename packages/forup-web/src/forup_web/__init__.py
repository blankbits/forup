"""Shared zero-dependency web assets and HTTP server helpers for `forup`."""

from forup_web.server import (
    FAVICON_SVG_PATH,
    STATIC_DIR,
    THEME_CSS_PATH,
    compose_app_css,
    favicon_svg_bytes,
    send_bytes,
    send_json,
    serve_http_with_graceful_shutdown,
    theme_css_bytes,
)

__all__ = [
    "FAVICON_SVG_PATH",
    "STATIC_DIR",
    "THEME_CSS_PATH",
    "compose_app_css",
    "favicon_svg_bytes",
    "send_bytes",
    "send_json",
    "serve_http_with_graceful_shutdown",
    "theme_css_bytes",
]
