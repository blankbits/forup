"""Shared zero-dependency web assets and HTTP server helpers for `forup`."""

from forup_web.server import (
    DEFAULT_CONTENT_TYPES,
    FAVICON_SVG_PATH,
    STATIC_DIR,
    THEME_CSS_PATH,
    compose_app_css,
    favicon_svg_bytes,
    first_query_param,
    method_not_allowed,
    parse_query_params,
    send_bytes,
    send_error_json,
    send_json,
    serve_http_with_graceful_shutdown,
    serve_static_file,
    theme_css_bytes,
)

__all__ = [
    "DEFAULT_CONTENT_TYPES",
    "FAVICON_SVG_PATH",
    "STATIC_DIR",
    "THEME_CSS_PATH",
    "compose_app_css",
    "favicon_svg_bytes",
    "first_query_param",
    "method_not_allowed",
    "parse_query_params",
    "send_bytes",
    "send_error_json",
    "send_json",
    "serve_http_with_graceful_shutdown",
    "serve_static_file",
    "theme_css_bytes",
]
