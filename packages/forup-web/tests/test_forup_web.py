"""Tests for `forup_web` shared assets and CSS composition."""

from __future__ import annotations

import io
import json
from http import HTTPStatus
from pathlib import Path

from forup_web import (
    alert_strip_js_bytes,
    compose_app_css,
    compose_app_js,
    favicon_svg_bytes,
    first_query_param,
    parse_query_params,
    send_error_json,
    serve_static_file,
    theme_css_bytes,
)


class _DummyHandler:
    def __init__(self) -> None:
        self.status: int | None = None
        self.headers: dict[str, str] = {}
        self.wfile = io.BytesIO()

    def send_response(self, status: int) -> None:
        self.status = status

    def send_header(self, key: str, value: str) -> None:
        self.headers[key] = value

    def end_headers(self) -> None:
        pass


def test_shared_theme_and_favicon_assets() -> None:
    css = theme_css_bytes().decode("utf-8")
    assert "--bg-root: #070a0f;" in css
    assert "--accent-cyan: #38bdf8;" in css
    assert ".forup-alert-strip" in css
    assert ".forup-alert-strip__retry" in css
    composed = compose_app_css(".app-shell { display: flex; }").decode("utf-8")
    assert composed.startswith(":root {")
    assert ".app-shell { display: flex; }" in composed

    alert_js = alert_strip_js_bytes().decode("utf-8")
    assert "ForupAlertStrip" in alert_js
    assert "classifyError" in alert_js
    composed_js = compose_app_js("console.log('app');").decode("utf-8")
    assert "ForupAlertStrip" in composed_js
    assert "console.log('app');" in composed_js

    fav = favicon_svg_bytes().decode("utf-8")
    assert "<svg" in fav
    assert "#38bdf8" in fav


def test_query_params_and_error_json() -> None:
    params = parse_query_params("symbol=AAPL&limit=10&empty=")
    assert first_query_param(params, "symbol") == "AAPL"
    assert first_query_param(params, "limit") == "10"
    assert first_query_param(params, "missing", "default") == "default"

    h = _DummyHandler()
    send_error_json(h, HTTPStatus.BAD_REQUEST, "bad input", field="limit")
    assert h.status == 400
    assert h.headers["X-Content-Type-Options"] == "nosniff"
    assert json.loads(h.wfile.getvalue().decode("utf-8")) == {
        "error": "bad input",
        "field": "limit",
    }


def test_serve_static_file_blocks_path_traversal(tmp_path: Path) -> None:
    static = tmp_path / "static"
    static.mkdir()
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")
    asset = static / "app.js"
    asset.write_text("console.log('ok');", encoding="utf-8")

    h_ok = _DummyHandler()
    assert serve_static_file(h_ok, static, "app.js") is True
    assert h_ok.status == 200
    assert h_ok.headers["Content-Type"] == "application/javascript; charset=utf-8"
    assert b"ok" in h_ok.wfile.getvalue()

    h_bad = _DummyHandler()
    assert serve_static_file(h_bad, static, "../secret.txt") is False
    assert h_bad.status is None

    h_missing = _DummyHandler()
    assert serve_static_file(h_missing, static, "nope.js") is False
    assert h_missing.status is None


def test_head_omits_body_and_method_not_allowed() -> None:
    from forup_web.server import method_not_allowed, send_json

    h_head = _DummyHandler()
    h_head.command = "HEAD"
    send_json(h_head, HTTPStatus.OK, {"ok": True})
    assert h_head.status == 200
    assert int(h_head.headers["Content-Length"]) > 0
    assert h_head.wfile.getvalue() == b""

    h_405 = _DummyHandler()
    h_405.command = "PUT"
    method_not_allowed(h_405, "GET, HEAD, POST")
    assert h_405.status == 405
    assert h_405.headers["Allow"] == "GET, HEAD, POST"
    assert h_405.headers["X-Content-Type-Options"] == "nosniff"
    assert json.loads(h_405.wfile.getvalue().decode("utf-8")) == {"error": "Method not allowed"}


def test_serve_http_closes_server_even_when_on_shutdown_raises() -> None:
    import signal

    import pytest

    from forup_web.server import serve_http_with_graceful_shutdown

    class _FakeServer:
        def __init__(self) -> None:
            self.closed = False
            self.server_address = ("127.0.0.1", 0)

        def serve_forever(self) -> None:
            raise KeyboardInterrupt

        def shutdown(self) -> None:
            pass

        def server_close(self) -> None:
            self.closed = True

    srv = _FakeServer()
    prev_handler = signal.getsignal(signal.SIGTERM)

    def _boom() -> None:
        raise RuntimeError("shutdown boom")

    with pytest.raises(RuntimeError, match="shutdown boom"):
        serve_http_with_graceful_shutdown(srv, on_shutdown=_boom)  # type: ignore[arg-type]

    assert srv.closed is True
    assert signal.getsignal(signal.SIGTERM) == prev_handler
