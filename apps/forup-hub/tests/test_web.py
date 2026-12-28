"""Unit tests for the `forup-hub` app index HTTP server."""

from __future__ import annotations

import html
import http.client
import json
import re
import threading
from pathlib import Path

import pytest

from forup_hub.web import create_server, load_apps, render_index_html


@pytest.fixture
def live_server():
    server = create_server(host="127.0.0.1", port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    try:
        yield host, port
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def _request(
    host: str, port: int, method: str, path: str
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection(host, port, timeout=5)
    try:
        conn.request(method, path)
        resp = conn.getresponse()
        body = resp.read()
        headers = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, headers, body
    finally:
        conn.close()


def test_load_apps_returns_deployed_web_apps() -> None:
    apps = load_apps()
    assert [a["name"] for a in apps] == [
        "Backtest Engine",
        "Refdata",
        "Massive Ingest",
        "Price Ladder Viewer",
        "Price Chart",
    ]
    assert [a["url"] for a in apps] == [
        "https://forup-be.cloud.run",
        "https://forup-r.cloud.run",
        "https://forup-mi.cloud.run",
        "https://forup-plv.cloud.run",
        "https://forup-pc.cloud.run",
    ]
    assert all(a["description"] for a in apps)


def test_load_apps_rejects_invalid_url(tmp_path: Path) -> None:
    bad = tmp_path / "apps.json"
    bad.write_text(
        json.dumps([{"name": "Bad", "url": "javascript:alert(1)", "description": "bad"}]),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="http:// or https://"):
        load_apps(bad)


def test_render_index_html_escapes_special_characters() -> None:
    html_out = render_index_html(
        [
            {
                "name": "A & <B>",
                "url": 'https://example.cloud.run/?a=1&b="2"',
                "description": "Desc <script>alert(1)</script>",
            }
        ]
    )
    assert "A &amp; &lt;B&gt;" in html_out
    assert 'href="https://example.cloud.run/?a=1&amp;b=&quot;2&quot;"' in html_out
    assert "<script>" not in html_out
    assert "Desc &lt;script&gt;alert(1)&lt;/script&gt;" in html_out


def test_index_serves_two_columns_and_clickable_links(live_server) -> None:
    host, port = live_server
    status, headers, body = _request(host, port, "GET", "/")
    assert status == 200
    assert headers["content-type"].startswith("text/html")

    text = body.decode("utf-8")
    assert '<link rel="icon" type="image/svg+xml" href="/favicon.svg" />' in text
    th_matches = re.findall(r"<th[^>]*>(.*?)</th>", text)
    assert th_matches == ["APP", "DESCRIPTION"]

    for app in load_apps():
        assert (
            f'<a class="app-link" href="{html.escape(app["url"], quote=True)}">'
            f'{html.escape(app["name"])}</a>' in text
        )
        assert html.escape(app["description"]) in text


def test_assets_and_api_endpoints(live_server) -> None:
    host, port = live_server

    status, headers, body = _request(host, port, "GET", "/favicon.svg")
    assert status == 200
    assert headers["content-type"].startswith("image/svg+xml")
    assert b"<svg" in body
    assert b"#38bdf8" in body

    status, headers, body = _request(host, port, "GET", "/assets/app.css")
    assert status == 200
    assert headers["content-type"].startswith("text/css")
    assert b"--bg-root: #070a0f" in body

    status, headers, body = _request(host, port, "GET", "/assets/app.js")
    assert status == 200
    assert "javascript" in headers["content-type"]
    assert b"data-href" in body

    status, headers, body = _request(host, port, "GET", "/api/apps")
    assert status == 200
    assert headers["content-type"].startswith("application/json")
    data = json.loads(body)
    assert len(data["apps"]) == 5

    status, headers, body = _request(host, port, "GET", "/api/health")
    assert status == 200
    assert headers["content-type"].startswith("application/json")
    health = json.loads(body)
    assert health == {"ok": True, "status": "ok", "service": "forup-hub", "app_count": 5}


def test_head_404_and_405(live_server) -> None:
    host, port = live_server

    status, _, body = _request(host, port, "HEAD", "/")
    assert status == 200
    assert body == b""

    status, _, body = _request(host, port, "GET", "/nope")
    assert status == 404
    assert "error" in json.loads(body)

    status, _, body = _request(host, port, "POST", "/")
    assert status == 405
    assert "error" in json.loads(body)
