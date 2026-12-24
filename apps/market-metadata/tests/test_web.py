"""Integration tests for the stdlib HTTP web viewer and JSON/TSV API."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from market_metadata import MarketMetadata, build_refdata, create_server

SEEDS_ROOT = Path(__file__).resolve().parents[1] / "seeds"


@pytest.fixture()
def web_server(tmp_path: Path):
    refdata_dir = tmp_path / "refdata"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)
    server = create_server(storage_uri=refdata_dir, host="127.0.0.1", port=0, auto_build=False)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    try:
        yield f"http://{host}:{port}", refdata_dir
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _http_get(url: str) -> tuple[int, dict[str, str], bytes]:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, headers, resp.read()
    except urllib.error.HTTPError as exc:
        headers = {k.lower(): v for k, v in exc.headers.items()}
        return exc.code, headers, exc.read()


def test_static_assets_and_path_traversal_guard(web_server: tuple[str, Path]) -> None:
    base_url, _refdata = web_server

    status, headers, body = _http_get(f"{base_url}/")
    assert status == 200
    assert "text/html" in headers["content-type"]
    assert b"MARKET METADATA" in body
    assert b'id="universe-select"' in body
    assert b'id="date-input"' in body
    assert b"brand-dot" not in body
    assert b"table-footer" not in body
    assert b"footer-status" not in body
    assert b"DEFINED UNIVERSES" not in body
    assert b"telemetry-strip" not in body

    status, headers, body = _http_get(f"{base_url}/assets/app.css")
    assert status == 200
    assert "text/css" in headers["content-type"]
    assert b"--bg-root" in body

    status, headers, body = _http_get(f"{base_url}/assets/app.js")
    assert status == 200
    assert "javascript" in headers["content-type"]
    assert b"/api/universes" in body

    status, _headers, _body = _http_get(f"{base_url}/assets/../__init__.py")
    assert status == 404

    status, _headers, _body = _http_get(f"{base_url}/assets/%2e%2e/__init__.py")
    assert status == 404


def test_health_and_universes_endpoints(web_server: tuple[str, Path]) -> None:
    base_url, _refdata = web_server

    status, headers, body = _http_get(f"{base_url}/api/health")
    assert status == 200
    assert "application/json" in headers["content-type"]
    health = json.loads(body)
    assert health["ok"] is True
    assert health["universe_count"] == 1

    status, _headers, body = _http_get(f"{base_url}/api/universes")
    assert status == 200
    payload = json.loads(body)
    assert len(payload["universes"]) == 1
    sp500 = payload["universes"][0]
    assert sp500["universe_id"] == "SP500"
    assert sp500["name"] == "S&P 500"
    assert sp500["coverage_start"] == "2015-12-29"
    assert sp500["coverage_end"] == "2026-12-22"
    assert sp500["active_count"] == 503
    assert "S&P 500" in sp500["description"]
    assert "massive" not in sp500["description"].lower()
    assert len(sp500["reference_sources"]) >= 1


def test_members_validation_and_defaults(web_server: tuple[str, Path]) -> None:
    base_url, _refdata = web_server

    status, _headers, body = _http_get(f"{base_url}/api/universes/SP500/members?date=2020-01-01")
    assert status == 200
    data = json.loads(body)
    assert data["count"] == 505
    assert data["as_of_date"] == "2020-01-01"
    assert len(data["rows"]) == 505
    assert "symbol" in data["rows"][0]
    assert "instrument_id" in data["rows"][0]

    # Omitted date defaults to coverage_end.
    status, _headers, body = _http_get(f"{base_url}/api/universes/sp500/members")
    assert status == 200
    latest = json.loads(body)
    assert latest["as_of_date"] == "2026-12-22"
    assert latest["count"] == 503

    # Out-of-coverage date returns 400 with bounds.
    status, _headers, body = _http_get(f"{base_url}/api/universes/SP500/members?date=2010-01-01")
    assert status == 400
    err = json.loads(body)
    assert err["coverage_start"] == "2015-12-29"
    assert err["coverage_end"] == "2026-12-22"

    # Unknown universe returns 404.
    status, _headers, _body = _http_get(f"{base_url}/api/universes/UNKNOWN/members")
    assert status == 404


def test_export_tsv_matches_python_api_exactly(web_server: tuple[str, Path]) -> None:
    base_url, refdata_dir = web_server
    meta = MarketMetadata(refdata_dir)
    expected = str(meta.export_universe_tsv("SP500", "2020-01-01")).encode("utf-8")

    status, headers, body = _http_get(f"{base_url}/api/universes/SP500/export.tsv?date=2020-01-01")
    assert status == 200
    assert headers["content-type"] == "text/tab-separated-values; charset=utf-8"
    assert 'filename="sp500_2020-01-01.tsv"' in headers["content-disposition"]
    assert body == expected


def test_symbol_history_endpoint(web_server: tuple[str, Path]) -> None:
    base_url, _refdata = web_server

    status, _headers, body = _http_get(f"{base_url}/api/universes/SP500/history?symbol=FISV")
    assert status == 200
    data = json.loads(body)
    assert data["universe_id"] == "SP500"
    assert data["symbol"] == "FISV"
    assert len(data["intervals"]) == 2
    assert data["intervals"][0]["valid_from"] == "2015-12-29"
    assert data["intervals"][0]["valid_to"] == "2023-06-07"
    assert data["intervals"][1]["valid_from"] == "2025-11-11"
    assert data["intervals"][1]["valid_to"] is None

    status, _headers, _body = _http_get(f"{base_url}/api/universes/SP500/history")
    assert status == 400
