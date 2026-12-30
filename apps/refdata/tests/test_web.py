"""Integration tests for the stdlib HTTP web viewer and JSON/TSV API."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import duckdb
import pytest

from refdata import RefdataClient, build_refdata, create_server

SEEDS_ROOT = Path(__file__).resolve().parents[1] / "seeds"


def _add_synthetic_splits(refdata_dir: Path) -> None:
    splits_path = refdata_dir / "silver" / "splits.parquet"
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE splits (
            split_id VARCHAR,
            composite_figi VARCHAR,
            ticker VARCHAR,
            execution_date DATE,
            split_from DOUBLE,
            split_to DOUBLE,
            split_ratio DOUBLE,
            price_factor DOUBLE,
            volume_factor DOUBLE,
            adjustment_type VARCHAR,
            vendor_historical_adjustment_factor DOUBLE,
            figi_resolution_source VARCHAR,
            validation_status VARCHAR,
            observed_price_jump_ratio DOUBLE,
            source VARCHAR
        );
        INSERT INTO splits VALUES
            (
                's1', 'BBG000B9XRY4', 'AAPL', DATE '2020-08-31',
                1.0, 4.0, 4.0, 0.25, 4.0, 'forward_split',
                0.25, 'universe_memberships', 'verified', 0.251, 'massive'
            ),
            (
                's2', 'BBG000B9XRY4', 'AAPL', DATE '2014-06-09',
                1.0, 7.0, 7.0, 0.142857142857, 7.0, 'forward_split',
                0.142857142857, 'universe_memberships_ticker', 'unverified_no_bars', NULL, 'massive'
            ),
            (
                's3', NULL, 'XYZQ', DATE '2023-05-01',
                10.0, 1.0, 0.1, 10.0, 0.1, 'reverse_split',
                10.0, 'unresolved', 'out_of_scope', NULL, 'massive'
            );
        """
    )
    con.execute(f"COPY splits TO '{splits_path}' (FORMAT PARQUET)")
    con.close()

    manifest_path = refdata_dir / "_meta" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["tables"]["splits"] = "silver/splits.parquet"
    manifest["splits"] = {
        "schema_version": 1,
        "synced_at_utc": "2026-12-25T00:00:00+00:00",
        "bronze_uri": "/local/secret/splits.json",
        "bronze_sha256": "abc123",
        "row_count": 3,
        "figi_resolved_rows": 2,
        "in_scope_rows": 1,
        "min_execution_date": "2014-06-09",
        "max_execution_date": "2023-05-01",
        "validation": {
            "ok": True,
            "universe_id": "SP500",
            "bar_start_date": "2020-01-01",
            "bar_end_date": "2025-12-31",
            "splits_checked": 1,
            "verified_count": 1,
            "verified_small_ratio_count": 0,
            "mismatch_count": 0,
            "unexplained_jump_count": 0,
        },
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")


@pytest.fixture()
def web_server(tmp_path: Path):
    refdata_dir = tmp_path / "refdata"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)
    _add_synthetic_splits(refdata_dir)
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


@pytest.fixture()
def web_server_no_splits(tmp_path: Path):
    refdata_dir = tmp_path / "refdata_no_splits"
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
    assert b"REFDATA" in body
    assert b'href="/favicon.svg"' in body
    assert b'data-view="universes"' in body
    assert b'data-view="splits"' in body
    assert b'data-view="changes"' in body
    assert b'id="changes-view"' in body
    assert b'id="universe-select"' in body
    assert b'id="date-input"' in body
    assert b"brand-dot" not in body
    assert b"table-footer" not in body
    assert b"footer-status" not in body
    assert b"DEFINED UNIVERSES" not in body
    assert b"telemetry-strip" not in body
    assert b"forup-alert-strip" in body
    assert b"massive" not in body.lower()

    status, headers, body = _http_get(f"{base_url}/favicon.svg")
    assert status == 200
    assert "image/svg+xml" in headers["content-type"]
    assert b"<svg" in body

    status, headers, body = _http_get(f"{base_url}/assets/app.css")
    assert status == 200
    assert "text/css" in headers["content-type"]
    assert b"--bg-root" in body

    from forup_web import alert_strip_js_bytes

    shared_js = alert_strip_js_bytes()
    status, headers, body = _http_get(f"{base_url}/assets/app.js")
    assert status == 200
    assert "javascript" in headers["content-type"]
    assert b"/api/splits" in body
    assert b"ForupAlertStrip" in body
    assert body.startswith(shared_js)
    app_only_js = body.removeprefix(shared_js)
    assert b"massive" not in app_only_js.lower()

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
    assert health["has_splits"] is True
    assert health["storage_backend"] == "local"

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

    assert payload["splits"]["available"] is True
    assert payload["splits"]["row_count"] == 3
    assert "bronze_uri" not in payload["splits"]


def test_members_validation_and_defaults(web_server: tuple[str, Path]) -> None:
    base_url, _refdata = web_server

    status, _headers, body = _http_get(f"{base_url}/api/universes/SP500/members?date=2020-01-01")
    assert status == 200
    data = json.loads(body)
    assert data["count"] == 505
    assert data["as_of_date"] == "2020-01-01"
    assert len(data["rows"]) == 505
    assert "symbol" in data["rows"][0]
    assert "composite_figi" in data["rows"][0]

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
    meta = RefdataClient(refdata_dir)
    expected = str(meta.export_universe_tsv("SP500", "2020-01-01")).encode("utf-8")

    status, headers, body = _http_get(f"{base_url}/api/universes/SP500/export.tsv?date=2020-01-01")
    assert status == 200
    assert headers["content-type"] == "text/tab-separated-values; charset=utf-8"
    assert 'filename="sp500_2020-01-01.tsv"' in headers["content-disposition"]
    assert body == expected


def test_symbol_history_and_pit_splits_summary(web_server: tuple[str, Path]) -> None:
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
    assert data["splits"] == []

    # AAPL with as_of before 2020 split excludes future split from PIT factor.
    status, _headers, body = _http_get(
        f"{base_url}/api/universes/SP500/history?symbol=AAPL&as_of=2020-01-01"
    )
    assert status == 200
    aapl = json.loads(body)
    assert len(aapl["splits"]) == 2
    pit = aapl["pit_summary"]
    assert pit["applied_count"] == 1
    assert pit["future_count"] == 1
    assert pit["cumulative_volume_factor"] == pytest.approx(7.0)

    status, _headers, _body = _http_get(f"{base_url}/api/universes/SP500/history")
    assert status == 400


def test_splits_endpoints_and_export(web_server: tuple[str, Path]) -> None:
    base_url, refdata_dir = web_server
    meta = RefdataClient(refdata_dir)

    status, _headers, body = _http_get(f"{base_url}/api/splits?scope=SP500")
    assert status == 200
    data = json.loads(body)
    assert data["available"] is True
    assert data["total_matched"] == 1
    assert data["rows"][0]["ticker"] == "AAPL"
    assert data["rows"][0]["execution_date"] == "2020-08-31"

    status, _headers, body = _http_get(f"{base_url}/api/splits?scope=ALL&limit=1&offset=0")
    assert status == 200
    paged = json.loads(body)
    assert paged["total_matched"] == 3
    assert paged["returned"] == 1
    assert paged["truncated"] is True

    expected_tsv = meta.export_splits_tsv(universe_id="SP500").encode("utf-8")
    status, headers, body = _http_get(f"{base_url}/api/splits/export.tsv?scope=SP500")
    assert status == 200
    assert headers["content-type"] == "text/tab-separated-values; charset=utf-8"
    assert 'filename="splits_sp500.tsv"' in headers["content-disposition"]
    assert body == expected_tsv

    status, _headers, body = _http_get(
        f"{base_url}/api/splits/instrument?composite_figi=BBG000B9XRY4&ticker=AAPL"
    )
    assert status == 200
    inst = json.loads(body)
    assert len(inst["intervals"]) == 1
    assert len(inst["splits"]) == 2

    status, _headers, _body = _http_get(f"{base_url}/api/splits?scope=UNKNOWN")
    assert status == 404


def test_graceful_behavior_without_splits_table(web_server_no_splits: tuple[str, Path]) -> None:
    base_url, _refdata = web_server_no_splits

    status, _headers, body = _http_get(f"{base_url}/api/health")
    assert status == 200
    assert json.loads(body)["has_splits"] is False

    status, _headers, body = _http_get(f"{base_url}/api/splits?scope=ALL")
    assert status == 200
    data = json.loads(body)
    assert data["available"] is False
    assert data["rows"] == []

    status, _headers, _body = _http_get(f"{base_url}/api/splits/export.tsv?scope=ALL")
    assert status == 404


def test_changes_endpoints_and_export(web_server: tuple[str, Path]) -> None:
    base_url, refdata_dir = web_server
    meta = RefdataClient(refdata_dir)

    status, _headers, body = _http_get(f"{base_url}/api/universes/SP500/changes")
    assert status == 200
    data = json.loads(body)
    assert data["universe_id"] == "SP500"
    assert data["counts"] == {"ADDED": 244, "REMOVED": 245, "RENAMED": 37}
    assert data["count"] == 526

    status, _headers, body = _http_get(
        f"{base_url}/api/universes/SP500/changes?action=RENAMED"
    )
    assert status == 200
    renames = json.loads(body)
    assert renames["count"] == 37
    assert all(r["action"] == "RENAMED" for r in renames["rows"])

    expected_tsv = meta.export_universe_changes_tsv("SP500", action="RENAMED").encode("utf-8")
    status, headers, body = _http_get(
        f"{base_url}/api/universes/SP500/changes.tsv?action=RENAMED"
    )
    assert status == 200
    assert headers["content-type"] == "text/tab-separated-values; charset=utf-8"
    assert 'filename="sp500_changes.tsv"' in headers["content-disposition"]
    assert body == expected_tsv

    status, _headers, _body = _http_get(
        f"{base_url}/api/universes/SP500/changes?action=INVALID"
    )
    assert status == 400

    status, _headers, _body = _http_get(f"{base_url}/api/universes/UNKNOWN/changes")
    assert status == 404


def test_cli_storage_uri_lake_root_semantics(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from refdata.cli import main

    lake_root = tmp_path / "lake"
    refdata_dir = lake_root / "refdata"
    rc = main(["build", "--storage-uri", str(lake_root), "--seeds-dir", str(SEEDS_ROOT)])
    assert rc == 0
    assert (refdata_dir / "silver" / "universe_memberships.parquet").is_file()
    out = capsys.readouterr().out
    assert str(refdata_dir) in out

    # Rejects passing the domain subfolder directly as --storage-uri.
    rc = main(["status", "--storage-uri", str(refdata_dir)])
    assert rc == 1
    assert "lake root" in capsys.readouterr().err

    # Explicit --refdata-uri overrides directly even when pointing at the refdata subfolder.
    rc = main(["status", "--refdata-uri", str(refdata_dir)])
    assert rc == 0
    assert "SP500" in capsys.readouterr().out


def test_compute_pit_summary_excludes_mismatch() -> None:
    import datetime as dt

    from refdata.web import _compute_pit_summary

    splits = [
        {
            "execution_date": "2024-01-10",
            "price_factor": 0.5,
            "volume_factor": 2.0,
            "validation_status": "verified",
        },
        {
            "execution_date": "2024-02-10",
            "price_factor": 0.1,
            "volume_factor": 10.0,
            "validation_status": "mismatch",
        },
        {
            "execution_date": "2024-06-10",
            "price_factor": 0.25,
            "volume_factor": 4.0,
            "validation_status": "verified",
        },
    ]
    summary = _compute_pit_summary(splits, dt.date(2024, 3, 1))
    assert summary is not None
    assert summary["applied_count"] == 1
    assert summary["future_count"] == 1
    assert summary["excluded_mismatch_count"] == 1
    assert summary["cumulative_price_factor"] == pytest.approx(0.5)
    assert summary["cumulative_volume_factor"] == pytest.approx(2.0)


def test_canonical_keys_from_intervals_scopes_cik_by_ticker() -> None:
    from refdata.web import _canonical_keys_from_intervals

    keys = _canonical_keys_from_intervals(
        [
            {"symbol": "FOX", "composite_figi": None, "cik": "0001308161"},
            {"symbol": "FOXA", "composite_figi": None, "cik": "0001308161"},
            {"symbol": "AAPL", "composite_figi": "BBG000B9XRY4", "cik": "0000320193"},
            {"symbol": None, "composite_figi": None, "cik": "0009999999"},
        ]
    )
    assert keys == [
        "BBG000B9XRY4",
        "CIK:0000320193:AAPL",
        "CIK:0001308161:FOX",
        "CIK:0001308161:FOXA",
        "CIK:0009999999",
    ]

