"""End-to-end tests for RunManager, CLI runs lifecycle, Ingested browser, and skip estimator."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from massive_ingest.config import (
    ParquetConfig,
    PipelineConfig,
    RunControlConfig,
    StorageConfig,
    SyncConfig,
)
from massive_ingest.datasets import get_dataset_spec
from massive_ingest.manifest import DatasetManifest, ManifestEntry
from massive_ingest.runs import (
    BackendStatus,
    LaunchResult,
    RunManager,
    RunShardTracker,
    RunSpec,
)
from massive_ingest.storage import LocalStorage
from massive_ingest.web import create_server


class _FakeBackend:
    name = "fake"

    def __init__(self) -> None:
        self.launches: list[tuple[list[str], int, str]] = []
        self.cancelled: list[str] = []

    def launch(self, cli_args: list[str], *, tasks: int, run_id: str) -> LaunchResult:
        self.launches.append((cli_args, tasks, run_id))
        exec_name = f"projects/test/executions/{run_id}-g{len(self.launches)}"
        return LaunchResult(execution_name=exec_name)

    def get_status(self, *, execution_name: str | None, pid: int | None) -> BackendStatus:
        del execution_name, pid
        return BackendStatus(state="running")

    def cancel(self, *, execution_name: str | None, pid: int | None) -> None:
        if execution_name:
            self.cancelled.append(execution_name)


def test_run_manager_lifecycle_start_pause_resume_delete(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path / "lake")
    backend = _FakeBackend()
    mgr = RunManager(storage=storage, backend=backend)

    started = mgr.start_run(
        RunSpec(
            name="Trades + Quotes test",
            datasets=("us_stocks_sip/trades_v1", "us_stocks_sip/quotes_v1"),
            dates=("2026-12-18", "2026-12-22"),
            tasks=2,
            workers=1,
        )
    )
    run_id = started["run_id"]
    assert started["status"] == "running"
    assert started["generation"] == 1
    assert "us_stocks_sip/quotes_v1" in started["cli_command"]
    assert "--symbols" not in started["cli_command"]
    assert "--universes" not in started["cli_command"]
    assert len(backend.launches) == 1

    tracker = RunShardTracker(storage, run_id, shard_index=0, shard_count=2, generation=1)
    tracker.set_plan(discovered=4, pending_total=4, planned=2, skipped=0)
    tracker.record_ingested(
        dataset="us_stocks_sip/trades_v1",
        trading_date="2026-12-18",
        reason="new",
        rows=100,
        silver_bytes=2048,
    )
    assert tracker.check_control() == "run"

    paused_req = mgr.pause_run(run_id)
    assert paused_req["status"] == "pausing"
    assert tracker.check_control() == "pause"

    tracker.finish(status="paused")
    t1 = RunShardTracker(storage, run_id, shard_index=1, shard_count=2, generation=1)
    t1.finish(status="paused")
    reconciled = mgr.get_run(run_id, reconcile=True)
    assert reconciled["status"] == "paused"
    assert reconciled["summary"]["ingested"] == 1
    assert reconciled["summary"]["rows"] == 100

    resumed = mgr.resume_run(run_id)
    assert resumed["generation"] == 2
    assert resumed["status"] == "running"
    assert len(backend.launches) == 2

    deleted = mgr.delete_run(run_id)
    assert deleted["deleted"] is True
    assert len(backend.cancelled) == 1
    assert mgr.list_runs() == []


def test_run_manager_clear_runs_preserves_data_and_active_runs(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path / "lake")
    _seed_ingested_file(
        storage,
        "us_stocks_sip/trades_v1",
        "2026-12-18",
        distinct_tickers=10500,
        row_count=10,
        ingested_at_utc="2026-12-23T15:00:00+00:00",
    )
    backend = _FakeBackend()
    mgr = RunManager(storage=storage, backend=backend)

    active = mgr.start_run(
        RunSpec(
            name="Active run",
            datasets=("us_stocks_sip/trades_v1",),
            dates=("2026-12-18",),
        )
    )
    finished = mgr.start_run(
        RunSpec(
            name="Finished run",
            datasets=("us_stocks_sip/trades_v1",),
            dates=("2026-12-18",),
        )
    )
    # Mark second run completed.
    rec_path = f"_meta/_runs/{finished['run_id']}/run.json"
    rec = json.loads(storage.read_text(rec_path) or "{}")
    rec["status"] = "completed"
    storage.write_text(rec_path, json.dumps(rec))

    # Default clear removes finished runs and leaves active runs intact.
    res_partial = mgr.clear_runs(include_active=False)
    assert res_partial["cleared"] == 1
    assert res_partial["deleted_run_ids"] == [finished["run_id"]]
    assert res_partial["skipped_active"] == [active["run_id"]]
    assert len(mgr.list_runs(reconcile=False)) == 1
    assert len(backend.cancelled) == 0

    # include_active=True cancels and clears active run too, never touching Silver Parquet.
    res_all = mgr.clear_runs(include_active=True)
    assert res_all["cleared"] == 1
    assert res_all["deleted_run_ids"] == [active["run_id"]]
    assert len(backend.cancelled) == 1
    assert mgr.list_runs(reconcile=False) == []
    assert storage.exists(
        "silver/us_stocks_sip/trades_v1/year=2026/month=12/date=2026-12-18/data.parquet"
    )


def _http_req(
    url: str,
    *,
    method: str = "GET",
    payload: dict | None = None,
) -> tuple[int, dict[str, str], bytes]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()


def _seed_ingested_file(
    storage: LocalStorage,
    dataset: str,
    trading_date: str,
    *,
    distinct_tickers: int,
    row_count: int,
    ingested_at_utc: str,
    full_market: bool = True,
) -> None:
    y, m, _d = trading_date.split("-")
    rel = f"silver/{dataset}/year={y}/month={m}/date={trading_date}/data.parquet"
    payload = b"PAR1sampledataPAR1"
    target = Path(storage.uri_for(rel))
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload)

    manifest = DatasetManifest.load(dataset, storage)
    manifest.save_entry(
        ManifestEntry(
            trading_date=trading_date,
            dataset=dataset,
            source_key=f"{dataset}/{y}/{m}/{trading_date}.csv.gz",
            source_etag=f"etag-{dataset}-{trading_date}",
            source_size_bytes=len(payload) * 4,
            source_last_modified=ingested_at_utc,
            bronze_uri=None,
            silver_uri=storage.uri_for(rel),
            silver_size_bytes=len(payload),
            row_count=row_count,
            distinct_tickers=distinct_tickers,
            schema_version=get_dataset_spec(dataset).schema_version,
            ingested_at_utc=ingested_at_utc,
            full_market=full_market,
        )
    )


@pytest.fixture()
def web_env(tmp_path: Path):
    lake_dir = tmp_path / "lake"
    storage = LocalStorage(lake_dir)
    cfg_path = tmp_path / "pipeline.yaml"
    cfg_path.write_text(
        (
            f'storage:\n  root_uri: "{lake_dir}"\n  keep_bronze: false\n'
            f'run_control:\n  backend: "local"\n'
        ),
        encoding="utf-8",
    )

    # Seed two full-market trades files and one legacy filtered quotes file.
    _seed_ingested_file(
        storage,
        "us_stocks_sip/trades_v1",
        "2026-12-18",
        distinct_tickers=10200,
        row_count=100,
        ingested_at_utc="2026-12-23T15:00:00+00:00",
        full_market=True,
    )
    _seed_ingested_file(
        storage,
        "us_stocks_sip/trades_v1",
        "2026-12-21",
        distinct_tickers=10300,
        row_count=120,
        ingested_at_utc="2026-12-23T15:05:00+00:00",
        full_market=True,
    )
    _seed_ingested_file(
        storage,
        "us_stocks_sip/quotes_v1",
        "2026-12-21",
        distinct_tickers=2,
        row_count=500,
        ingested_at_utc="2026-12-23T15:10:00+00:00",
        full_market=False,
    )

    config = PipelineConfig(
        storage=StorageConfig(root_uri=str(lake_dir), keep_bronze=False),
        sync=SyncConfig(),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
        run_control=RunControlConfig(backend="local"),
    )
    server = create_server(
        config,
        host="127.0.0.1",
        port=0,
        config_path=cfg_path,
        backend_override="local",
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    try:
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_web_ux_full_market_ingested_browser_and_estimator(web_env: str) -> None:
    base_url = web_env

    # 1. Verify simplified full-market UI (no refresh, no universe/symbol selectors).
    status, headers, body = _http_req(f"{base_url}/")
    assert status == 200
    assert "text/html" in headers["content-type"]
    assert headers["cache-control"] == "no-store"
    assert b"MASSIVE INGEST" in body
    assert b"live-dot" not in body
    assert b"btn-auto-refresh" not in body
    assert b"LIVE 2s" not in body
    assert b"telemetry-strip" not in body
    assert b"btn-refresh" not in body
    assert b">Refresh<" not in body
    assert b"universe-chips" not in body
    assert b"run-symbols" not in body
    assert b"ingested-symbol-input" not in body
    assert b"btn-tree-root" not in body
    assert b"btn-clear-history" in body
    assert b'data-view="ingested"' in body
    assert b"ingested-view" in body
    assert b"skip-estimate-box" in body

    status, headers, body = _http_req(f"{base_url}/assets/app.css")
    assert status == 200
    assert "text/css" in headers["content-type"]
    assert headers["cache-control"] == "no-store"
    assert b"--bg-root" in body

    status, headers, body = _http_req(f"{base_url}/assets/app.js")
    assert status == 200
    assert "javascript" in headers["content-type"]
    assert headers["cache-control"] == "no-store"
    assert b"POLL_ACTIVE_MS" in body
    assert b"POLL_IDLE_MS" in body
    assert b"IDLE_SLEEP_AFTER_MS" in body
    assert b"visibilitychange" in body

    # Path traversal blocked.
    status, _headers, _body = _http_req(f"{base_url}/assets/../web.py")
    assert status == 404

    # 2. Ingested browser returns mirrored storage tree, ingested_at_utc, and full_market flag.
    status, _headers, body = _http_req(f"{base_url}/api/ingested")
    assert status == 200
    ing = json.loads(body)
    assert ing["total_files"] == 3
    assert ing["tree"]["name"] == "silver"
    assert ing["tree"]["children"][0]["name"] == "us_stocks_sip"
    assert ing["files"][0]["ingested_at_utc"]
    by_key = {(f["dataset"], f["trading_date"]): f for f in ing["files"]}
    assert by_key[("us_stocks_sip/trades_v1", "2026-12-21")]["full_market"] is True
    assert by_key[("us_stocks_sip/quotes_v1", "2026-12-21")]["full_market"] is False

    # Removed endpoint returns 404.
    status, _headers, _body = _http_req(
        f"{base_url}/api/ingested/symbols?dataset=us_stocks_sip/trades_v1&date=2026-12-18"
    )
    assert status == 404

    # 3. Dynamic skip-fraction estimator flags legacy filtered file for upgrade.
    status, _headers, body = _http_req(
        f"{base_url}/api/runs/estimate",
        method="POST",
        payload={
            "dates": ["2026-12-18", "2026-12-21"],
            "datasets": ["us_stocks_sip/trades_v1", "us_stocks_sip/quotes_v1"],
        },
    )
    assert status == 200
    est = json.loads(body)
    assert est["total_files"] == 4
    assert est["skipped_files"] == 2
    assert est["to_ingest_files"] == 2
    assert est["legacy_upgrade_files"] == 1
    assert est["skip_percent"] == 50.0

    # Force mode yields 0% skipped.
    status, _headers, body = _http_req(
        f"{base_url}/api/runs/estimate",
        method="POST",
        payload={
            "dates": ["2026-12-18", "2026-12-21"],
            "datasets": ["us_stocks_sip/trades_v1", "us_stocks_sip/quotes_v1"],
            "force": True,
        },
    )
    assert status == 200
    assert json.loads(body)["skipped_files"] == 0

    # 4. Health & CLI-backed run start/clear lifecycle (Parquet files stay intact).
    status, _headers, body = _http_req(f"{base_url}/api/health")
    assert status == 200
    assert json.loads(body)["ok"] is True

    for idx in range(2):
        status, _headers, body = _http_req(
            f"{base_url}/api/runs",
            method="POST",
            payload={
                "name": f"Web dry run {idx}",
                "dates": ["2026-12-22"],
                "datasets": ["us_stocks_sip/trades_v1", "us_stocks_sip/quotes_v1"],
                "dry_run": True,
            },
        )
        assert status == 201

    status, _headers, body = _http_req(f"{base_url}/api/runs?include_active=1", method="DELETE")
    assert status == 200
    assert json.loads(body)["cleared"] == 2

    status, _headers, body = _http_req(f"{base_url}/api/runs")
    assert status == 200
    assert json.loads(body)["runs"] == []

    status, _headers, body = _http_req(f"{base_url}/api/ingested?refresh=1")
    assert status == 200
    assert json.loads(body)["total_files"] == 3
