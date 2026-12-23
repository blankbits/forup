"""End-to-end tests for RunManager, CLI runs lifecycle, and stdlib HTTP Web UX."""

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
    UniverseConfig,
)
from massive_ingest.runs import (
    BackendStatus,
    LaunchResult,
    RunManager,
    RunShardTracker,
    RunSpec,
)
from massive_ingest.storage import LocalStorage
from massive_ingest.web import create_server

from .test_universe import write_test_refdata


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
            symbols=("aapl", "msft"),
            dates=("2026-12-18", "2026-12-22"),
            tasks=2,
            workers=1,
        )
    )
    run_id = started["run_id"]
    assert started["status"] == "running"
    assert started["generation"] == 1
    assert started["spec"]["symbols"] == ["AAPL", "MSFT"]
    assert "us_stocks_sip/quotes_v1" in started["cli_command"]
    assert len(backend.launches) == 1

    # Simulate shard reporting heartbeat.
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

    # Pause sets cooperative control flag.
    paused_req = mgr.pause_run(run_id)
    assert paused_req["status"] == "pausing"
    assert tracker.check_control() == "pause"

    # Simulate both shards finishing in paused state.
    tracker.finish(status="paused")
    t1 = RunShardTracker(storage, run_id, shard_index=1, shard_count=2, generation=1)
    t1.finish(status="paused")
    reconciled = mgr.get_run(run_id, reconcile=True)
    assert reconciled["status"] == "paused"
    assert reconciled["summary"]["ingested"] == 1
    assert reconciled["summary"]["rows"] == 100

    # Resume bumps generation and relaunches.
    resumed = mgr.resume_run(run_id)
    assert resumed["generation"] == 2
    assert resumed["status"] == "running"
    assert len(backend.launches) == 2

    # Delete cancels active execution and removes metadata.
    deleted = mgr.delete_run(run_id)
    assert deleted["deleted"] is True
    assert len(backend.cancelled) == 1
    assert mgr.list_runs() == []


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


@pytest.fixture()
def web_env(tmp_path: Path):
    lake_dir = tmp_path / "lake"
    refdata_dir = write_test_refdata(tmp_path / "refdata")
    cfg_path = tmp_path / "pipeline.yaml"
    cfg_path.write_text(
        (
            f"storage:\n  root_uri: \"{lake_dir}\"\n  keep_bronze: false\n"
            f"universe:\n  refdata_uri: \"{refdata_dir}\"\n  names: [SP500]\n"
            f"run_control:\n  backend: \"local\"\n"
        ),
        encoding="utf-8",
    )
    config = PipelineConfig(
        storage=StorageConfig(root_uri=str(lake_dir), keep_bronze=False),
        universe=UniverseConfig(refdata_uri=str(refdata_dir), names=["SP500"]),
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


def test_web_static_meta_and_cli_backed_run_endpoints(web_env: str) -> None:
    base_url = web_env

    status, headers, body = _http_req(f"{base_url}/")
    assert status == 200
    assert "text/html" in headers["content-type"]
    assert b"MASSIVE INGEST" in body
    assert b"new-run-modal" in body

    status, headers, body = _http_req(f"{base_url}/assets/app.css")
    assert status == 200
    assert "text/css" in headers["content-type"]
    assert b"--bg-root" in body

    status, headers, body = _http_req(f"{base_url}/assets/app.js")
    assert status == 200
    assert "javascript" in headers["content-type"]

    # Path traversal blocked.
    status, _headers, _body = _http_req(f"{base_url}/assets/../web.py")
    assert status == 404

    # Health & metadata include raw trades + quotes and SP500 universe.
    status, _headers, body = _http_req(f"{base_url}/api/health")
    assert status == 200
    health = json.loads(body)
    assert health["ok"] is True
    assert health["backend"] == "local"

    status, _headers, body = _http_req(f"{base_url}/api/meta")
    assert status == 200
    meta = json.loads(body)
    ds_ids = [d["id"] for d in meta["datasets"]]
    assert "us_stocks_sip/trades_v1" in ds_ids
    assert "us_stocks_sip/quotes_v1" in ds_ids
    assert any(u["universe_id"] == "SP500" for u in meta["universes"])

    # Invalid start request returns 400 from CLI stderr.
    status, _headers, body = _http_req(
        f"{base_url}/api/runs",
        method="POST",
        payload={"symbols": ["AAPL"], "datasets": ["us_stocks_sip/trades_v1"]},
    )
    assert status == 400
    assert "error" in json.loads(body)

    # Start -> pause -> delete run via CLI-backed HTTP routes.
    status, _headers, body = _http_req(
        f"{base_url}/api/runs",
        method="POST",
        payload={
            "name": "Web dry run",
            "symbols": ["AAPL", "MSFT"],
            "dates": ["2026-12-22"],
            "datasets": ["us_stocks_sip/trades_v1", "us_stocks_sip/quotes_v1"],
            "dry_run": True,
        },
    )
    assert status == 201
    created = json.loads(body)
    run_id = created["run_id"]
    assert created["spec"]["datasets"] == ["us_stocks_sip/trades_v1", "us_stocks_sip/quotes_v1"]

    status, _headers, body = _http_req(f"{base_url}/api/runs")
    assert status == 200
    assert any(r["run_id"] == run_id for r in json.loads(body)["runs"])

    # Delete run (cancels local process if still active and removes metadata).
    status, _headers, body = _http_req(f"{base_url}/api/runs/{run_id}", method="DELETE")
    assert status == 200
    assert json.loads(body)["deleted"] is True

    status, _headers, _body = _http_req(f"{base_url}/api/runs/{run_id}")
    assert status == 404
