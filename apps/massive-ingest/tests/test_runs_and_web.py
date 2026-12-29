"""End-to-end tests for RunManager, CLI runs lifecycle, Ingested browser, and skip estimator."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from forup_lake.storage import LocalStorage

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
    assert b'href="/favicon.svg"' in body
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
    assert b"Full US equities market" not in body
    assert b"CLI-driven" not in body
    assert b'data-filter="all"' not in body
    assert b"runs-subbar-meta" not in body
    assert b'id="footer-status"' not in body
    assert b'data-view="ingested"' in body
    assert b"ingested-view" in body
    assert b"skip-estimate-box" in body

    status, headers, body = _http_req(f"{base_url}/favicon.svg")
    assert status == 200
    assert "image/svg+xml" in headers["content-type"]
    assert b"<svg" in body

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
    assert b"URLSearchParams" in body
    assert b"replaceState" in body
    assert b"ing_sort" in body
    assert b"ing_dir" in body
    assert b"estimateRunRemainingSec" in body
    assert b"renderBatchEtaPill" in body

    status, _headers, body = _http_req(
        f"{base_url}/?sort=name&dir=asc&ing_sort=silver_size_bytes&ing_dir=desc"
    )
    assert status == 200
    assert b"batch-eta-pill" in body
    assert b"MASSIVE INGEST" in body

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


class _FakeRemoteFile:
    def __init__(self, dataset: str, trading_date, etag: str = "etag-1") -> None:
        self.dataset = dataset
        self.trading_date = trading_date
        self.key = f"{dataset}/{trading_date.isoformat()}.csv.gz"
        self.size_bytes = 100
        self.etag = etag
        self.last_modified = "2026-12-23T00:00:00+00:00"


class _FakeSource:
    def __init__(self, files_by_dataset: dict[str, list[_FakeRemoteFile]]) -> None:
        self._files = files_by_dataset

    def list_files(self, dataset: str, start_date, end_date):
        return [
            rf
            for rf in self._files.get(dataset, [])
            if start_date <= rf.trading_date <= end_date
        ]


def test_build_batch_plan_orders_bars_then_newest_first_ticks() -> None:
    import datetime as dt

    from massive_ingest.runs import build_batch_plan

    datasets = (
        "us_stocks_sip/day_aggs_v1",
        "us_stocks_sip/minute_aggs_v1",
        "us_stocks_sip/trades_v1",
        "us_stocks_sip/quotes_v1",
    )
    specs = build_batch_plan(dt.date(2024, 1, 1), dt.date(2025, 12, 31), datasets, tasks=20)
    # 2 yearly bars + 2 years * (2 trades + 4 quotes) = 14 slices
    assert len(specs) == 14
    assert specs[0].name == "2025 Bars (day + minute)"
    assert specs[0].workers == 2
    assert specs[1].name == "2024 Bars (day + minute)"
    assert specs[2].name == "2025 H1 Trades (lossless V2)"
    assert specs[3].name == "2025 H2 Trades (lossless V2)"
    assert specs[4].name == "2025 Q1 Quotes (1s NBBO)"
    assert specs[7].name == "2025 Q4 Quotes (1s NBBO)"
    assert specs[8].name == "2024 H1 Trades (lossless V2)"
    assert specs[-1].name == "2024 Q4 Quotes (1s NBBO)"

    clamped = build_batch_plan(
        dt.date(2025, 2, 15),
        dt.date(2025, 8, 10),
        ("us_stocks_sip/trades_v1", "us_stocks_sip/quotes_v1"),
        tasks=10,
    )
    assert clamped[0].start_date == "2025-02-15"
    assert clamped[0].end_date == "2025-06-30"
    assert clamped[1].start_date == "2025-07-01"
    assert clamped[1].end_date == "2025-08-10"
    assert clamped[2].name == "2025 Q1 Quotes (1s NBBO)"
    assert clamped[2].start_date == "2025-02-15"
    assert clamped[4].name == "2025 Q3 Quotes (1s NBBO)"
    assert clamped[4].end_date == "2025-08-10"


def test_run_manager_batch_skips_complete_attaches_active_and_resumes_failed(
    tmp_path: Path,
) -> None:
    import datetime as dt

    class _SequenceBackend:
        name = "seq"

        def __init__(
            self,
            states_by_launch: list[BackendStatus],
            *,
            running_polls: dict[int, int] | None = None,
        ) -> None:
            self.launches: list[tuple[list[str], int, str]] = []
            self._states = states_by_launch
            self._running_polls = dict(running_polls or {})
            self._status_by_exec: dict[str, tuple[int, BackendStatus]] = {}
            self.cancelled: list[str] = []

        def launch(self, cli_args: list[str], *, tasks: int, run_id: str) -> LaunchResult:
            idx = len(self.launches)
            self.launches.append((cli_args, tasks, run_id))
            exec_name = f"projects/test/executions/{run_id}-g{idx + 1}"
            state = (
                self._states[idx] if idx < len(self._states) else BackendStatus(state="succeeded")
            )
            self._status_by_exec[exec_name] = (idx, state)
            return LaunchResult(execution_name=exec_name)

        def get_status(self, *, execution_name: str | None, pid: int | None) -> BackendStatus:
            del pid
            entry = self._status_by_exec.get(execution_name or "")
            if entry is None:
                return BackendStatus(state="running")
            idx, state = entry
            rem = self._running_polls.get(idx, 0)
            if rem > 0:
                self._running_polls[idx] = rem - 1
                return BackendStatus(state="running")
            return state

        def cancel(self, *, execution_name: str | None, pid: int | None) -> None:
            if execution_name:
                self.cancelled.append(execution_name)

    storage = LocalStorage(tmp_path / "lake")
    _seed_ingested_file(
        storage,
        "us_stocks_sip/day_aggs_v1",
        "2025-01-02",
        distinct_tickers=100,
        row_count=100,
        ingested_at_utc="2026-12-23T15:00:00+00:00",
    )
    source = _FakeSource(
        {
            "us_stocks_sip/day_aggs_v1": [
                _FakeRemoteFile(
                    "us_stocks_sip/day_aggs_v1",
                    dt.date(2025, 1, 2),
                    etag="etag-us_stocks_sip/day_aggs_v1-2025-01-02",
                ),
            ],
            "us_stocks_sip/trades_v1": [
                _FakeRemoteFile("us_stocks_sip/trades_v1", dt.date(2025, 1, 2)),
                _FakeRemoteFile("us_stocks_sip/trades_v1", dt.date(2025, 7, 1)),
            ],
        }
    )

    # Launch sequence:
    # 1. Pre-existing active run for slice 2 (attaches, succeeds)
    # 2. Slice 3 fails once -> auto-resumes (launch #3) -> succeeds
    backend = _SequenceBackend(
        [
            BackendStatus(state="succeeded"),  # launch 0: pre-started active run
            BackendStatus(state="failed", error="transient"),  # launch 1: slice 3 g1
            BackendStatus(state="succeeded"),  # launch 2: slice 3 g2 (resume)
        ],
        running_polls={0: 2},
    )
    mgr = RunManager(storage=storage, backend=backend)

    # Pre-create an already-active run matching slice 2
    active = mgr.start_run(
        RunSpec(
            name="2025 H1 Trades",
            datasets=("us_stocks_sip/trades_v1",),
            start_date="2025-01-01",
            end_date="2025-06-30",
            tasks=1,
        )
    )
    assert len(backend.launches) == 1

    specs = [
        RunSpec(
            name="2025 day_aggs_v1",
            datasets=("us_stocks_sip/day_aggs_v1",),
            start_date="2025-01-01",
            end_date="2025-12-31",
            tasks=1,
        ),
        RunSpec(
            name="2025 H1 Trades",
            datasets=("us_stocks_sip/trades_v1",),
            start_date="2025-01-01",
            end_date="2025-06-30",
            tasks=1,
        ),
        RunSpec(
            name="2025 H2 Trades",
            datasets=("us_stocks_sip/trades_v1",),
            start_date="2025-07-01",
            end_date="2025-12-31",
            tasks=1,
        ),
    ]
    res = mgr.run_batch(specs, source=source, poll_seconds=0.0, max_resumes=2)
    assert res["status"] == "completed"
    assert res["skipped"] == ["2025 day_aggs_v1"]
    assert [c["run_id"] for c in res["completed"]][0] == active["run_id"]
    assert len(res["completed"]) == 2
    # Only slice 3 launched (+1 auto-resume); slice 1 skipped, slice 2 attached.
    assert len(backend.launches) == 3

    # Verify user pause stops queue cleanly without launching subsequent slices.
    pause_backend = _SequenceBackend([BackendStatus(state="running")])
    pause_mgr = RunManager(storage=LocalStorage(tmp_path / "lake2"), backend=pause_backend)
    paused_run = pause_mgr.start_run(
        RunSpec(
            name="Paused Slice",
            datasets=("us_stocks_sip/trades_v1",),
            start_date="2025-01-01",
            end_date="2025-06-30",
            tasks=1,
        )
    )
    pause_mgr.pause_run(paused_run["run_id"])
    t0 = RunShardTracker(
        LocalStorage(tmp_path / "lake2"),
        paused_run["run_id"],
        shard_index=0,
        shard_count=1,
        generation=1,
    )
    t0.finish(status="paused")
    # Reconcile to paused, then invoke batch with a second slice that must NOT launch.
    assert pause_mgr.get_run(paused_run["run_id"], reconcile=True)["status"] == "paused"
    # Mark active & paused right before poll by pausing during a fresh run_batch via thread.
    pause_backend2 = _SequenceBackend([BackendStatus(state="running")])
    mgr2 = RunManager(storage=LocalStorage(tmp_path / "lake3"), backend=pause_backend2)
    r2 = mgr2.start_run(
        RunSpec(
            name="Active Then Paused",
            datasets=("us_stocks_sip/trades_v1",),
            start_date="2025-01-01",
            end_date="2025-06-30",
            tasks=1,
        )
    )

    def _pause_soon() -> None:
        import time

        time.sleep(0.05)
        mgr2.pause_run(r2["run_id"])
        tr = RunShardTracker(
            LocalStorage(tmp_path / "lake3"),
            r2["run_id"],
            shard_index=0,
            shard_count=1,
            generation=1,
        )
        tr.finish(status="paused")

    thread = threading.Thread(target=_pause_soon, daemon=True)
    thread.start()
    p_res = mgr2.run_batch(
        [
            RunSpec(
                name="Active Then Paused",
                datasets=("us_stocks_sip/trades_v1",),
                start_date="2025-01-01",
                end_date="2025-06-30",
                tasks=1,
            ),
            RunSpec(
                name="Should Not Launch",
                datasets=("us_stocks_sip/trades_v1",),
                start_date="2025-07-01",
                end_date="2025-12-31",
                tasks=1,
            ),
        ],
        poll_seconds=0.02,
    )
    thread.join(timeout=2)
    assert p_res["status"] == "stopped_by_user"
    assert len(pause_backend2.launches) == 1


def test_cli_runs_batch_checks_env_credentials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from massive_ingest import cli

    cfg_path = tmp_path / "pipeline.yaml"
    cfg_path.write_text(
        f'storage:\n  root_uri: "{tmp_path / "lake"}"\nrun_control:\n  backend: "local"\n',
        encoding="utf-8",
    )
    monkeypatch.delenv("MASSIVE_S3_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("MASSIVE_S3_SECRET_ACCESS_KEY", raising=False)

    captured: dict[str, object] = {}

    def _fake_run_batch(self, specs, *, source=None, poll_seconds=25.0, max_resumes=2):
        del self, poll_seconds, max_resumes
        captured["source"] = source
        captured["count"] = len(specs)
        return {
            "status": "completed",
            "total": len(specs),
            "completed": [],
            "skipped": [],
            "failed": [],
        }

    monkeypatch.setattr(RunManager, "run_batch", _fake_run_batch)
    rc = cli.main(
        [
            "--config",
            str(cfg_path),
            "runs",
            "batch",
            "--start",
            "2025-01-01",
            "--end",
            "2025-03-31",
            "--datasets",
            "us_stocks_sip/quotes_v1",
            "--json",
        ]
    )
    assert rc == 0
    assert captured["source"] is None
    assert captured["count"] == 1


def test_list_runs_freezes_terminal_summary_and_skips_shard_reads(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path / "lake")

    class _CountingBackend:
        name = "fake"

        def __init__(self) -> None:
            self.state = "running"

        def launch(self, cli_args: list[str], *, tasks: int, run_id: str) -> LaunchResult:
            del cli_args, tasks
            return LaunchResult(execution_name=f"projects/test/executions/{run_id}")

        def get_status(self, *, execution_name: str | None, pid: int | None) -> BackendStatus:
            del execution_name, pid
            return BackendStatus(state=self.state)

        def cancel(self, *, execution_name: str | None, pid: int | None) -> None:
            del execution_name, pid

    backend = _CountingBackend()
    mgr = RunManager(storage=storage, backend=backend)

    started = mgr.start_run(
        RunSpec(
            name="Freeze test",
            datasets=("us_stocks_sip/trades_v1",),
            dates=("2026-12-18",),
            tasks=2,
        )
    )
    run_id = started["run_id"]
    t0 = RunShardTracker(storage, run_id, shard_index=0, shard_count=2, generation=1)
    t0.set_plan(discovered=2, pending_total=2, planned=1, skipped=0)
    t0.record_ingested(
        dataset="us_stocks_sip/trades_v1",
        trading_date="2026-12-18",
        reason="new",
        rows=150,
        silver_bytes=4096,
    )
    t0.finish(status="completed")

    t1 = RunShardTracker(storage, run_id, shard_index=1, shard_count=2, generation=1)
    t1.set_plan(discovered=2, pending_total=2, planned=1, skipped=0)
    t1.finish(status="completed")

    # First lightweight list call reconciles to completed and freezes final_summary in run.json.
    first_list = mgr.list_runs(reconcile=True, include_details=False)
    assert len(first_list) == 1
    assert first_list[0]["status"] == "completed"
    assert first_list[0]["shards"] == []
    assert first_list[0]["recent_events"] == []
    assert first_list[0]["summary"]["ingested"] == 1
    assert first_list[0]["summary"]["rows"] == 150
    assert first_list[0]["summary"]["silver_bytes"] == 4096

    # Wrap read_text to verify second list call reads ONLY run.json (0 shard reads).
    read_paths: list[str] = []
    orig_read_text = storage.read_text

    def _spy_read_text(relative_path: str) -> str | None:
        read_paths.append(relative_path)
        return orig_read_text(relative_path)

    storage.read_text = _spy_read_text  # type: ignore[method-assign]
    second_list = mgr.list_runs(reconcile=True, include_details=False)
    assert len(second_list) == 1
    assert second_list[0]["summary"]["rows"] == 150
    assert not any("/shards/" in p for p in read_paths)
    assert len(read_paths) == 1

    # Full detail endpoint still loads both shards and recent events.
    detail = mgr.get_run(run_id, reconcile=True)
    assert len(detail["shards"]) == 2
    assert len(detail["recent_events"]) == 1

    # Resuming clears final_summary.
    storage.read_text = orig_read_text  # type: ignore[method-assign]
    raw_rec = json.loads(storage.read_text(f"_meta/_runs/{run_id}/run.json") or "{}")
    raw_rec["status"] = "failed"
    storage.write_text(f"_meta/_runs/{run_id}/run.json", json.dumps(raw_rec))
    resumed = mgr.resume_run(run_id)
    assert resumed["generation"] == 2
    assert "final_summary" not in resumed


def test_web_module_does_not_eagerly_import_duckdb() -> None:
    import subprocess
    import sys

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, massive_ingest.web; assert 'duckdb' not in sys.modules",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_run_batch_pre_registers_queued_runs_handles_user_delete_and_cleans_up_on_stop(
    tmp_path: Path,
) -> None:
    import time

    class _ManagedBackend:
        name = "managed"

        def __init__(self, state_for_launch: list[BackendStatus]) -> None:
            self.launches: list[tuple[list[str], int, str]] = []
            self._states = state_for_launch
            self._exec_state: dict[str, BackendStatus] = {}
            self.cancelled: list[str] = []

        def launch(self, cli_args: list[str], *, tasks: int, run_id: str) -> LaunchResult:
            idx = len(self.launches)
            self.launches.append((cli_args, tasks, run_id))
            exec_name = f"projects/test/executions/{run_id}-g{idx + 1}"
            self._exec_state[exec_name] = (
                self._states[idx] if idx < len(self._states) else BackendStatus(state="succeeded")
            )
            return LaunchResult(execution_name=exec_name)

        def get_status(self, *, execution_name: str | None, pid: int | None) -> BackendStatus:
            del pid
            return self._exec_state.get(execution_name or "", BackendStatus(state="running"))

        def cancel(self, *, execution_name: str | None, pid: int | None) -> None:
            if execution_name:
                self.cancelled.append(execution_name)

    # 1. Verify all 3 slices pre-register as queued, slice 1 launches in place (no duplicate),
    #    and deleting slice 2 while slice 1 runs skips slice 2 and launches slice 3.
    storage1 = LocalStorage(tmp_path / "lake1")
    backend1 = _ManagedBackend([BackendStatus(state="running"), BackendStatus(state="succeeded")])
    mgr1 = RunManager(storage=storage1, backend=backend1)
    specs3 = [
        RunSpec(
            name="Slice 1",
            datasets=("us_stocks_sip/quotes_v1",),
            start_date="2021-01-01",
            end_date="2021-03-31",
            tasks=1,
        ),
        RunSpec(
            name="Slice 2",
            datasets=("us_stocks_sip/quotes_v1",),
            start_date="2021-04-01",
            end_date="2021-06-30",
            tasks=1,
        ),
        RunSpec(
            name="Slice 3",
            datasets=("us_stocks_sip/quotes_v1",),
            start_date="2021-07-01",
            end_date="2021-09-30",
            tasks=1,
        ),
    ]

    observed_pre_registered: list[dict] = []

    def _delete_slice2_and_finish_slice1() -> None:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            cur = mgr1.list_runs(reconcile=False, include_details=False)
            if len(cur) == 3 and any(r["status"] == "running" for r in cur):
                observed_pre_registered.extend(cur)
                s2 = next(r for r in cur if r["name"] == "Slice 2")
                assert s2["status"] == "queued"
                assert s2["queue_position"] == 2
                assert s2["queue_total"] == 3
                assert s2["batch_id"]
                mgr1.delete_run(s2["run_id"])
                s1_exec = backend1.launches[0][2]
                backend1._exec_state[f"projects/test/executions/{s1_exec}-g1"] = BackendStatus(
                    state="succeeded"
                )
                return
            time.sleep(0.02)

    th = threading.Thread(target=_delete_slice2_and_finish_slice1, daemon=True)
    th.start()
    res1 = mgr1.run_batch(specs3, poll_seconds=0.02)
    th.join(timeout=3.0)

    assert len(observed_pre_registered) == 3
    assert res1["status"] == "completed"
    assert res1["skipped"] == ["Slice 2"]
    assert [c["name"] for c in res1["completed"]] == ["Slice 1", "Slice 3"]
    assert len(backend1.launches) == 2
    # Slice 1 transitioned in-place (only Slice 1 + Slice 3 remain in storage).
    final_runs = mgr1.list_runs(reconcile=False, include_details=False)
    assert len(final_runs) == 2

    # 2. Verify pausing slice 1 stops queue and cleans up unlaunched queued slices 2 & 3.
    storage2 = LocalStorage(tmp_path / "lake2")
    backend2 = _ManagedBackend([BackendStatus(state="running")])
    mgr2 = RunManager(storage=storage2, backend=backend2)

    def _pause_slice1() -> None:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            cur = mgr2.list_runs(reconcile=False, include_details=False)
            if len(cur) == 3 and any(r["status"] == "running" for r in cur):
                s1 = next(r for r in cur if r["name"] == "Slice 1")
                mgr2.pause_run(s1["run_id"])
                tr = RunShardTracker(
                    storage2,
                    s1["run_id"],
                    shard_index=0,
                    shard_count=1,
                    generation=1,
                )
                tr.finish(status="paused")
                return
            time.sleep(0.02)

    th2 = threading.Thread(target=_pause_slice1, daemon=True)
    th2.start()
    res2 = mgr2.run_batch(specs3, poll_seconds=0.02)
    th2.join(timeout=3.0)

    assert res2["status"] == "stopped_by_user"
    assert len(backend2.launches) == 1
    remaining = mgr2.list_runs(reconcile=False, include_details=False)
    assert len(remaining) == 1
    assert remaining[0]["name"] == "Slice 1"
    assert remaining[0]["status"] == "paused"


def test_web_start_run_rejects_option_injection(web_env, monkeypatch) -> None:
    base_url = web_env
    captured: list[list[str]] = []

    def _fake_invoke(args, *, config_path, backend_override=None):
        captured.append(list(args))
        return 200, {"run_id": "test-run"}

    monkeypatch.setattr("massive_ingest.web._invoke_cli_runs", _fake_invoke)

    for bad_payload in (
        {"dates": ["--dry-run"]},
        {"dates": "2024-01-02,--force"},
        {"start_date": "--force"},
        {"end_date": "not-a-date"},
        {"datasets": ["--backend=local"]},
        {"datasets": ["unknown/dataset_v1"]},
    ):
        status, _hdrs, _body = _http_req(
            f"{base_url}/api/runs", method="POST", payload=bad_payload
        )
        assert status == 400, f"Expected 400 for {bad_payload}, got {status}"

    assert captured == []

    status, _hdrs, _body = _http_req(
        f"{base_url}/api/runs",
        method="POST",
        payload={
            "name": "--force",
            "dates": ["2024-01-02"],
            "datasets": ["us_stocks_sip/day_aggs_v1"],
            "tasks": 2,
        },
    )
    assert status == 201
    assert captured == [
        [
            "start",
            "--name=--force",
            "--dates",
            "2024-01-02",
            "--datasets",
            "us_stocks_sip/day_aggs_v1",
            "--tasks=2",
        ]
    ]


def test_cloud_run_job_backend_rejects_invalid_execution_name(monkeypatch) -> None:
    from massive_ingest.runs_backends import CloudRunJobBackend

    backend = CloudRunJobBackend(project_id="test-proj", region="us-east1", job_name="test-job")
    monkeypatch.setattr(
        backend,
        "_get_session",
        lambda: (_ for _ in ()).throw(AssertionError("should not call GCP API")),
    )
    for bad_name in ("../../secrets", "projects/a/locations/b/jobs/c?evil=1", "not-a-valid-name"):
        assert backend.get_status(execution_name=bad_name, pid=None).state == "unknown"
        backend.cancel(execution_name=bad_name, pid=None)


def test_estimate_endpoint_validates_datasets_and_handles_storage_errors(
    web_env, monkeypatch
) -> None:
    import json

    from massive_ingest.web import _MassiveIngestAppState

    base_url = web_env
    status_bad, _hdrs, raw_bad = _http_req(
        f"{base_url}/api/runs/estimate",
        method="POST",
        payload={"datasets": ["../../invalid_dataset"], "dates": ["2024-01-02"]},
    )
    assert status_bad == 400
    assert "Unknown dataset" in json.loads(raw_bad)["error"]

    def _boom(_self, _body):
        raise OSError("disk offline")

    monkeypatch.setattr(_MassiveIngestAppState, "_build_estimate_payload", _boom)
    status_err, _hdrs, raw_err = _http_req(
        f"{base_url}/api/runs/estimate",
        method="POST",
        payload={"datasets": ["us_stocks_sip/day_aggs_v1"], "dates": ["2024-01-02"]},
    )
    assert status_err == 503
    assert "disk offline" not in json.loads(raw_err)["error"]


def test_web_runs_newlines_control_chars_timeout_405_and_batch_ref(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import datetime as dt
    import subprocess
    from http.server import ThreadingHTTPServer

    from massive_ingest.runs import build_batch_plan
    from massive_ingest.runs_backends import CloudRunJobBackend
    from massive_ingest.web import _invoke_cli_runs, _make_handler

    # 1. _invoke_cli_runs catches TimeoutExpired -> 504 JSON.
    def _timeout(*a, **kw):
        raise subprocess.TimeoutExpired(cmd="massive-ingest", timeout=60)

    monkeypatch.setattr(subprocess, "run", _timeout)
    st, payload = _invoke_cli_runs(["list"], config_path=None, backend_override=None)
    assert st == 504 and "timed out" in payload["error"]

    # 2. CloudRunJobBackend.get_status returns unknown instead of raising on transient OSError.
    backend = CloudRunJobBackend(project_id="blankbits", region="us-east1", job_name="j")

    class _ErrSession:
        def get(self, *_a, **_kw):
            raise OSError("network timeout")

    monkeypatch.setattr(backend, "_get_session", lambda: _ErrSession())
    bstat = backend.get_status(
        execution_name="projects/blankbits/locations/us-east1/jobs/j/executions/e1",
        pid=None,
    )
    assert bstat.state == "unknown" and "network timeout" in (bstat.error or "")

    # 3. build_batch_plan rejects REST reference datasets.
    with pytest.raises(ValueError, match="Reference datasets"):
        build_batch_plan(
            start_date=dt.date(2024, 1, 1),
            end_date=dt.date(2024, 3, 31),
            datasets=("reference/splits_v1",),
        )

    # 4. Web handler: newline dates, control chars in name, and 405 on POST /api/health.
    cfg = PipelineConfig(
        storage=StorageConfig(root_uri=str(tmp_path / "massive")),
        run_control=RunControlConfig(backend="local"),
    )
    handler = _make_handler(cfg, config_path=None, backend_override="local")
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    base_url = f"http://127.0.0.1:{port}"
    try:
        captured: dict[str, list[str]] = {}

        def _fake_cli(args, **_kw):
            captured["args"] = list(args)
            return 200, {"ok": True}

        monkeypatch.setattr("massive_ingest.web._invoke_cli_runs", _fake_cli)
        st_nl, _h, _b = _http_req(
            f"{base_url}/api/runs",
            method="POST",
            payload={"datasets": ["us_stocks_sip/day_aggs_v1"], "dates": "2024-01-02\n2024-01-03"},
        )
        assert st_nl == 201
        d_idx = captured["args"].index("--dates")
        assert captured["args"][d_idx + 1 : d_idx + 3] == ["2024-01-02", "2024-01-03"]

        st_ctrl, _h, raw_ctrl = _http_req(
            f"{base_url}/api/runs",
            method="POST",
            payload={
                "name": "bad\x00name",
                "datasets": ["us_stocks_sip/day_aggs_v1"],
                "dates": "2024-01-02",
            },
        )
        assert st_ctrl == 400 and "control" in json.loads(raw_ctrl)["error"]

        st_405, hdrs_405, _b = _http_req(f"{base_url}/api/health", method="POST", payload={})
        assert st_405 == 405 and "GET" in hdrs_405.get("allow", "")
    finally:
        server.shutdown()
        server.server_close()
        t.join(timeout=5)


