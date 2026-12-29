"""Tests for Massive REST reference dataset ingestion (`splits_v1` & `tickers_v3`)."""

from __future__ import annotations

import datetime as dt
import io
import json
import threading
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path
from typing import Any

import pytest
from forup_lake.storage import LocalStorage

from massive_ingest import cli, reference
from massive_ingest.config import (
    ParquetConfig,
    PipelineConfig,
    RunControlConfig,
    StorageConfig,
    SyncConfig,
)
from massive_ingest.pipeline import IngestionPipeline
from massive_ingest.reference import (
    SPLITS_BRONZE_REL_PATH,
    SPLITS_DATASET,
    TICKERS_BRONZE_REL_PATH,
    TICKERS_DATASET,
    fetch_massive_splits,
    fetch_massive_tickers,
    is_reference_dataset,
    list_reference_receipts,
    sync_reference_dataset,
)
from massive_ingest.runs import RunSpec, validate_and_normalize_spec
from massive_ingest.web import create_server


class _FakeResp:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._body = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> _FakeResp:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


def _http_req(
    url: str,
    *,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def test_is_reference_dataset() -> None:
    assert is_reference_dataset("reference/splits_v1") is True
    assert is_reference_dataset("/reference/tickers_v3/") is True
    assert is_reference_dataset("us_stocks_sip/day_aggs_v1") is False


def test_fetch_massive_splits_pagination_and_429_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, str]] = []
    slept: list[float] = []
    state = {"rate_limited": False}

    def _fake_urlopen(req: urllib.request.Request, timeout: float = 30.0) -> _FakeResp:
        del timeout
        auth = req.headers.get("Authorization", "")
        calls.append((req.full_url, auth))
        if len(calls) == 1:
            return _FakeResp(
                {
                    "results": [{"id": "s1", "ticker": "AAPL", "execution_date": "2020-08-31"}],
                    "next_url": "/stocks/v1/splits?cursor=abc",
                }
            )
        if not state["rate_limited"]:
            state["rate_limited"] = True
            hdrs = Message()
            hdrs["Retry-After"] = "2"
            raise urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", hdrs, io.BytesIO())
        return _FakeResp(
            {
                "results": [{"id": "s2", "ticker": "NVDA", "execution_date": "2024-06-10"}],
            }
        )

    monkeypatch.setattr(urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setattr(reference.time, "sleep", slept.append)

    envelope = fetch_massive_splits("secret-key", base_url="https://api.massive.test")
    assert envelope["endpoint"] == "https://api.massive.test/stocks/v1/splits"
    assert envelope["params"] == {"limit": "5000", "sort": "execution_date.asc"}
    assert envelope["page_count"] == 2
    assert envelope["record_count"] == 2
    assert [r["id"] for r in envelope["results"]] == ["s1", "s2"]
    assert envelope["fetched_at_utc"]
    assert slept == [2.0]
    assert all(auth == "Bearer secret-key" for _u, auth in calls)


def test_fetch_massive_rejects_cross_origin_next_url(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fake_urlopen(req: urllib.request.Request, timeout: float = 30.0) -> _FakeResp:
        del timeout, req
        return _FakeResp(
            {
                "results": [{"id": "s1", "ticker": "AAPL", "execution_date": "2020-08-31"}],
                "next_url": "https://evil.example.com/steal-token?cursor=abc",
            }
        )

    monkeypatch.setattr(urllib.request, "urlopen", _fake_urlopen)
    with pytest.raises(RuntimeError, match="cross-origin"):
        fetch_massive_splits("secret-key", base_url="https://api.massive.test")


def test_fetch_massive_tickers_preserves_reused_symbols(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fake_urlopen(req: urllib.request.Request, timeout: float = 30.0) -> _FakeResp:
        del timeout
        url = req.full_url
        if "active=true" in url:
            return _FakeResp(
                {
                    "results": [
                        {
                            "ticker": "UA",
                            "name": "Under Armour Class C",
                            "composite_figi": "BBG00C5B6L01",
                            "share_class_figi": "BBG00C5B6L10",
                            "cik": "0001336917",
                            "active": True,
                        },
                        {
                            "ticker": "AAPL",
                            "name": "Apple Inc.",
                            "composite_figi": "BBG000B9XRY4",
                            "cik": "0000320193",
                            "active": True,
                        },
                    ]
                }
            )
        return _FakeResp(
            {
                "results": [
                    {
                        "ticker": "UA",
                        "name": "Old UA Corp",
                        "composite_figi": "BBG000OLD001",
                        "share_class_figi": "BBG000OLD002",
                        "cik": "0000009999",
                        "active": False,
                        "delisted_utc": "2010-05-01T00:00:00Z",
                    },
                    {
                        "ticker": "FB",
                        "name": "Meta Platforms (Legacy FB)",
                        "composite_figi": "BBG000MM2P62",
                        "cik": "0001326801",
                        "active": False,
                        "delisted_utc": "2022-06-09T00:00:00Z",
                    },
                ]
            }
        )

    monkeypatch.setattr(urllib.request, "urlopen", _fake_urlopen)
    envelope = fetch_massive_tickers("secret-key", base_url="https://api.massive.test")
    assert envelope["record_count"] == 4
    assert envelope["page_count"] == 2
    ua_rows = [r for r in envelope["results"] if r["ticker"] == "UA"]
    assert len(ua_rows) == 2
    assert {r["composite_figi"] for r in ua_rows} == {"BBG00C5B6L01", "BBG000OLD001"}


def test_sync_reference_writes_bronze_and_receipt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    storage = LocalStorage(tmp_path / "lake")
    monkeypatch.setattr(
        reference,
        "fetch_massive_splits",
        lambda *_a, **_kw: {
            "fetched_at_utc": "2026-12-25T06:00:00+00:00",
            "endpoint": "https://api.massive.com/stocks/v1/splits",
            "params": {"limit": "5000", "sort": "execution_date.asc"},
            "page_count": 1,
            "record_count": 1,
            "results": [{"id": "s1", "ticker": "AAPL", "execution_date": "2020-08-31"}],
        },
    )
    res = sync_reference_dataset(SPLITS_DATASET, storage, api_key="k")
    assert res.record_count == 1
    assert res.bronze_rel_path == SPLITS_BRONZE_REL_PATH
    assert storage.exists(SPLITS_BRONZE_REL_PATH)

    receipts = list_reference_receipts(storage)
    assert len(receipts) == 1
    assert receipts[0]["dataset"] == SPLITS_DATASET
    assert receipts[0]["verified"] is True
    assert receipts[0]["record_count"] == 1


def test_pipeline_runs_reference_only_on_shard_zero_without_s3(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    storage = LocalStorage(tmp_path / "lake")
    cfg = PipelineConfig(
        storage=StorageConfig(root_uri=str(tmp_path / "lake")),
        sync=SyncConfig(),
        parquet=ParquetConfig(),
    )
    pipeline = IngestionPipeline(config=cfg, source=None, storage=storage)
    calls: list[str] = []

    def _fake_sync(ds: str, st: LocalStorage, **_kw: Any) -> reference.ReferenceSyncResult:
        calls.append(ds)
        return reference.ReferenceSyncResult(
            dataset=ds,
            bronze_rel_path=SPLITS_BRONZE_REL_PATH,
            bronze_uri=st.uri_for(SPLITS_BRONZE_REL_PATH),
            receipt_uri=st.uri_for("_meta/reference/splits_v1/latest.json"),
            bronze_sha256="abc",
            bronze_size_bytes=123,
            record_count=5,
            page_count=1,
            ingested_at_utc="2026-12-25T06:00:00+00:00",
            endpoint="https://api.massive.com/stocks/v1/splits",
        )

    monkeypatch.setattr("massive_ingest.pipeline.sync_reference_dataset", _fake_sync)

    s1 = pipeline.sync_range(
        dt.date(2026, 12, 25),
        dt.date(2026, 12, 25),
        datasets=[SPLITS_DATASET],
        shard_index=1,
        shard_count=2,
    )
    assert s1.shard_planned == 0
    assert s1.ingested == 0
    assert calls == []

    s0 = pipeline.sync_range(
        dt.date(2026, 12, 25),
        dt.date(2026, 12, 25),
        datasets=[SPLITS_DATASET],
        shard_index=0,
        shard_count=2,
    )
    assert s0.shard_planned == 1
    assert s0.ingested == 1
    assert s0.total_rows == 5
    assert calls == [SPLITS_DATASET]


def test_validate_spec_reference_only_defaults_date_and_single_task() -> None:
    norm = validate_and_normalize_spec(
        RunSpec(datasets=(SPLITS_DATASET, TICKERS_DATASET), tasks=10)
    )
    assert norm.tasks == 1
    assert norm.start_date == norm.end_date


def test_cli_sync_reference_dry_run_and_status(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg_path = tmp_path / "pipeline.yaml"
    lake_dir = tmp_path / "lake"
    cfg_path.write_text(
        f"storage:\n  root_uri: {lake_dir}\nrun_control:\n  backend: local\n",
        encoding="utf-8",
    )
    rc = cli.main(["--config", str(cfg_path), "sync-reference", "--dry-run", "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["failed"] == 0
    assert [r["dataset"] for r in out["results"]] == [SPLITS_DATASET, TICKERS_DATASET]

    # Write a real reference receipt and confirm status prints it.
    storage = LocalStorage(lake_dir)
    monkeypatch.setattr(
        reference,
        "fetch_massive_tickers",
        lambda *_a, **_kw: {
            "fetched_at_utc": "2026-12-25T06:00:00+00:00",
            "endpoint": "https://api.massive.com/v3/reference/tickers",
            "params": {"market": "stocks", "limit": "1000", "active": "true,false"},
            "page_count": 1,
            "record_count": 2,
            "results": [{"ticker": "AAPL"}, {"ticker": "MSFT"}],
        },
    )
    sync_reference_dataset(TICKERS_DATASET, storage, api_key="k")
    rc = cli.main(["--config", str(cfg_path), "status"])
    assert rc == 0
    text = capsys.readouterr().out
    assert "Reference datasets:" in text
    assert TICKERS_DATASET in text
    assert storage.exists(TICKERS_BRONZE_REL_PATH)


def test_web_ingested_and_estimate_with_reference_datasets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lake_dir = tmp_path / "lake"
    storage = LocalStorage(lake_dir)
    monkeypatch.setattr(
        reference,
        "fetch_massive_splits",
        lambda *_a, **_kw: {
            "fetched_at_utc": "2026-12-25T06:00:00+00:00",
            "endpoint": "https://api.massive.com/stocks/v1/splits",
            "params": {"limit": "5000", "sort": "execution_date.asc"},
            "page_count": 1,
            "record_count": 3,
            "results": [{"id": "a"}, {"id": "b"}, {"id": "c"}],
        },
    )
    sync_reference_dataset(SPLITS_DATASET, storage, api_key="k")

    cfg = PipelineConfig(
        storage=StorageConfig(root_uri=str(lake_dir)),
        sync=SyncConfig(),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
        run_control=RunControlConfig(backend="local"),
    )
    server = create_server(cfg, host="127.0.0.1", port=0, backend_override="local")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    try:
        base_url = f"http://{host}:{port}"
        st, ing = _http_req(f"{base_url}/api/ingested?refresh=1")
        assert st == 200
        assert ing["total_files"] == 1
        assert ing["tree"]["name"] == "massive"
        assert ing["tree"]["children"][0]["name"] == "bronze"
        assert len(ing["reference_snapshots"]) == 1

        st, est = _http_req(
            f"{base_url}/api/runs/estimate",
            method="POST",
            payload={"datasets": [SPLITS_DATASET, TICKERS_DATASET]},
        )
        assert st == 200
        assert est["calendar_source"] == "reference_snapshot"
        assert est["total_files"] == 2
        assert est["to_ingest_files"] == 2
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_paginate_massive_cycle_and_page_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    import massive_ingest.reference as ref_mod

    monkeypatch.setattr(
        ref_mod,
        "_http_get_json",
        lambda url, *a, **kw: {"results": [{"id": "1"}], "next_url": url},
    )
    with pytest.raises(RuntimeError, match="repeated next_url"):
        ref_mod._paginate_massive(
            "https://api.massive.com/stocks/v1/splits",
            {"limit": "10"},
            "k",
            base_url="https://api.massive.com",
        )

    counter = {"n": 0}

    def _always_next(_url: str, *a, **kw):
        counter["n"] += 1
        return {
            "results": [{"id": str(counter["n"])}],
            "next_url": f"https://api.massive.com/stocks/v1/splits?cursor={counter['n']}",
        }

    monkeypatch.setattr(ref_mod, "_http_get_json", _always_next)
    with pytest.raises(RuntimeError, match="max_pages=3"):
        ref_mod._paginate_massive(
            "https://api.massive.com/stocks/v1/splits",
            {"limit": "10"},
            "k",
            base_url="https://api.massive.com",
            max_pages=3,
        )

