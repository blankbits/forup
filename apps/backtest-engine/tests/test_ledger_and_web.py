"""Tests for immutable ledger persistence, runner E2E, and read-only Ledger Web UX."""

from __future__ import annotations

import datetime as dt
import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from forup_lake.storage import create_storage_backend
from stubs import FixedSideStub, SideByLevelStub

from backtest_engine.config import EngineConfig
from backtest_engine.data import MarketDataLoader
from backtest_engine.ledger import ExperimentLedger
from backtest_engine.runner import BacktestRunner
from backtest_engine.web import STATIC_DIR, create_server


def _http_get(url: str) -> tuple[int, bytes]:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def _http_post(url: str) -> int:
    req = urllib.request.Request(url, data=b"{}", method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code


def test_ledger_immutability_runner_e2e_and_trial_counting(
    synthetic_lake: tuple[Path, EngineConfig],
) -> None:
    _, cfg = synthetic_lake
    massive = create_storage_backend(cfg.storage.resolved_massive_uri())
    derived = create_storage_backend(cfg.storage.resolved_derived_uri())
    signals = create_storage_backend(cfg.storage.resolved_signals_uri())
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    loader = MarketDataLoader(cfg, massive, derived, signals)
    ledger = ExperimentLedger(experiments, cfg.parquet)
    runner = BacktestRunner(cfg, loader, ledger=ledger)

    r1 = runner.run_single(
        FixedSideStub(strategy_id="s1", family_id="fam_a"),
        dt.date(2024, 1, 2),
        dt.date(2024, 1, 3),
    )
    r2 = runner.run_single(
        SideByLevelStub(strategy_id="s2").__class__(
            strategy_id="s2", family_id="fam_a", invert=False
        ),
        dt.date(2024, 1, 2),
        dt.date(2024, 1, 3),
    )
    assert r1.trial_count_m == 1
    assert r2.trial_count_m == 2
    assert r1.ledger_entry is not None
    assert experiments.exists(r1.ledger_entry.trades_rel_path)
    assert experiments.exists(r1.ledger_entry.daily_returns_rel_path)

    # Duplicate write of the same run_id must raise FileExistsError.
    with pytest.raises(FileExistsError):
        ledger.record_run(r1.ledger_entry, r1.to_dict(), [], [])

    # Walk-forward fallback CV on 2-day fixture also records cleanly.
    cv_res = runner.run_cv(
        [
            FixedSideStub(strategy_id="cv1", family_id="fam_cv", side=1),
            FixedSideStub(strategy_id="cv2", family_id="fam_cv", side=-1),
        ],
        dt.date(2024, 1, 2),
        dt.date(2024, 1, 3),
        n_bootstrap=50,
    )
    assert cv_res.plan.method == "chronological_walk_forward"
    assert set(cv_res.reports.keys()) == {"cv1", "cv2"}
    assert ledger.count_trials("fam_cv") == 2


def test_read_only_ledger_web_server(synthetic_lake: tuple[Path, EngineConfig]) -> None:
    _, cfg = synthetic_lake
    massive = create_storage_backend(cfg.storage.resolved_massive_uri())
    derived = create_storage_backend(cfg.storage.resolved_derived_uri())
    signals = create_storage_backend(cfg.storage.resolved_signals_uri())
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    loader = MarketDataLoader(cfg, massive, derived, signals)
    ledger = ExperimentLedger(experiments, cfg.parquet)
    runner = BacktestRunner(cfg, loader, ledger=ledger)
    rep = runner.run_single(
        FixedSideStub(strategy_id="web_s1", family_id="web_fam"),
        dt.date(2024, 1, 2),
        dt.date(2024, 1, 3),
    )

    # Scale-to-zero invariant: no background polling timer in client JS.
    app_js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert "setInterval" not in app_js

    server = create_server(
        host="127.0.0.1",
        port=0,
        experiments_uri=cfg.storage.resolved_experiments_uri(),
        parquet_config=cfg.parquet,
    )
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        st, body = _http_get(f"{base}/")
        assert st == 200
        assert b"BACKTEST ENGINE" in body
        assert b"FORUP /" not in body

        st, health_raw = _http_get(f"{base}/api/health")
        assert st == 200
        health = json.loads(health_raw)
        assert health["read_only"] is True
        assert health["run_count"] == 1

        st, runs_raw = _http_get(f"{base}/api/runs?family_id=web_fam")
        assert st == 200
        runs = json.loads(runs_raw)["runs"]
        assert len(runs) == 1
        assert runs[0]["run_id"] == rep.run_id

        st, detail_raw = _http_get(f"{base}/api/runs/{rep.run_id}")
        assert st == 200
        detail = json.loads(detail_raw)
        assert detail["entry"]["run_id"] == rep.run_id
        assert detail["report"]["audit"]["corrected_trade_count"] == 1

        st, lb_raw = _http_get(f"{base}/api/lockbox")
        assert st == 200
        assert json.loads(lb_raw)["total"] == 0

        # Path traversal and unknown IDs return 404.
        st, _ = _http_get(f"{base}/api/runs/..%2Fsecret")
        assert st == 404
        st, _ = _http_get(f"{base}/api/runs/does-not-exist")
        assert st == 404

        # Mutations blocked with 405.
        assert _http_post(f"{base}/api/runs") == 405
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_cli_does_not_swallow_keyboard_interrupt(monkeypatch) -> None:
    from backtest_engine import cli as bt_cli

    def _boom(_args) -> int:
        raise KeyboardInterrupt

    def _fake_parse(self, argv=None):
        import argparse

        return argparse.Namespace(command="plan-cv", log_level="INFO", func=_boom)

    monkeypatch.setattr("argparse.ArgumentParser.parse_args", _fake_parse)
    with pytest.raises(KeyboardInterrupt):
        bt_cli.main(["plan-cv"])

