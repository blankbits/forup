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


def test_loader_mini_lake_nbbo_and_explicit_signals_storage(tmp_path: Path) -> None:
    from forup_lake.storage import LocalStorage
    from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake

    from backtest_engine.config import EngineConfig
    from backtest_engine.data import MarketDataLoader

    lake = build_mini_lake(tmp_path / "lake")
    cfg = EngineConfig()
    with pytest.raises(ValueError, match="signals_storage"):
        MarketDataLoader(cfg, LocalStorage(lake / "massive"), LocalStorage(lake / "derived"))

    loader = MarketDataLoader(
        cfg,
        LocalStorage(lake / "massive"),
        LocalStorage(lake / "derived"),
        LocalStorage(lake / "signals"),
    )
    sl = loader.load_day_slice(MINI_LAKE_DATES[-1], include_nbbo=True)
    assert len(sl.candidates) == 1
    assert sl.candidates[0]["nbbo_bid_size"] == 10
    assert sl.candidates[0]["nbbo_quote_updates"] == 5


def test_tick_replay_hook_overrides_fill_prices() -> None:
    import datetime as dt

    from forup_lake.calendar import NS_PER_SECOND, session_bounds

    from backtest_engine.config import QuoteHygieneConfig
    from backtest_engine.data import DayQuotes, QuoteSnapshot
    from backtest_engine.execution import ExecutionHooks, NBBOQuoteExecutionModel
    from backtest_engine.strategy import FixedHorizonExit, OrderIntent

    day = dt.date(2024, 6, 14)
    sess = session_bounds(day)
    sig_ts = sess.rth_open_ts_ns + 60 * NS_PER_SECOND
    entry_ts = sig_ts + NS_PER_SECOND
    exit_ts = entry_ts + 60 * NS_PER_SECOND
    quotes = DayQuotes.from_ticker_map(
        day,
        sess,
        {
            "AAA": [
                QuoteSnapshot(entry_ts, entry_ts, 100.0, 100.1, 10, 10, False),
                QuoteSnapshot(exit_ts, exit_ts, 100.2, 100.3, 10, 10, False),
            ]
        },
    )
    intent = OrderIntent(
        event_id="e1",
        trading_date=day,
        composite_figi="BBG000000001",
        ticker="AAA",
        signal_ts_ns=sig_ts,
        side=1,
        exit_spec=FixedHorizonExit(60),
    )
    res = NBBOQuoteExecutionModel(QuoteHygieneConfig()).simulate_day(
        [intent],
        quotes,
        sess,
        hooks=ExecutionHooks(tick_replay_hook=lambda _i, _s: (99.5, 101.5)),
    )
    assert len(res.fills) == 1
    assert res.fills[0].entry_price == pytest.approx(99.5)
    assert res.fills[0].exit_price == pytest.approx(101.5)
    assert "tick_replay_hook" in res.fills[0].exit_anomalies


def test_cv_dsr_snapshots_prior_m_and_preserves_m_eff(tmp_path: Path) -> None:
    """DSR snapshots prior_m per family before recording and keeps m_eff < n_strats."""
    import datetime as dt
    from collections import Counter

    import numpy as np
    from forup_lake.storage import LocalStorage
    from forup_lake.testing import build_mini_lake
    from stubs import FixedSideStub

    from backtest_engine.config import EngineConfig
    from backtest_engine.cv import CPCVPlan
    from backtest_engine.data import MarketDataLoader
    from backtest_engine.ledger import ExperimentLedger
    from backtest_engine.runner import BacktestRunner

    lake = build_mini_lake(tmp_path / "lake")
    cfg = EngineConfig()
    loader = MarketDataLoader(
        cfg,
        LocalStorage(lake / "massive"),
        LocalStorage(lake / "derived"),
        LocalStorage(lake / "signals"),
    )
    ledger = ExperimentLedger(LocalStorage(tmp_path / "experiments"))
    runner = BacktestRunner(cfg, loader, ledger=ledger)

    s1 = FixedSideStub(strategy_id="s1", family_id="fam_a", horizon_s=60)
    s2 = FixedSideStub(strategy_id="s2", family_id="fam_a", horizon_s=60)
    days = [dt.date(2024, 6, 10) + dt.timedelta(days=i) for i in range(5)]
    daily_mat = np.column_stack(
        [
            np.array([0.001, 0.002, -0.001, 0.003, 0.0015]),
            np.array([0.001, 0.002, -0.001, 0.003, 0.0015]),
        ]
    )
    plan = CPCVPlan.walk_forward(right_embargo_td=0, left_purge_td=0, reason="test")
    empty_skips: dict[str, Counter[str]] = {"s1": Counter(), "s2": Counter()}
    empty_anoms: dict[str, Counter[str]] = {"s1": Counter(), "s2": Counter()}

    rep1 = runner._assemble_cv_reports(
        [s1, s2],
        days,
        plan,
        batch_run_id="batch_1",
        now_utc=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        git_sha="abc123",
        git_dirty=False,
        uses_lockbox=False,
        benchmarks_by_day={},
        oos_trades_by_strat={"s1": [], "s2": []},
        skips_by_strat=empty_skips,
        anoms_by_strat=empty_anoms,
        eval_dates_oos=days,
        daily_matrix_for_tests=daily_mat,
        cv_path_rows=[],
        pbo_dict=None,
        n_bootstrap=20,
        record_ledger=True,
    )
    d1 = rep1.reports["s1"].stats_summary["dsr_residual"]
    d2 = rep1.reports["s2"].stats_summary["dsr_residual"]
    # Identical series => m_eff ~= 1.0 (< n_strats == 2), same prior_m == 0 => order-independent.
    assert d1["trial_count_m"] == 2
    assert d2["trial_count_m"] == 2
    assert d1["effective_trials_m_eff"] == pytest.approx(1.0, abs=1e-5)
    assert d2["effective_trials_m_eff"] == pytest.approx(d1["effective_trials_m_eff"], abs=1e-9)

    # Next batch in the same family sees prior_m == 2 => m_eff = 2 + 1 = 3.0, trial_count_m = 4.
    rep2 = runner._assemble_cv_reports(
        [s1, s2],
        days,
        plan,
        batch_run_id="batch_2",
        now_utc=dt.datetime(2026, 1, 2, tzinfo=dt.UTC),
        git_sha="abc123",
        git_dirty=False,
        uses_lockbox=False,
        benchmarks_by_day={},
        oos_trades_by_strat={"s1": [], "s2": []},
        skips_by_strat=empty_skips,
        anoms_by_strat=empty_anoms,
        eval_dates_oos=days,
        daily_matrix_for_tests=daily_mat,
        cv_path_rows=[],
        pbo_dict=None,
        n_bootstrap=20,
        record_ledger=True,
    )
    d1b = rep2.reports["s1"].stats_summary["dsr_residual"]
    d2b = rep2.reports["s2"].stats_summary["dsr_residual"]
    assert d1b["trial_count_m"] == 4
    assert d2b["trial_count_m"] == 4
    assert d1b["effective_trials_m_eff"] == pytest.approx(3.0, abs=1e-5)
    assert d2b["effective_trials_m_eff"] == pytest.approx(d1b["effective_trials_m_eff"], abs=1e-9)


def test_cv_dsr_record_ledger_false_still_counts_batch_trials(tmp_path: Path) -> None:
    import datetime as dt
    from collections import Counter

    import numpy as np
    from forup_lake.storage import LocalStorage
    from forup_lake.testing import build_mini_lake
    from stubs import FixedSideStub

    from backtest_engine.config import EngineConfig
    from backtest_engine.cv import CPCVPlan
    from backtest_engine.data import MarketDataLoader
    from backtest_engine.ledger import ExperimentLedger
    from backtest_engine.runner import BacktestRunner

    lake = build_mini_lake(tmp_path / "lake")
    cfg = EngineConfig()
    loader = MarketDataLoader(
        cfg,
        LocalStorage(lake / "massive"),
        LocalStorage(lake / "derived"),
        LocalStorage(lake / "signals"),
    )
    ledger = ExperimentLedger(LocalStorage(tmp_path / "experiments"))
    runner = BacktestRunner(cfg, loader, ledger=ledger)

    s1 = FixedSideStub(strategy_id="s1", family_id="fam_b", horizon_s=60)
    s2 = FixedSideStub(strategy_id="s2", family_id="fam_b", horizon_s=60)
    days = [dt.date(2024, 6, 10) + dt.timedelta(days=i) for i in range(5)]
    daily_mat = np.column_stack(
        [
            np.array([0.001, 0.002, -0.001, 0.003, 0.0015]),
            np.array([0.003, -0.002, 0.004, -0.001, 0.002]),
        ]
    )
    plan = CPCVPlan.walk_forward(right_embargo_td=0, left_purge_td=0, reason="test")
    empty_skips: dict[str, Counter[str]] = {"s1": Counter(), "s2": Counter()}
    empty_anoms: dict[str, Counter[str]] = {"s1": Counter(), "s2": Counter()}

    rep = runner._assemble_cv_reports(
        [s1, s2],
        days,
        plan,
        batch_run_id="batch_dry",
        now_utc=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        git_sha="abc123",
        git_dirty=False,
        uses_lockbox=False,
        benchmarks_by_day={},
        oos_trades_by_strat={"s1": [], "s2": []},
        skips_by_strat=empty_skips,
        anoms_by_strat=empty_anoms,
        eval_dates_oos=days,
        daily_matrix_for_tests=daily_mat,
        cv_path_rows=[],
        pbo_dict=None,
        n_bootstrap=20,
        record_ledger=False,
    )
    d1 = rep.reports["s1"].stats_summary["dsr_residual"]
    assert d1["trial_count_m"] == 2
    assert d1["effective_trials_m_eff"] > 1.0
    assert ledger.list_runs() == []


def test_run_cv_rejects_duplicate_strategy_ids_and_ledger_direct_lookup(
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

    with pytest.raises(ValueError, match="strategy_id"):
        runner.run_cv(
            [
                FixedSideStub(strategy_id="dup", family_id="fam_dup", side=1),
                FixedSideStub(strategy_id="dup", family_id="fam_dup", side=-1),
            ],
            dt.date(2024, 1, 2),
            dt.date(2024, 1, 3),
        )

    rep = runner.run_single(
        FixedSideStub(strategy_id="direct_s1", family_id="fam_direct"),
        dt.date(2024, 1, 2),
        dt.date(2024, 1, 3),
    )
    loaded = ledger.get_run(rep.run_id)
    assert loaded is not None
    assert loaded[0].run_id == rep.run_id


def test_loader_stale_nbbo_causality_and_benchmark_validation(tmp_path: Path) -> None:
    import duckdb
    from forup_lake.paths import ew_benchmark_rel_path, nbbo_features_rel_path
    from forup_lake.storage import LocalStorage
    from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake

    from backtest_engine.config import EngineConfig
    from backtest_engine.data import CausalityViolationError, MarketDataLoader

    lake = build_mini_lake(tmp_path / "lake")
    day = MINI_LAKE_DATES[-1]
    cfg = EngineConfig()
    loader = MarketDataLoader(
        cfg,
        LocalStorage(lake / "massive"),
        LocalStorage(lake / "derived"),
        LocalStorage(lake / "signals"),
    )
    sl = loader.load_day_slice(day, include_nbbo=True)
    assert len(sl.candidates) == 1
    assert "nbbo_is_stale_quote" in sl.candidates[0]
    assert sl.candidates[0]["nbbo_is_stale_quote"] is False

    bm = loader.load_day_benchmark(day)
    assert bm.corrected_constituents is not None
    assert bm.outlier_step_constituents is not None
    assert bm.max_constituent_abs_ret_1s is not None

    # Corrupt quote_last_sip_ts > signal_ts_ns -> must fail causality guard.
    nbbo_path = lake / "signals" / nbbo_features_rel_path(day)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE nb AS SELECT * FROM read_parquet('{nbbo_path}');
            UPDATE nb SET quote_last_sip_ts = signal_ts_ns + 1_000_000;
            COPY nb TO '{nbbo_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()
    with pytest.raises(CausalityViolationError, match="NBBO SIP timestamp"):
        loader.load_day_slice(day, include_nbbo=True)

    # Corrupt ew_ret_1s with NaN -> must fail finiteness guard.
    bm_path = lake / "derived" / ew_benchmark_rel_path(day)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TABLE bm AS SELECT * FROM read_parquet('{bm_path}');
            UPDATE bm SET ew_ret_1s = CAST('nan' AS DOUBLE) WHERE sec_since_open = 1;
            COPY bm TO '{bm_path}' (FORMAT PARQUET);
            """
        )
    finally:
        con.close()
    with pytest.raises(ValueError, match="Non-finite benchmark"):
        loader.load_day_benchmark(day)


def test_ledger_claims_report_before_upload_skips_corrupt_and_options_405(
    tmp_path: Path,
) -> None:
    import urllib.error
    import urllib.request
    from http.server import ThreadingHTTPServer

    from forup_lake.storage import LocalStorage

    from backtest_engine.ledger import ExperimentLedger, LedgerEntry
    from backtest_engine.web import _make_handler

    storage = LocalStorage(tmp_path / "exp")
    ledger = ExperimentLedger(storage, scratch_dir=tmp_path / "scratch")

    # 1. Seed a colliding report.json -> record_run must fail before deleting winner's file.
    entry = LedgerEntry(
        schema_version=1,
        run_id="20260101T000000Z-deadbeef",
        created_at_utc="2026-01-01T00:00:00+00:00",
        git_sha="abc",
        git_dirty=False,
        strategy_id="s1",
        family_id="f1",
        strategy_version="1",
        config_hash="h",
        strategy_params={},
        date_start="2024-01-02",
        date_end="2024-01-03",
        trading_days_count=2,
        is_lockbox_2025=False,
        run_mode="single",
        cv_plan=None,
        trial_count_m=1,
        skip_summary={},
        exit_anomaly_summary={},
        headline_metrics={},
    )
    report_rel = f"runs/{entry.run_id}/report.json"
    storage.write_text_exclusive(report_rel, '{"winner": true}\n')
    with pytest.raises(FileExistsError):
        ledger.record_run(entry, {"loser": True}, [], [])
    assert storage.read_text(report_rel) == '{"winner": true}\n'

    # 2. Corrupt & non-object JSON are skipped in list_runs() and count_trials().
    storage.write_text("_ledger/runs/2026/01/corrupt.json", "{not-json")
    storage.write_text("_ledger/runs/2026/01/array.json", "[]")
    assert ledger.list_runs() == []
    assert ledger.count_trials("f1") == 0

    # 2b. Successful record_run creates a non-existent nested scratch_dir.
    nested_scratch = tmp_path / "missing_scratch" / "nested"
    ok_ledger = ExperimentLedger(storage, scratch_dir=nested_scratch)
    ok_entry = LedgerEntry(
        **{**entry.__dict__, "run_id": "20260101T000001Z-cafebabe"}
    )
    saved = ok_ledger.record_run(ok_entry, {"ok": True}, [], [])
    assert nested_scratch.is_dir()
    assert saved.run_id == ok_entry.run_id
    assert [r.run_id for r in ok_ledger.list_runs()] == [ok_entry.run_id]

    # 3. OPTIONS returns 405 Method Not Allowed.
    server = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(ledger))
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        req = urllib.request.Request(
            f"http://127.0.0.1:{server.server_address[1]}/api/runs", method="OPTIONS"
        )
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(req, timeout=5)
        assert exc_info.value.code == 405
    finally:
        server.shutdown()
        server.server_close()
        t.join(timeout=5)
