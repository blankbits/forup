"""Tests for generalized CPCV parameter selection, seam hygiene, paths, and walk-forward."""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Sequence
from pathlib import Path

import pytest

from backtest_engine.cv import (
    build_cpcv_splits,
    build_walk_forward_splits,
    reconstruct_cpcv_paths,
    select_cpcv_params,
)


def _fake_days(n: int) -> list[dt.date]:
    base = dt.date(2021, 1, 4)
    return [base + dt.timedelta(days=i) for i in range(n)]


def test_select_cpcv_params_2021_2024_rules_and_ml() -> None:
    p_rules = select_cpcv_params(total_td=1004, max_lookback_td=60, mode="rules")
    assert p_rules.method == "cpcv"
    assert p_rules.right_embargo_td == 60
    assert p_rules.left_purge_td == 0
    assert p_rules.n_blocks is not None and p_rules.k_test is not None
    assert p_rules.splits == math.comb(p_rules.n_blocks, p_rules.k_test)
    assert p_rules.oos_paths == math.comb(p_rules.n_blocks - 1, p_rules.k_test - 1)
    assert (p_rules.splits or 0) <= 150
    assert (p_rules.min_train_frac or 0.0) >= 0.55

    p_ml = select_cpcv_params(total_td=1004, max_lookback_td=60, mode="ml")
    assert p_ml.method == "cpcv"
    assert (p_ml.splits or 0) <= 50
    assert (p_ml.min_train_frac or 0.0) >= 0.62


def test_select_cpcv_params_fallback_and_validation() -> None:
    with pytest.raises(ValueError):
        select_cpcv_params(total_td=0, max_lookback_td=20)
    with pytest.raises(ValueError, match="min_block_survival"):
        select_cpcv_params(total_td=1004, max_lookback_td=60, min_block_survival=1.0)
    with pytest.raises(ValueError, match="Unknown mode"):
        select_cpcv_params(total_td=1004, max_lookback_td=60, mode="invalid")

    p_rules = select_cpcv_params(total_td=1004, max_lookback_td=60, mode="rules")
    assert (
        p_rules.n_blocks,
        p_rules.k_test,
        p_rules.block_td,
        p_rules.splits,
        p_rules.oos_paths,
        p_rules.min_train_td,
        p_rules.min_train_frac,
        p_rules.block_survival,
    ) == (8, 2, 125.5, 28, 7, 633.0, 0.63, 0.522)

    p_ml = select_cpcv_params(total_td=1004, max_lookback_td=60, mode="ml")
    assert (p_ml.n_blocks, p_ml.k_test, p_ml.splits, p_ml.oos_paths) == (8, 2, 28, 7)

    short = select_cpcv_params(total_td=120, max_lookback_td=60, mode="rules")
    assert short.method == "chronological_walk_forward"
    assert short.n_blocks is None
    assert short.right_embargo_td == 60
    assert (
        short.reason == "No CPCV (N, k) keeps >= 55% training and >= 50% block survival "
        "for total_td=120, embargo+purge=60td"
    )

    # Embargo floor applies when lookback < vol_embargo_floor_td.
    fl = select_cpcv_params(total_td=1004, max_lookback_td=1, vol_embargo_floor_td=5)
    assert fl.right_embargo_td == 5


def test_cpcv_splits_enforce_purge_and_embargo_seams() -> None:
    days = _fake_days(600)
    plan = select_cpcv_params(
        total_td=len(days), max_lookback_td=20, max_holding_td=3, mode="rules"
    )
    assert plan.method == "cpcv"
    assert plan.n_blocks is not None and plan.k_test is not None

    splits = build_cpcv_splits(days, plan)
    assert len(splits) == plan.splits
    for sp in splits:
        train_set = set(sp.train_indices)
        test_set = set(sp.test_indices)
        assert not (train_set & test_set)
        assert not (train_set & set(sp.purged_indices))
        assert not (train_set & set(sp.embargoed_indices))
        # Every training index before a test index must clear left_purge_td;
        # every training index after a test index must clear right_embargo_td.
        for t_idx in sp.test_indices:
            for tr_idx in sp.train_indices:
                if tr_idx < t_idx:
                    assert t_idx - tr_idx > plan.left_purge_td
                else:
                    assert tr_idx - t_idx > plan.right_embargo_td

    paths = reconstruct_cpcv_paths(splits, plan.n_blocks, plan.k_test)
    assert len(paths) == plan.oos_paths
    for path in paths:
        blocks_covered = [b for b, _ in path]
        assert blocks_covered == list(range(plan.n_blocks))


def test_walk_forward_splits_enforce_purge() -> None:
    days = _fake_days(240)
    plan = select_cpcv_params(total_td=len(days), max_lookback_td=60, max_holding_td=5)
    wf = build_walk_forward_splits(days, plan, min_train_td=100, test_block_td=40, expanding=True)
    assert len(wf) >= 2
    for sp in wf:
        assert max(sp.train_indices) + plan.left_purge_td < min(sp.test_indices)
        assert len(sp.purged_indices) == plan.left_purge_td


def test_cpcv_option_a_per_path_evaluation_and_artifacts(tmp_path: Path) -> None:
    """E2E CPCV test verifying Option A per-path evaluation, no trade inflation, and artifacts."""
    import json

    import duckdb
    from conftest import populate_synthetic_day
    from forup_lake.calendar import NS_PER_SECOND, session_info, trading_days_in_range
    from forup_lake.storage import create_storage_backend
    from stubs import FixedSideStub

    from backtest_engine.config import CVDefaultsConfig, EngineConfig, StorageConfig
    from backtest_engine.data import DaySlice, MarketDataLoader
    from backtest_engine.ledger import ExperimentLedger
    from backtest_engine.runner import BacktestRunner
    from backtest_engine.strategy import FixedHorizonExit, FoldContext, OrderIntent

    lake_root = tmp_path / "lake"
    days = trading_days_in_range(dt.date(2024, 1, 2), dt.date(2024, 1, 18))[:12]
    assert len(days) == 12
    for d_idx, day in enumerate(days):
        sess = session_info(day)
        sig_ts = sess.rth_open_ts_ns + 600 * NS_PER_SECOND
        e_ts = sig_ts + NS_PER_SECOND
        x_ts = e_ts + 60 * NS_PER_SECOND
        delta = 0.50 if d_idx % 2 == 0 else -0.20
        populate_synthetic_day(
            lake_root,
            day,
            candidates=[
                {
                    "event_id": f"{day.isoformat()}-AAA-1",
                    "composite_figi": "BBG000AAA",
                    "ticker": "AAA",
                    "signal_ts_ns": sig_ts,
                    "sec_since_open": 600,
                    "level_side": "high",
                    "has_later_corrected_trade": False,
                }
            ],
            quote_rows=[
                ("AAA", e_ts, e_ts, 99.98, 100.02, 100, 100, False),
                ("AAA", x_ts, x_ts, 100.00 + delta - 0.02, 100.00 + delta + 0.02, 100, 100, False),
            ],
            bench_ret_per_s=0.0,
        )

    cfg = EngineConfig(
        storage=StorageConfig(
            root_uri=str(lake_root),
            massive_uri=str(lake_root / "massive"),
            derived_uri=str(lake_root / "derived"),
            signals_uri=str(lake_root / "signals"),
            experiments_uri=str(lake_root / "experiments"),
        ),
        cv=CVDefaultsConfig(min_block_td=2, vol_embargo_floor_td=0),
    )

    class SplitDependentStub:
        strategy_id = "stateful_split"
        family_id = "fam_cpcv"
        version = "0.1"
        max_lookback_td = 0
        max_holding_td = 0

        def params(self) -> dict[str, object]:
            return {"kind": "split_dependent"}

        def fit(self, train_slices: Sequence[DaySlice], fold_ctx: FoldContext) -> int:
            # Split 0 acts as an outlier (flips short); later splits stay long.
            assert train_slices
            return -1 if fold_ctx.fold_id == 0 else 1

        def generate_intents(self, day_slice: DaySlice, state: int) -> list[OrderIntent]:
            out: list[OrderIntent] = []
            for row in day_slice.candidates:
                out.append(
                    OrderIntent(
                        event_id=str(row["event_id"]),
                        trading_date=day_slice.trading_date,
                        composite_figi=str(row["composite_figi"]),
                        ticker=str(row["ticker"]),
                        signal_ts_ns=int(row["signal_ts_ns"]),
                        side=state,  # type: ignore[arg-type]
                        exit_spec=FixedHorizonExit(60),
                    )
                )
            return out

    massive = create_storage_backend(cfg.storage.resolved_massive_uri())
    derived = create_storage_backend(cfg.storage.resolved_derived_uri())
    signals = create_storage_backend(cfg.storage.resolved_signals_uri())
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    loader = MarketDataLoader(cfg, massive, derived, signals)
    ledger = ExperimentLedger(experiments, cfg.parquet)
    runner = BacktestRunner(cfg, loader, ledger=ledger)

    # 12 days, min_block_td=2, lookback=0, embargo=0 => N=6, k=2, splits=15, oos_paths=5.
    res = runner.run_cv(
        [
            FixedSideStub(
                strategy_id="stateless_long", family_id="fam_cpcv", max_lookback_td=0, side=1
            ),
            SplitDependentStub(),
        ],
        days[0],
        days[-1],
        n_bootstrap=40,
    )
    assert res.plan.method == "cpcv"
    assert res.plan.n_blocks == 6
    assert res.plan.k_test == 2
    assert res.plan.splits == 15
    assert res.plan.oos_paths == 5

    r_stateless = res.reports["stateless_long"]
    r_stateful = res.reports["stateful_split"]

    # Headline metrics are single-path scale (12 trades, NOT 5 * 12 = 60).
    assert r_stateless.aggregation_scope == "cpcv_path_median"
    assert r_stateless.audit.all_rows.trade_weighted.combined.raw.n_trades == 12
    assert r_stateless.ledger_entry is not None
    assert r_stateless.ledger_entry.headline_metrics["aggregation_scope"] == "cpcv_path_median"
    assert r_stateless.ledger_entry.headline_metrics["cpcv_n_paths"] == 5

    # Every reconstructed path has unique (trading_date, event_id) entries.
    for path_id in range(5):
        p_trades = r_stateless.trades_for_path(path_id)
        assert len(p_trades) == 12
        keys = {(t.fill.trading_date, t.fill.event_id) for t in p_trades}
        assert len(keys) == 12
        assert all(t.path_id == path_id and t.split_id is not None for t in p_trades)

    # Stats run on all 5 paths and reflect across-path medians, not outlier path_id == 0.
    st_summary = r_stateful.stats_summary
    assert st_summary["dsr_residual"]["aggregation"] == "cpcv_path_median"
    assert st_summary["hansen_spa"]["aggregation"] == "cpcv_path_median"
    assert st_summary["romano_wolf"]["aggregation"] == "cpcv_path_median"
    assert len(st_summary["dsr_residual"]["path_distribution"]["by_path"]) == 5
    assert len(st_summary["hansen_spa"]["path_distribution"]["by_path"]) == 5
    assert len(st_summary["romano_wolf"]["path_distribution"]["by_path"]) == 5

    path_by_id = {p["path_id"]: p for p in st_summary["cpcv_path_summary"]["by_path"]}
    assert len(path_by_id) == 5
    sr_dist = st_summary["cpcv_path_summary"]["trade_weighted"]["market_residual"][
        "sharpe_annualized"
    ]
    assert sr_dist["n"] == 5
    assert sr_dist["min"] <= sr_dist["q25"] <= sr_dist["median"] <= sr_dist["q75"] <= sr_dist["max"]
    # Path 0 uses split 0 (flipped short on blocks 0 & 1), so its Sharpe differs from median.
    assert path_by_id[0]["residual_sharpe"] != pytest.approx(sr_dist["median"])

    # Strict JSON round-trip check.
    json.dumps(r_stateful.to_dict(), allow_nan=False)

    # Verify Parquet artifacts on disk: trades.parquet, daily_returns.parquet, cv_paths.parquet.
    entry = r_stateful.ledger_entry
    assert entry is not None and entry.cv_paths_rel_path is not None
    exp_root = lake_root / "experiments"
    con = duckdb.connect(database=":memory:")
    try:
        t_rows = con.execute(
            f"SELECT COUNT(*), COUNT(DISTINCT path_id), COUNT(path_id), COUNT(split_id) "
            f"FROM read_parquet('{exp_root / entry.trades_rel_path}')"
        ).fetchone()
        assert t_rows == (60, 5, 60, 60)

        d_rows = con.execute(
            f"SELECT COUNT(*), SUM(n_trades) "
            f"FROM read_parquet('{exp_root / entry.daily_returns_rel_path}')"
        ).fetchone()
        assert d_rows == (12, 12)

        cv_desc = con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{exp_root / entry.cv_paths_rel_path}')"
        ).fetchall()
        cv_cols = {r[0] for r in cv_desc}
        assert {"raw_ew", "ebta_ew", "residual_ew", "n_trades"}.issubset(cv_cols)
        cv_count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{exp_root / entry.cv_paths_rel_path}')"
        ).fetchone()
        assert cv_count == (60,)
    finally:
        con.close()


def test_select_cpcv_params_embargo_covers_max_holding_td() -> None:
    plan = select_cpcv_params(
        total_td=1004,
        max_lookback_td=2,
        max_holding_td=10,
        vol_embargo_floor_td=5,
    )
    assert plan.left_purge_td == 10
    assert plan.right_embargo_td == 10
