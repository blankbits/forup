"""Tests for generalized CPCV parameter selection, seam hygiene, paths, and walk-forward."""

from __future__ import annotations

import datetime as dt
import math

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

    short = select_cpcv_params(total_td=120, max_lookback_td=60, mode="rules")
    assert short.method == "chronological_walk_forward"
    assert short.n_blocks is None
    assert short.right_embargo_td == 60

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
