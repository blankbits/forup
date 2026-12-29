"""Tests for PBO, Deflated Sharpe Ratio, Hansen SPA, and Romano-Wolf stepdown."""

from __future__ import annotations

import numpy as np
import pytest

from backtest_engine.stats import (
    compute_deflated_sharpe_ratio,
    compute_hansen_spa,
    compute_pbo,
    compute_romano_wolf_stepdown,
    estimate_effective_trials,
)


def test_pbo_distinguishes_good_vs_overfit_and_validates_shape() -> None:
    with pytest.raises(ValueError):
        compute_pbo(np.ones((4, 1)), np.ones((4, 1)))

    # True best IS config is also best OOS -> PBO = 0.0
    is_good = np.array([[2.0, 0.5, 0.1], [2.1, 0.4, 0.0], [1.9, 0.3, -0.2]])
    oos_good = np.array([[1.8, 0.4, -0.1], [1.7, 0.2, 0.0], [1.6, 0.1, -0.3]])
    res_good = compute_pbo(is_good, oos_good)
    assert res_good.pbo == pytest.approx(0.0)
    assert res_good.median_logit > 0.0

    # Best IS config consistently finishes worst OOS -> PBO = 1.0
    is_bad = np.array([[2.0, 0.5, 0.1], [2.1, 0.4, 0.0], [1.9, 0.3, -0.2]])
    oos_bad = np.array([[-1.5, 0.4, 1.1], [-1.7, 0.2, 1.0], [-1.6, 0.1, 1.3]])
    res_bad = compute_pbo(is_bad, oos_bad)
    assert res_bad.pbo == pytest.approx(1.0)
    assert res_bad.median_logit < 0.0


def test_pbo_handles_nan_and_inf_entries() -> None:
    is_mat = np.array([[np.nan, 2.0, 0.5], [1.5, np.inf, 0.2]])
    oos_mat = np.array([[10.0, 1.8, 0.4], [1.2, -5.0, 0.1]])
    res = compute_pbo(is_mat, oos_mat)
    assert res.pbo == pytest.approx(0.0)
    assert res.n_splits == 2
    assert np.all(np.isfinite(res.logits))

    with pytest.raises(ValueError, match="fewer than 2 finite"):
        compute_pbo(np.array([[1.0, np.nan]]), np.array([[1.0, 0.5]]))


def test_dsr_monotonically_decreases_with_trial_count() -> None:
    rng = np.random.default_rng(7)
    returns = rng.normal(loc=0.001, scale=0.01, size=252)
    d1 = compute_deflated_sharpe_ratio(returns, trial_count_m=1)
    d10 = compute_deflated_sharpe_ratio(returns, trial_count_m=10)
    d200 = compute_deflated_sharpe_ratio(returns, trial_count_m=200)
    assert d1.dsr > d10.dsr > d200.dsr
    assert d1.expected_max_sr_non_annualized == pytest.approx(0.0)

    # Identical columns -> M_eff == 1.0; orthogonal noise -> M_eff close to K.
    dup = np.column_stack([returns, returns, returns])
    assert estimate_effective_trials(dup) == pytest.approx(1.0, abs=1e-6)
    indep = rng.normal(0.0, 0.01, size=(500, 4))
    assert estimate_effective_trials(indep) > 3.5


def test_hansen_spa_and_romano_wolf() -> None:
    rng = np.random.default_rng(123)
    noise = rng.normal(0.0, 0.01, size=(300, 3))
    strong = noise.copy()
    strong[:, 0] += 0.003  # clear ~4.7 annualized SR alpha

    spa_strong = compute_hansen_spa(strong, n_bootstrap=400, avg_block_len=5.0, seed=42)
    spa_noise = compute_hansen_spa(noise, n_bootstrap=400, avg_block_len=5.0, seed=42)
    assert spa_strong.p_value_consistent < 0.05
    assert spa_strong.best_model_index == 0
    assert spa_noise.p_value_consistent > 0.10

    rw = compute_romano_wolf_stepdown(
        strong,
        model_names=("alpha", "noise_a", "noise_b"),
        alpha=0.05,
        n_bootstrap=400,
        avg_block_len=5.0,
        seed=42,
    )
    assert "alpha" in rw.rejected_names
    assert rw.adjusted_p_values[0] < 0.05
    assert rw.adjusted_p_values[0] <= rw.adjusted_p_values[1]
    assert rw.adjusted_p_values[0] <= rw.adjusted_p_values[2]


def test_aggregate_path_stats_helpers() -> None:
    from backtest_engine.stats import (
        DSRResult,
        RomanoWolfResult,
        SPAResult,
        aggregate_path_dsr,
        aggregate_path_romano_wolf,
        aggregate_path_spa,
    )

    with pytest.raises(ValueError):
        aggregate_path_dsr([])
    with pytest.raises(ValueError):
        aggregate_path_spa([])
    with pytest.raises(ValueError):
        aggregate_path_romano_wolf([], ["a"])

    dsrs = [
        DSRResult(0.1, 1.5, 0.01, 0.1, 0.90, 0.1, 3.0, 20, 3, 2.0),
        DSRResult(0.2, 3.0, 0.01, 0.1, 0.70, 0.0, 3.2, 20, 3, 1.5),
        DSRResult(0.3, 4.5, 0.01, 0.1, 0.80, -0.1, 3.4, 20, 3, 2.5),
    ]
    dsr_agg = aggregate_path_dsr(dsrs)
    assert dsr_agg["aggregation"] == "cpcv_path_median"
    assert dsr_agg["dsr"] == pytest.approx(0.80)
    assert dsr_agg["sharpe_annualized"] == pytest.approx(3.0)
    assert dsr_agg["effective_trials_m_eff"] == pytest.approx(2.0)
    assert dsr_agg["n_obs"] == 20
    assert dsr_agg["trial_count_m"] == 3
    assert len(dsr_agg["path_distribution"]["by_path"]) == 3

    spas = [
        SPAResult(2.0, 0.02, 0.03, 0.05, 1, 20, 2, 100),
        SPAResult(1.0, 0.10, 0.20, 0.25, 0, 20, 2, 100),
        SPAResult(3.0, 0.01, 0.01, 0.02, 1, 20, 2, 100),
    ]
    spa_agg = aggregate_path_spa(spas)
    assert spa_agg["aggregation"] == "cpcv_path_median"
    assert spa_agg["test_statistic"] == pytest.approx(2.0)
    assert spa_agg["p_value_consistent"] == pytest.approx(0.03)
    assert spa_agg["best_model_index"] == 1
    assert len(spa_agg["path_distribution"]["by_path"]) == 3

    rws = [
        RomanoWolfResult((0.02, 0.40), (2.5, 0.5), (0,), ("alpha",), 0.05, 20, 2, 100),
        RomanoWolfResult((0.04, 0.30), (2.0, 0.7), (0,), ("alpha",), 0.05, 20, 2, 100),
        RomanoWolfResult((0.20, 0.50), (1.0, 0.2), (), (), 0.05, 20, 2, 100),
    ]
    rw_agg = aggregate_path_romano_wolf(rws, ["alpha", "noise"])
    assert rw_agg["aggregation"] == "cpcv_path_median"
    assert rw_agg["adjusted_p_values"] == pytest.approx((0.04, 0.40))
    assert rw_agg["rejected_names"] == ("alpha",)
    assert rw_agg["path_distribution"]["rejection_rate_by_model"] == pytest.approx(
        {"alpha": 2.0 / 3.0, "noise": 0.0}
    )
    assert len(rw_agg["path_distribution"]["by_path"]) == 3

    with pytest.raises(ValueError, match="model_names length"):
        aggregate_path_romano_wolf(rws, ["only_one"])


def test_dsr_handles_constant_returns_and_non_finite_moments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backtest_engine.stats as stats_mod
    from backtest_engine.metrics import compute_metric_bundle
    from backtest_engine.runner import _series_sharpe

    const = np.full(10, 0.001, dtype=float)
    res_const = compute_deflated_sharpe_ratio(const, trial_count_m=1)
    assert res_const.sharpe_annualized == 0.0
    assert res_const.skewness == 0.0
    assert res_const.kurtosis == 3.0
    assert _series_sharpe(const) == 0.0
    assert (
        compute_metric_bundle([], [], view="raw", aggregation="trade_weighted").sharpe_annualized
        is None
    )

    monkeypatch.setattr(stats_mod.scipy_stats, "skew", lambda *_a, **_kw: float("nan"))
    sample = np.array([0.01, -0.02, 0.015, 0.005, -0.01], dtype=float)
    res_fb = compute_deflated_sharpe_ratio(sample, trial_count_m=1)
    assert res_fb.skewness == 0.0
    assert res_fb.kurtosis == 3.0


def test_dsr_clamps_negative_sr0_and_spa_rejects_non_finite() -> None:
    sample = np.array([0.01, -0.005, 0.008, 0.002, -0.001, 0.004], dtype=float)
    res = compute_deflated_sharpe_ratio(sample, trial_count_m=2, effective_trials_m_eff=1.1)
    assert res.expected_max_sr_non_annualized >= 0.0
    assert res.expected_max_sr_annualized >= 0.0

    bad = np.array([[0.01, float("nan")], [0.02, 0.01]], dtype=float)
    with pytest.raises(ValueError, match="finite"):
        compute_hansen_spa(bad, n_bootstrap=10)
