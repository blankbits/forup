"""Overfitting and multiple-testing statistical validation suite.

Implements:
- Probability of Backtest Overfitting (PBO) across CPCV splits (Bailey et al., 2014).
- Deflated Sharpe Ratio (DSR) with non-normality adjustment & effective trials
  (Bailey & López de Prado, 2014).
- Hansen's Superior Predictive Ability (SPA) test using stationary block bootstrap.
- Romano-Wolf stepdown multiple-testing adjusted p-values.
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy import stats as scipy_stats

from backtest_engine.metrics import summarize_distribution

_EULER_MASCHERONI = 0.5772156649015329


@dataclass(frozen=True)
class PBOResult:
    pbo: float
    median_logit: float
    logits: tuple[float, ...]
    oos_degradation_slope: float | None
    n_splits: int
    n_configs: int


@dataclass(frozen=True)
class DSRResult:
    sharpe_non_annualized: float
    sharpe_annualized: float
    expected_max_sr_non_annualized: float
    expected_max_sr_annualized: float
    dsr: float
    skewness: float
    kurtosis: float
    n_obs: int
    trial_count_m: int
    effective_trials_m_eff: float


@dataclass(frozen=True)
class SPAResult:
    test_statistic: float
    p_value_lower: float
    p_value_consistent: float
    p_value_upper: float
    best_model_index: int
    n_obs: int
    n_models: int
    n_bootstrap: int


@dataclass(frozen=True)
class RomanoWolfResult:
    adjusted_p_values: tuple[float, ...]
    test_statistics: tuple[float, ...]
    rejected_indices: tuple[int, ...]
    rejected_names: tuple[str, ...]
    alpha: float
    n_obs: int
    n_models: int
    n_bootstrap: int


def compute_pbo(
    is_scores: np.ndarray,
    oos_scores: np.ndarray,
) -> PBOResult:
    """Compute Probability of Backtest Overfitting across `(n_splits, n_configs)` matrices."""
    is_mat = np.asarray(is_scores, dtype=np.float64)
    oos_mat = np.asarray(oos_scores, dtype=np.float64)
    if is_mat.ndim != 2 or oos_mat.shape != is_mat.shape:
        raise ValueError("is_scores and oos_scores must be 2D arrays of matching shape")
    n_splits, n_configs = is_mat.shape
    if n_splits < 1 or n_configs < 2:
        raise ValueError("PBO requires at least 1 split and 2 strategy configurations")

    logits: list[float] = []
    chosen_is: list[float] = []
    chosen_oos: list[float] = []
    below_median = 0
    for s in range(n_splits):
        is_row = is_mat[s]
        oos_row = oos_mat[s]
        finite = np.isfinite(is_row) & np.isfinite(oos_row)
        n_valid = int(np.sum(finite))
        if n_valid < 2:
            raise ValueError(
                f"PBO split {s} has fewer than 2 finite (IS, OOS) strategy pairs ({n_valid})"
            )
        is_valid = is_row[finite]
        oos_valid = oos_row[finite]
        best_pos = int(np.argmax(is_valid))
        chosen_is.append(float(is_valid[best_pos]))
        chosen_oos.append(float(oos_valid[best_pos]))

        # Relative rank omega_bar in (0, 1): 1 = best OOS, -> 0 = worst OOS.
        ranks = scipy_stats.rankdata(oos_valid, method="average")
        eps_s = 1.0 / (n_valid + 1.0)
        omega = float(ranks[best_pos]) / float(n_valid + 1)
        omega = min(max(omega, eps_s), 1.0 - eps_s)
        logit = math.log(omega / (1.0 - omega))
        logits.append(logit)
        if logit <= 0.0:
            below_median += 1

    slope: float | None = None
    if len(chosen_is) >= 2 and float(np.std(chosen_is)) > 0.0:
        slope = float(np.polyfit(chosen_is, chosen_oos, 1)[0])

    return PBOResult(
        pbo=float(below_median) / float(n_splits),
        median_logit=float(np.median(logits)),
        logits=tuple(logits),
        oos_degradation_slope=slope,
        n_splits=n_splits,
        n_configs=n_configs,
    )


def estimate_effective_trials(return_matrix: np.ndarray) -> float:
    """Estimate effective independent trial count from correlation eigenvalues (Hansen/Lopez)."""
    mat = np.asarray(return_matrix, dtype=np.float64)
    if mat.ndim != 2 or mat.shape[0] < 2 or mat.shape[1] <= 1:
        return float(max(1, mat.shape[1] if mat.ndim == 2 else 1))
    stds = np.std(mat, axis=0, ddof=1)
    valid = mat[:, stds > 0.0]
    if valid.shape[1] <= 1:
        return 1.0
    corr = np.corrcoef(valid, rowvar=False)
    corr = np.asarray(
        np.nan_to_num(corr, nan=0.0, posinf=0.0, neginf=0.0),
        dtype=np.float64,
    )
    np.fill_diagonal(corr, 1.0)
    eigvals = np.linalg.eigvalsh(corr)
    eigvals = np.maximum(eigvals, 0.0)
    total = float(eigvals.sum())
    sq_sum = float((eigvals * eigvals).sum())
    if sq_sum <= 0.0:
        return float(valid.shape[1])
    # Participation ratio: 1 when all identical, K when all independent.
    return float(max(1.0, (total * total) / sq_sum))


def compute_deflated_sharpe_ratio(
    returns: np.ndarray,
    trial_count_m: int,
    *,
    effective_trials_m_eff: float | None = None,
    periods_per_year: float = 252.0,
) -> DSRResult:
    """Compute Bailey & López de Prado (2014) Deflated Sharpe Ratio (DSR)."""
    r = np.asarray(returns, dtype=np.float64)
    r = r[np.isfinite(r)]
    n = len(r)
    m_raw = max(1, int(trial_count_m))
    m_eff = float(max(1.0, effective_trials_m_eff if effective_trials_m_eff is not None else m_raw))
    if n < 3:
        return DSRResult(
            sharpe_non_annualized=0.0,
            sharpe_annualized=0.0,
            expected_max_sr_non_annualized=0.0,
            expected_max_sr_annualized=0.0,
            dsr=0.5,
            skewness=0.0,
            kurtosis=3.0,
            n_obs=n,
            trial_count_m=m_raw,
            effective_trials_m_eff=m_eff,
        )

    mean_r = float(np.mean(r))
    std_r = float(np.std(r, ddof=1))
    if float(np.ptp(r)) == 0.0 or std_r <= 1e-12 * max(1.0, abs(mean_r)):
        sr = 0.0
        skew = 0.0
        kurt = 3.0
    else:
        sr = mean_r / std_r
        skew = float(scipy_stats.skew(r, bias=False))
        kurt = float(scipy_stats.kurtosis(r, fisher=False, bias=False))
        if not (math.isfinite(skew) and math.isfinite(kurt)):
            skew = 0.0
            kurt = 3.0

    # Expected maximum SR across M_eff independent standard normal trials scaled by 1/sqrt(n-1).
    if m_eff <= 1.0:
        sr0 = 0.0
    else:
        z1 = float(scipy_stats.norm.ppf(1.0 - 1.0 / m_eff))
        z2 = float(scipy_stats.norm.ppf(1.0 - 1.0 / (m_eff * math.e)))
        sr_std_trials = 1.0 / math.sqrt(float(n - 1))
        sr0 = max(
            0.0,
            sr_std_trials * ((1.0 - _EULER_MASCHERONI) * z1 + _EULER_MASCHERONI * z2),
        )

    denom_sq = 1.0 - skew * sr + ((kurt - 1.0) / 4.0) * (sr * sr)
    if not math.isfinite(denom_sq):
        raise ValueError(f"Non-finite DSR denominator inputs (skew={skew}, kurt={kurt}, sr={sr})")
    denom = math.sqrt(max(1e-12, denom_sq))
    z_stat = (sr - sr0) * math.sqrt(float(n - 1)) / denom
    dsr = float(scipy_stats.norm.cdf(z_stat))

    ann = math.sqrt(periods_per_year)
    return DSRResult(
        sharpe_non_annualized=sr,
        sharpe_annualized=sr * ann,
        expected_max_sr_non_annualized=sr0,
        expected_max_sr_annualized=sr0 * ann,
        dsr=dsr,
        skewness=skew,
        kurtosis=kurt,
        n_obs=n,
        trial_count_m=m_raw,
        effective_trials_m_eff=m_eff,
    )


def _stationary_bootstrap_indices(
    n_obs: int,
    avg_block_len: float,
    rng: np.random.Generator,
) -> np.ndarray:
    """Generate one Politis-Romano stationary block bootstrap index array of length `n_obs`."""
    p = min(1.0, max(1e-6, 1.0 / max(1.0, avg_block_len)))
    idx = np.empty(n_obs, dtype=np.int64)
    idx[0] = int(rng.integers(0, n_obs))
    restarts = rng.random(n_obs - 1) < p
    random_starts = rng.integers(0, n_obs, size=n_obs - 1)
    for t in range(1, n_obs):
        if restarts[t - 1]:
            idx[t] = random_starts[t - 1]
        else:
            idx[t] = (idx[t - 1] + 1) % n_obs
    return idx


def _hac_omega_sq(series: np.ndarray, avg_block_len: float) -> float:
    """Politis-Romano / Hansen long-run variance estimator for stationary time series."""
    n = len(series)
    if n <= 1:
        return 0.0
    centered = series - np.mean(series)
    gamma_0 = float(np.dot(centered, centered)) / float(n)
    q = min(1.0, 1.0 / max(1.0, avg_block_len))
    max_lag = min(n - 1, max(1, int(math.ceil(5.0 / q))))
    omega_sq = gamma_0
    for k in range(1, max_lag + 1):
        gamma_k = float(np.dot(centered[:-k], centered[k:])) / float(n)
        weight = (1.0 - float(k) / float(n)) * ((1.0 - q) ** k) + (float(k) / float(n)) * (
            (1.0 - q) ** (n - k)
        )
        omega_sq += 2.0 * weight * gamma_k
    return max(omega_sq, 1e-18)


def _normalize_diff_matrix(differentials: np.ndarray) -> np.ndarray:
    mat = np.asarray(differentials, dtype=np.float64)
    if mat.ndim == 1:
        mat = mat[:, None]
    if mat.ndim != 2 or mat.shape[0] < 2 or mat.shape[1] < 1:
        raise ValueError("differentials must be a 2D array with shape (n_obs >= 2, n_models >= 1)")
    if not np.all(np.isfinite(mat)):
        raise ValueError("differentials must contain only finite values")
    return mat


def compute_hansen_spa(
    differentials: np.ndarray,
    *,
    n_bootstrap: int = 1000,
    avg_block_len: float = 10.0,
    seed: int = 42,
) -> SPAResult:
    """Compute Hansen's (2005) Superior Predictive Ability test (`H0: max_k E[d_k] <= 0`)."""
    d_mat = _normalize_diff_matrix(differentials)
    n_obs, n_models = d_mat.shape
    means = np.mean(d_mat, axis=0)
    omega = np.array(
        [math.sqrt(_hac_omega_sq(d_mat[:, k], avg_block_len)) for k in range(n_models)],
        dtype=np.float64,
    )
    sqrt_n = math.sqrt(float(n_obs))
    t_vals = (sqrt_n * means) / omega
    best_idx = int(np.argmax(t_vals))
    t_spa = float(max(0.0, float(np.max(t_vals))))

    # Hansen (2005) recentering offsets added to (b_means - means).
    threshold = (
        -omega
        * math.sqrt(2.0 * math.log(max(math.e, math.log(max(math.e, float(n_obs))))))
        / sqrt_n
    )
    recenter_offsets = {
        "lower": np.minimum(means, 0.0),
        "consistent": np.where(means >= threshold, 0.0, means),
        "upper": np.zeros(n_models, dtype=np.float64),
    }

    rng = np.random.default_rng(seed)
    boot_counts = {"lower": 0, "consistent": 0, "upper": 0}
    for _ in range(n_bootstrap):
        b_idx = _stationary_bootstrap_indices(n_obs, avg_block_len, rng)
        b_means = np.mean(d_mat[b_idx], axis=0)
        base = b_means - means
        for label, offset in recenter_offsets.items():
            t_b = float(max(0.0, float(np.max((sqrt_n * (base + offset)) / omega))))
            if t_b >= t_spa:
                boot_counts[label] += 1

    denom = float(n_bootstrap + 1)
    return SPAResult(
        test_statistic=t_spa,
        p_value_lower=float(boot_counts["lower"] + 1) / denom,
        p_value_consistent=float(boot_counts["consistent"] + 1) / denom,
        p_value_upper=float(boot_counts["upper"] + 1) / denom,
        best_model_index=best_idx,
        n_obs=n_obs,
        n_models=n_models,
        n_bootstrap=n_bootstrap,
    )


def compute_romano_wolf_stepdown(
    differentials: np.ndarray,
    *,
    model_names: Sequence[str] | None = None,
    alpha: float = 0.05,
    n_bootstrap: int = 1000,
    avg_block_len: float = 10.0,
    seed: int = 42,
) -> RomanoWolfResult:
    """Compute Romano-Wolf (2005) stepdown max-t adjusted p-values (one-sided `E[d_k] > 0`)."""
    d_mat = _normalize_diff_matrix(differentials)
    n_obs, n_models = d_mat.shape
    names = (
        tuple(str(x) for x in model_names)
        if model_names is not None
        else tuple(f"model_{i}" for i in range(n_models))
    )
    if len(names) != n_models:
        raise ValueError("model_names length must match number of columns in differentials")

    means = np.mean(d_mat, axis=0)
    omega = np.array(
        [math.sqrt(_hac_omega_sq(d_mat[:, k], avg_block_len)) for k in range(n_models)],
        dtype=np.float64,
    )
    sqrt_n = math.sqrt(float(n_obs))
    t_obs = (sqrt_n * means) / omega

    rng = np.random.default_rng(seed)
    t_boot = np.empty((n_bootstrap, n_models), dtype=np.float64)
    for b in range(n_bootstrap):
        b_idx = _stationary_bootstrap_indices(n_obs, avg_block_len, rng)
        b_means = np.mean(d_mat[b_idx], axis=0)
        t_boot[b] = (sqrt_n * (b_means - means)) / omega

    # Order hypotheses descending by observed t-statistic and enforce monotone p-values.
    order = np.argsort(-t_obs)
    adj_p = np.ones(n_models, dtype=np.float64)
    running_max_p = 0.0
    for pos, idx in enumerate(order):
        remaining = order[pos:]
        max_boot = np.max(t_boot[:, remaining], axis=1)
        raw_p = float(np.sum(max_boot >= t_obs[idx]) + 1) / float(n_bootstrap + 1)
        running_max_p = max(running_max_p, raw_p)
        adj_p[idx] = min(1.0, running_max_p)

    rejected = tuple(int(i) for i in range(n_models) if adj_p[i] < alpha)
    rejected_names = tuple(names[i] for i in rejected)

    return RomanoWolfResult(
        adjusted_p_values=tuple(float(x) for x in adj_p),
        test_statistics=tuple(float(x) for x in t_obs),
        rejected_indices=rejected,
        rejected_names=rejected_names,
        alpha=alpha,
        n_obs=n_obs,
        n_models=n_models,
        n_bootstrap=n_bootstrap,
    )


def aggregate_path_dsr(results: Sequence[DSRResult]) -> dict[str, Any]:
    """Aggregate per-path `DSRResult` objects across CPCV paths using medians."""
    if not results:
        raise ValueError("aggregate_path_dsr requires at least one DSRResult")
    return {
        "sharpe_non_annualized": float(np.median([r.sharpe_non_annualized for r in results])),
        "sharpe_annualized": float(np.median([r.sharpe_annualized for r in results])),
        "expected_max_sr_non_annualized": float(
            np.median([r.expected_max_sr_non_annualized for r in results])
        ),
        "expected_max_sr_annualized": float(
            np.median([r.expected_max_sr_annualized for r in results])
        ),
        "dsr": float(np.median([r.dsr for r in results])),
        "skewness": float(np.median([r.skewness for r in results])),
        "kurtosis": float(np.median([r.kurtosis for r in results])),
        "n_obs": results[0].n_obs,
        "trial_count_m": results[0].trial_count_m,
        "effective_trials_m_eff": float(np.median([r.effective_trials_m_eff for r in results])),
        "aggregation": "cpcv_path_median",
        "path_distribution": {
            "n_paths": len(results),
            "dsr": summarize_distribution([r.dsr for r in results]),
            "sharpe_annualized": summarize_distribution([r.sharpe_annualized for r in results]),
            "effective_trials_m_eff": summarize_distribution(
                [r.effective_trials_m_eff for r in results]
            ),
            "by_path": [
                {
                    "path_id": path_id,
                    "dsr": r.dsr,
                    "sharpe_annualized": r.sharpe_annualized,
                    "expected_max_sr_annualized": r.expected_max_sr_annualized,
                    "effective_trials_m_eff": r.effective_trials_m_eff,
                }
                for path_id, r in enumerate(results)
            ],
        },
    }


def aggregate_path_spa(results: Sequence[SPAResult]) -> dict[str, Any]:
    """Aggregate per-path Hansen `SPAResult` objects across CPCV paths using medians."""
    if not results:
        raise ValueError("aggregate_path_spa requires at least one SPAResult")
    counts = Counter(r.best_model_index for r in results)
    modal_best_idx = min(counts.keys(), key=lambda idx: (-counts[idx], idx))
    return {
        "test_statistic": float(np.median([r.test_statistic for r in results])),
        "p_value_lower": float(np.median([r.p_value_lower for r in results])),
        "p_value_consistent": float(np.median([r.p_value_consistent for r in results])),
        "p_value_upper": float(np.median([r.p_value_upper for r in results])),
        "best_model_index": int(modal_best_idx),
        "n_obs": results[0].n_obs,
        "n_models": results[0].n_models,
        "n_bootstrap": results[0].n_bootstrap,
        "aggregation": "cpcv_path_median",
        "path_distribution": {
            "n_paths": len(results),
            "test_statistic": summarize_distribution([r.test_statistic for r in results]),
            "p_value_consistent": summarize_distribution([r.p_value_consistent for r in results]),
            "by_path": [
                {
                    "path_id": path_id,
                    "test_statistic": r.test_statistic,
                    "p_value_lower": r.p_value_lower,
                    "p_value_consistent": r.p_value_consistent,
                    "p_value_upper": r.p_value_upper,
                    "best_model_index": r.best_model_index,
                }
                for path_id, r in enumerate(results)
            ],
        },
    }


def aggregate_path_romano_wolf(
    results: Sequence[RomanoWolfResult],
    model_names: Sequence[str],
) -> dict[str, Any]:
    """Aggregate per-path `RomanoWolfResult` objects across CPCV paths using medians."""
    if not results:
        raise ValueError("aggregate_path_romano_wolf requires at least one RomanoWolfResult")
    names = tuple(str(x) for x in model_names)
    n_models = results[0].n_models
    if len(names) != n_models:
        raise ValueError("model_names length must match RomanoWolfResult.n_models")
    alpha = results[0].alpha
    med_adj_p = tuple(
        float(np.median([r.adjusted_p_values[m] for r in results])) for m in range(n_models)
    )
    med_t_stats = tuple(
        float(np.median([r.test_statistics[m] for r in results])) for m in range(n_models)
    )
    rejected = tuple(int(m) for m in range(n_models) if med_adj_p[m] < alpha)
    rejected_names = tuple(names[m] for m in rejected)
    n_paths = len(results)
    rejection_rate_by_model = {
        names[m]: float(sum(1 for r in results if m in r.rejected_indices)) / float(n_paths)
        for m in range(n_models)
    }
    adjusted_p_by_model = {
        names[m]: summarize_distribution([r.adjusted_p_values[m] for r in results])
        for m in range(n_models)
    }
    return {
        "adjusted_p_values": med_adj_p,
        "test_statistics": med_t_stats,
        "rejected_indices": rejected,
        "rejected_names": rejected_names,
        "alpha": alpha,
        "n_obs": results[0].n_obs,
        "n_models": n_models,
        "n_bootstrap": results[0].n_bootstrap,
        "aggregation": "cpcv_path_median",
        "path_distribution": {
            "n_paths": n_paths,
            "rejection_rate_by_model": rejection_rate_by_model,
            "adjusted_p_by_model": adjusted_p_by_model,
            "by_path": [
                {
                    "path_id": path_id,
                    "adjusted_p_values": r.adjusted_p_values,
                    "test_statistics": r.test_statistics,
                    "rejected_indices": r.rejected_indices,
                    "rejected_names": r.rejected_names,
                }
                for path_id, r in enumerate(results)
            ],
        },
    }
