"""Generalized Combinatorial Purged Cross-Validation (CPCV) & Chronological Walk-Forward.

`CPCVPlan` and `select_cpcv_params` preserve the exact feasibility and tie-break logic
specified for `forup` backtesting across arbitrary dataset lengths and lookbacks.
"""

from __future__ import annotations

import datetime as dt
import itertools
import math
from collections.abc import Sequence
from dataclasses import dataclass

MIN_CPCV_BLOCKS = 4
MAX_CPCV_BLOCKS = 16

# Per-mode defaults: (max_splits, min_train_frac)
_MODE_DEFAULTS: dict[str, tuple[int, float]] = {
    "rules": (150, 0.55),
    "ml": (50, 0.62),
}


@dataclass(frozen=True)
class CPCVPlan:
    """Resolved cross-validation schedule returned by `select_cpcv_params`."""

    method: str  # "cpcv" | "chronological_walk_forward"
    n_blocks: int | None
    k_test: int | None
    right_embargo_td: int
    left_purge_td: int
    block_td: float | None
    splits: int | None
    oos_paths: int | None
    min_train_td: float | None
    min_train_frac: float | None
    block_survival: float | None
    reason: str

    @classmethod
    def walk_forward(
        cls,
        *,
        right_embargo_td: int,
        left_purge_td: int,
        reason: str,
    ) -> CPCVPlan:
        """Build a chronological walk-forward fallback plan with cleared CPCV fields."""
        return cls(
            method="chronological_walk_forward",
            n_blocks=None,
            k_test=None,
            right_embargo_td=right_embargo_td,
            left_purge_td=left_purge_td,
            block_td=None,
            splits=None,
            oos_paths=None,
            min_train_td=None,
            min_train_frac=None,
            block_survival=None,
            reason=reason,
        )


def _evaluate_candidate(
    *,
    total_td: int,
    n_blocks: int,
    k_test: int,
    embargo_td: int,
    purge_td: int,
    splits_cap: int,
    min_train_frac_req: float,
) -> tuple[tuple[int, float, int], CPCVPlan] | None:
    """Score one `(n_blocks, k_test)` CPCV choice, or return `None` if infeasible."""
    splits = math.comb(n_blocks, k_test)
    if splits > splits_cap:
        return None

    seam_loss = embargo_td + purge_td
    block_td = total_td / n_blocks
    block_survival = 1.0 - (seam_loss / block_td)

    # Worst-case alternating train/test boundaries across all C(N, k) splits.
    max_seams = min(k_test, n_blocks - k_test)
    min_train_td = (n_blocks - k_test) * block_td - max_seams * seam_loss
    train_frac = min_train_td / total_td
    if train_frac < min_train_frac_req:
        return None

    oos_paths = math.comb(n_blocks - 1, k_test - 1)
    plan = CPCVPlan(
        method="cpcv",
        n_blocks=n_blocks,
        k_test=k_test,
        right_embargo_td=embargo_td,
        left_purge_td=purge_td,
        block_td=round(block_td, 1),
        splits=splits,
        oos_paths=oos_paths,
        min_train_td=round(min_train_td, 1),
        min_train_frac=round(train_frac, 3),
        block_survival=round(block_survival, 3),
        reason="feasible_max_paths",
    )
    # Maximize stitched OOS paths, then worst-case train fraction, then larger blocks (smaller N).
    rank_key = (oos_paths, round(train_frac, 4), -n_blocks)
    return rank_key, plan


def select_cpcv_params(
    total_td: int,
    max_lookback_td: int,
    *,
    max_holding_td: int = 0,
    mode: str = "rules",  # "rules" | "ml"
    min_block_td: int = 60,
    min_block_survival: float = 0.50,
    vol_embargo_floor_td: int = 5,
    max_splits: int | None = None,
    min_train_frac: float | None = None,
) -> CPCVPlan:
    """Select optimal leak-free CPCV `(N, k)` for arbitrary dataset length and lookback.

    Falls back to `chronological_walk_forward` when no `(N, k)` satisfies the
    split-count cap, minimum training fraction, and per-block survival constraints.
    """
    if total_td <= 0:
        raise ValueError("total_td must be positive")
    if not (0.0 <= min_block_survival < 1.0):
        raise ValueError("min_block_survival must be in [0, 1)")
    if mode not in _MODE_DEFAULTS:
        raise ValueError(f"Unknown mode {mode!r}; expected one of {sorted(_MODE_DEFAULTS)}")

    # Right embargo clears indicator lookback and short-horizon volatility clustering after test;
    # left purge clears open training holds before test (0 for intraday-only exits).
    purge_td = max(0, int(max_holding_td))
    embargo_td = max(int(max_lookback_td), int(vol_embargo_floor_td), purge_td)
    seam_loss = embargo_td + purge_td

    default_max_splits, default_min_train_frac = _MODE_DEFAULTS[mode]
    splits_cap = max_splits if max_splits is not None else default_max_splits
    min_train_frac_req = min_train_frac if min_train_frac is not None else default_min_train_frac

    # Each block must be large enough that losing one seam leaves >= min_block_survival intact.
    eff_min_block = max(float(min_block_td), seam_loss / (1.0 - min_block_survival))
    max_n = min(MAX_CPCV_BLOCKS, int(total_td // eff_min_block))

    candidates = (
        result
        for n in range(MIN_CPCV_BLOCKS, max_n + 1)
        if 1.0 - (seam_loss / (total_td / n)) >= min_block_survival
        for k in range(2, n - 1)
        if (
            result := _evaluate_candidate(
                total_td=total_td,
                n_blocks=n,
                k_test=k,
                embargo_td=embargo_td,
                purge_td=purge_td,
                splits_cap=splits_cap,
                min_train_frac_req=min_train_frac_req,
            )
        )
        is not None
    )
    best = max(candidates, key=lambda item: item[0], default=None)
    if best is not None:
        return best[1]

    return CPCVPlan.walk_forward(
        right_embargo_td=embargo_td,
        left_purge_td=purge_td,
        reason=(
            f"No CPCV (N, k) keeps >= {min_train_frac_req:.0%} training and "
            f">= {min_block_survival:.0%} block survival "
            f"for total_td={total_td}, embargo+purge={seam_loss}td"
        ),
    )


@dataclass(frozen=True)
class CPCVSplit:
    split_id: int
    test_blocks: tuple[int, ...]
    train_indices: tuple[int, ...]
    test_indices: tuple[int, ...]
    train_dates: tuple[dt.date, ...]
    test_dates: tuple[dt.date, ...]
    purged_indices: tuple[int, ...]
    embargoed_indices: tuple[int, ...]


@dataclass(frozen=True)
class WalkForwardSplit:
    split_id: int
    train_indices: tuple[int, ...]
    test_indices: tuple[int, ...]
    train_dates: tuple[dt.date, ...]
    test_dates: tuple[dt.date, ...]
    purged_indices: tuple[int, ...]


def partition_blocks(total_td: int, n_blocks: int) -> list[tuple[int, int]]:
    """Partition `[0, total_td)` into `n_blocks` contiguous `[start, end)` ranges."""
    if n_blocks <= 0 or n_blocks > total_td:
        raise ValueError(f"Invalid n_blocks={n_blocks} for total_td={total_td}")
    base, rem = divmod(total_td, n_blocks)
    blocks: list[tuple[int, int]] = []
    cursor = 0
    for i in range(n_blocks):
        size = base + (1 if i < rem else 0)
        blocks.append((cursor, cursor + size))
        cursor += size
    return blocks


def build_cpcv_splits(
    trading_days: Sequence[dt.date],
    plan: CPCVPlan,
) -> list[CPCVSplit]:
    """Build all `C(N, k)` purged and embargoed CPCV splits."""
    if plan.method != "cpcv" or plan.n_blocks is None or plan.k_test is None:
        raise ValueError("build_cpcv_splits requires a CPCVPlan with method='cpcv'")

    total_td = len(trading_days)
    n_blocks = plan.n_blocks
    k_test = plan.k_test
    blocks = partition_blocks(total_td, n_blocks)
    purge = max(0, plan.left_purge_td)
    embargo = max(0, plan.right_embargo_td)

    splits: list[CPCVSplit] = []
    for split_id, test_blocks in enumerate(itertools.combinations(range(n_blocks), k_test)):
        test_set: set[int] = set()
        for b in test_blocks:
            b_start, b_end = blocks[b]
            test_set.update(range(b_start, b_end))

        purged: set[int] = set()
        embargoed: set[int] = set()
        for b in test_blocks:
            b_start, b_end = blocks[b]
            for idx in range(max(0, b_start - purge), b_start):
                if idx not in test_set:
                    purged.add(idx)
            for idx in range(b_end, min(total_td, b_end + embargo)):
                if idx not in test_set:
                    embargoed.add(idx)

        excluded = test_set | purged | embargoed
        train_indices = tuple(i for i in range(total_td) if i not in excluded)
        test_indices = tuple(sorted(test_set))
        splits.append(
            CPCVSplit(
                split_id=split_id,
                test_blocks=tuple(test_blocks),
                train_indices=train_indices,
                test_indices=test_indices,
                train_dates=tuple(trading_days[i] for i in train_indices),
                test_dates=tuple(trading_days[i] for i in test_indices),
                purged_indices=tuple(sorted(purged)),
                embargoed_indices=tuple(sorted(embargoed)),
            )
        )
    return splits


def reconstruct_cpcv_paths(
    splits: Sequence[CPCVSplit],
    n_blocks: int,
    k_test: int,
) -> list[list[tuple[int, int]]]:
    """Map `C(N, k)` CPCV splits into `C(N-1, k-1)` complete stitched OOS paths.

    Each returned path is a list of `(block_idx, split_id)` pairs ordered by `block_idx`,
    covering every block `0..n_blocks-1` exactly once.
    """
    expected_paths = math.comb(n_blocks - 1, k_test - 1)
    splits_for_block: list[list[int]] = [[] for _ in range(n_blocks)]
    for split in splits:
        for b in split.test_blocks:
            splits_for_block[b].append(split.split_id)

    for b, s_list in enumerate(splits_for_block):
        if len(s_list) != expected_paths:
            raise ValueError(
                f"Block {b} appears in {len(s_list)} splits, expected {expected_paths}"
            )

    paths: list[list[tuple[int, int]]] = []
    for p in range(expected_paths):
        paths.append([(b, splits_for_block[b][p]) for b in range(n_blocks)])
    return paths


def build_walk_forward_splits(
    trading_days: Sequence[dt.date],
    plan: CPCVPlan,
    *,
    min_train_td: int | None = None,
    test_block_td: int = 60,
    expanding: bool = True,
) -> list[WalkForwardSplit]:
    """Build chronological expanding or rolling walk-forward splits with left purge."""
    total_td = len(trading_days)
    if total_td < 2:
        return []
    purge = max(0, plan.left_purge_td)
    test_len = max(1, int(test_block_td))
    if min_train_td is None:
        if total_td <= test_len + purge + 1:
            test_len = max(1, (total_td - purge) // 2)
        min_train = max(1, min(total_td - test_len - purge, max(test_len, total_td // 2)))
    else:
        min_train = max(1, int(min_train_td))

    splits: list[WalkForwardSplit] = []
    cursor = min_train + purge
    split_id = 0
    while cursor < total_td:
        test_end = min(total_td, cursor + test_len)
        train_end = cursor - purge
        train_start = 0 if expanding else max(0, train_end - min_train)
        if train_end <= train_start:
            break
        train_indices = tuple(range(train_start, train_end))
        test_indices = tuple(range(cursor, test_end))
        purged_indices = tuple(range(train_end, cursor))
        splits.append(
            WalkForwardSplit(
                split_id=split_id,
                train_indices=train_indices,
                test_indices=test_indices,
                train_dates=tuple(trading_days[i] for i in train_indices),
                test_dates=tuple(trading_days[i] for i in test_indices),
                purged_indices=purged_indices,
            )
        )
        split_id += 1
        cursor = test_end
    return splits
