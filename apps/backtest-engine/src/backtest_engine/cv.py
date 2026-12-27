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


@dataclass(frozen=True)
class CPCVPlan:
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
    """Select optimal leak-free CPCV (N, k) for arbitrary dataset length and lookback."""
    if total_td <= 0:
        raise ValueError("total_td must be positive")

    embargo = max(int(max_lookback_td), int(vol_embargo_floor_td))
    purge = max(0, int(max_holding_td))
    seam_loss = embargo + purge

    s_cap = max_splits if max_splits is not None else (150 if mode == "rules" else 50)
    f_min = min_train_frac if min_train_frac is not None else (0.55 if mode == "rules" else 0.62)

    eff_min_block = max(float(min_block_td), seam_loss / (1.0 - min_block_survival))
    max_n = min(16, int(total_td // eff_min_block))

    best: tuple[int, float, int, CPCVPlan] | None = None
    for n in range(4, max_n + 1):
        block = total_td / n
        survival = 1.0 - (seam_loss / block)
        if survival < min_block_survival:
            continue
        for k in range(2, n - 1):
            splits = math.comb(n, k)
            if splits > s_cap:
                continue
            max_seams = min(k, n - k)
            min_train = (n - k) * block - max_seams * seam_loss
            train_frac = min_train / total_td
            if train_frac < f_min:
                continue
            paths = math.comb(n - 1, k - 1)
            plan = CPCVPlan(
                method="cpcv",
                n_blocks=n,
                k_test=k,
                right_embargo_td=embargo,
                left_purge_td=purge,
                block_td=round(block, 1),
                splits=splits,
                oos_paths=paths,
                min_train_td=round(min_train, 1),
                min_train_frac=round(train_frac, 3),
                block_survival=round(survival, 3),
                reason="feasible_max_paths",
            )
            key = (paths, round(train_frac, 4), -n)
            if best is None or key > best[:3]:
                best = (*key, plan)

    if best is not None:
        return best[3]

    return CPCVPlan(
        method="chronological_walk_forward",
        n_blocks=None,
        k_test=None,
        right_embargo_td=embargo,
        left_purge_td=purge,
        block_td=None,
        splits=None,
        oos_paths=None,
        min_train_td=None,
        min_train_frac=None,
        block_survival=None,
        reason=(
            f"No CPCV (N, k) keeps >= {f_min:.0%} training and >= {min_block_survival:.0%} "
            f"block survival for total_td={total_td}, embargo+purge={seam_loss}td"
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
