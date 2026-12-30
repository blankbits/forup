"""Shared validation and discovery helpers for `signals.tod`."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable

from forup_lake.calendar import STANDARD_RTH_DURATION_S
from forup_lake.paths import tod_10s_daily_rel_path, trades_1s_rel_path
from forup_lake.storage import StorageBackend, discover_prior_date_inputs


def validate_tod_bin_width(bin_width_s: int, session_duration_s: int) -> None:
    """Validate `tod_bin_width_s` divides session durations and 60s/300s rolling windows (SIG-4)."""
    if bin_width_s <= 0:
        raise ValueError(f"tod_bin_width_s ({bin_width_s}) must be positive")
    if STANDARD_RTH_DURATION_S % bin_width_s != 0:
        raise ValueError(f"tod_bin_width_s ({bin_width_s}) must divide {STANDARD_RTH_DURATION_S}")
    if session_duration_s % bin_width_s != 0:
        raise ValueError(
            f"tod_bin_width_s ({bin_width_s}) must divide session duration {session_duration_s}"
        )
    if 60 % bin_width_s != 0 or 300 % bin_width_s != 0:
        raise ValueError(f"tod_bin_width_s ({bin_width_s}) must divide both 60 and 300 seconds")


def discover_prior_tod_inputs(
    trading_date: dt.date,
    max_window_td: int,
    derived_storage: StorageBackend,
    *,
    exclude_early_close: bool = False,
    preferred_rel_fn: Callable[[dt.date], str] | None = tod_10s_daily_rel_path,
    known_file_sizes: dict[str, int] | None = None,
) -> list[tuple[dt.date, str, int, bool]]:
    """Return `(hist_date, rel_path, size_bytes, is_rollup)` strictly `< trading_date`.

    Strict rolling `td` scoring passes `exclude_early_close=False` and censors early closes
    inside `[T - max_window_td, T - 1]` rather than stretching past `T - max_window_td`.
    """
    return discover_prior_date_inputs(
        trading_date,
        max_window_td,
        derived_storage,
        exclude_early_close=exclude_early_close,
        preferred_rel_fn=preferred_rel_fn,
        fallback_rel_fn=trades_1s_rel_path,
        known_file_sizes=known_file_sizes,
    )
