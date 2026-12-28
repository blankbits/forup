"""Shared CLI parsing, logging, formatting, signal handling, and calendar helpers."""

from __future__ import annotations

import datetime as dt
import logging
import os
import signal
import threading
from collections.abc import Callable, Sequence
from typing import TypeVar

from forup_lake.calendar import trading_days_in_range

T = TypeVar("T")


def parse_iso_date(raw: str) -> dt.date:
    """Parse an ISO-8601 `YYYY-MM-DD` date string."""
    return dt.date.fromisoformat(raw.strip())


def configure_logging(
    level_env: str = "FORUP_LOG_LEVEL",
    default_level: str = "INFO",
    *,
    level: str | None = None,
) -> None:
    """Configure root logging with a consistent UTC/ISO format honoring `FORUP_LOG_LEVEL`."""
    resolved = (level or os.environ.get(level_env) or default_level).strip().upper()
    logging.basicConfig(
        level=getattr(logging, resolved, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        force=True,
    )


def format_bytes(num_bytes: int | float) -> str:
    """Format a byte count into human-readable units (B, KB, MB, GB, TB)."""
    val = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if abs(val) < 1024.0:
            return f"{int(val)} B" if unit == "B" else f"{val:.1f} {unit}"
        val /= 1024.0
    return f"{val:.2f} TB"


def run_with_signal_cancel(fn: Callable[[threading.Event], T]) -> T:
    """Run `fn(cancel_event)` with SIGINT/SIGTERM setting `cancel_event` cooperatively."""
    cancel_event = threading.Event()
    in_main_thread = threading.current_thread() is threading.main_thread()
    prev_sigterm = None
    prev_sigint = None

    def _on_signal(_signum: int, _frame: object) -> None:
        cancel_event.set()

    if in_main_thread:
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        prev_sigint = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGTERM, _on_signal)
        signal.signal(signal.SIGINT, _on_signal)

    try:
        return fn(cancel_event)
    finally:
        if in_main_thread:
            if prev_sigterm is not None:
                signal.signal(signal.SIGTERM, prev_sigterm)
            if prev_sigint is not None:
                signal.signal(signal.SIGINT, prev_sigint)


def parse_trading_dates(
    start: dt.date | None = None,
    end: dt.date | None = None,
    explicit_dates: Sequence[dt.date | str] | None = None,
    *,
    calendar: str = "XNYS",
) -> list[dt.date]:
    """Resolve explicit dates or an inclusive `[start, end]` range to sorted XNYS trading days."""
    if explicit_dates:
        parsed = sorted({parse_iso_date(d) if isinstance(d, str) else d for d in explicit_dates})
        return parsed
    if start is None or end is None:
        raise ValueError("Provide either explicit dates or both start and end dates.")
    if start > end:
        raise ValueError(f"start ({start}) must be <= end ({end}).")
    return trading_days_in_range(start, end, calendar=calendar)
