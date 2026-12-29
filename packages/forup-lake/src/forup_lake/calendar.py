"""Shared NYSE trading calendar & DST-aware RTH session bounds (`America/New_York`).

Uses `exchange_calendars` (`XNYS`) lazily so lightweight apps without the `calendar` extra
never pay the import cost of pandas/exchange-calendars.
"""

from __future__ import annotations

import datetime as dt
import math
from dataclasses import dataclass
from functools import lru_cache
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
STANDARD_RTH_DURATION_S = 23_400  # 09:30:00 -> 16:00:00 ET (6.5 hours)
NS_PER_SECOND = 1_000_000_000
DEFAULT_EOD_BUFFER_S = 300  # 5m before close (15:55 ET regular, 12:55 ET early close)


def min_effective_days(window_td: int) -> int:
    """Return minimum valid trading-day observations required for a strict `window_td` window.

    Rule:
    - `window_td <= 1`: `1`
    - `window_td <= 5`: `window_td - 1` (e.g. `5 -> 4`)
    - `window_td > 5`: `ceil(0.9 * window_td)` (e.g. `20 -> 18`, `60 -> 54`)
    """
    if window_td <= 1:
        return 1
    if window_td <= 5:
        return window_td - 1
    return math.ceil(0.9 * window_td)


@dataclass(frozen=True)
class SessionBounds:
    """Exact UTC nanosecond RTH bounds for one NYSE trading session."""

    trading_date: dt.date
    rth_open_ts_ns: int
    rth_close_ts_ns: int
    session_duration_s: int
    is_early_close: bool

    def eod_cutoff_ts_ns(self, buffer_before_close_s: int = DEFAULT_EOD_BUFFER_S) -> int:
        """Return EOD exit cutoff timestamp in UTC ns (`close - buffer_before_close_s`)."""
        if buffer_before_close_s < 0:
            raise ValueError("buffer_before_close_s must be non-negative")
        return self.rth_close_ts_ns - int(buffer_before_close_s) * NS_PER_SECOND

    def sec_since_open(self, ts_ns: int) -> int:
        """Return integer seconds elapsed since RTH open (`0` at open, `D` at close)."""
        return (int(ts_ns) - self.rth_open_ts_ns) // NS_PER_SECOND


# Backwards-compatible alias matching existing app terminology.
SessionInfo = SessionBounds


@lru_cache(maxsize=1)
def _xnys():
    import exchange_calendars as xcals  # pyright: ignore[reportMissingImports]

    return xcals.get_calendar("XNYS")


def is_trading_day(day: dt.date) -> bool:
    """Return True if `day` is a scheduled NYSE trading session."""
    return bool(_xnys().is_session(day.isoformat()))


def session_bounds(day: dt.date) -> SessionBounds:
    """Return exact UTC nanosecond RTH open/close bounds and early-close flag for `day`."""
    cal = _xnys()
    key = day.isoformat()
    if not cal.is_session(key):
        raise ValueError(f"{key} is not a valid NYSE (XNYS) trading session")
    open_ns = int(cal.session_open(key).value)
    close_ns = int(cal.session_close(key).value)
    duration_s = (close_ns - open_ns) // NS_PER_SECOND
    return SessionBounds(
        trading_date=day,
        rth_open_ts_ns=open_ns,
        rth_close_ts_ns=close_ns,
        session_duration_s=duration_s,
        is_early_close=(duration_s < STANDARD_RTH_DURATION_S),
    )


session_info = session_bounds


def trading_days_in_range(start_date: dt.date, end_date: dt.date) -> list[dt.date]:
    """Return sorted NYSE trading dates in `[start_date, end_date]` inclusive."""
    if end_date < start_date:
        return []
    sessions = _xnys().sessions_in_range(start_date.isoformat(), end_date.isoformat())
    return [ts.date() for ts in sessions]


def prior_trading_days(
    trading_date: dt.date,
    count: int,
    *,
    exclude_early_close: bool = False,
) -> list[dt.date]:
    """Return up to `count` NYSE trading dates strictly `< trading_date` (oldest -> newest).

    Callers enforcing strict rolling `td` windows must pass `exclude_early_close=False` and
    censor early-close sessions inside the fixed `[T - count, T - 1]` span rather than
    stretching past `T - count`.
    """
    if count <= 0:
        return []
    cal = _xnys()
    first_day = cal.first_session.date()
    last_day = cal.last_session.date()
    lookback_cal_days = max(count * 3, 60)
    start_probe = max(first_day, trading_date - dt.timedelta(days=lookback_cal_days))
    end_probe = min(last_day, trading_date - dt.timedelta(days=1))
    if start_probe > end_probe:
        return []
    sessions = cal.sessions_in_range(start_probe.isoformat(), end_probe.isoformat())
    days = [ts.date() for ts in sessions]
    if exclude_early_close:
        days = [d for d in days if not session_bounds(d).is_early_close]
    return days[-count:]


def future_trading_days(trading_date: dt.date, count: int) -> list[dt.date]:
    """Return the next `count` NYSE trading dates strictly `> trading_date`."""
    if count <= 0:
        return []
    cal = _xnys()
    first_day = cal.first_session.date()
    last_day = cal.last_session.date()
    start_probe = max(first_day, trading_date + dt.timedelta(days=1))
    end_probe = min(last_day, trading_date + dt.timedelta(days=max(count * 3, 60)))
    if start_probe > end_probe:
        return []
    sessions = cal.sessions_in_range(start_probe.isoformat(), end_probe.isoformat())
    return [ts.date() for ts in sessions[:count]]


def trading_days_between(earlier_date: dt.date, later_date: dt.date) -> int:
    """Return exact number of NYSE trading sessions in `(earlier_date, later_date]`."""
    if later_date <= earlier_date:
        return 0
    sessions = _xnys().sessions_in_range(
        (earlier_date + dt.timedelta(days=1)).isoformat(),
        later_date.isoformat(),
    )
    return len(sessions)
