"""NYSE trading calendar & DST-aware RTH session bounds (`America/New_York`).

Mirrors `candidate-pipeline/calendar.py` using `exchange_calendars` (`XNYS`) so
EST/EDT transitions and NYSE early closes (13:00 ET, `session_duration_s = 12600`)
produce exact nanosecond bounds for execution and EOD exit cutoffs (`15:55 ET` / `12:55 ET`).
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from functools import lru_cache
from zoneinfo import ZoneInfo

import exchange_calendars as xcals

ET = ZoneInfo("America/New_York")
STANDARD_RTH_DURATION_S = 23_400  # 09:30:00 -> 16:00:00 ET (6.5 hours)
NS_PER_SECOND = 1_000_000_000
DEFAULT_EOD_BUFFER_S = 300  # 5m before close (15:55 ET regular, 12:55 ET early close)


@dataclass(frozen=True)
class SessionInfo:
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


@lru_cache(maxsize=1)
def _xnys():
    return xcals.get_calendar("XNYS")


def is_trading_day(day: dt.date) -> bool:
    """Return True if `day` is a scheduled NYSE trading session."""
    return bool(_xnys().is_session(day.isoformat()))


def session_info(day: dt.date) -> SessionInfo:
    """Return exact UTC nanosecond RTH open/close bounds and early-close flag for `day`."""
    cal = _xnys()
    key = day.isoformat()
    if not cal.is_session(key):
        raise ValueError(f"{key} is not a valid NYSE (XNYS) trading session")
    open_ns = int(cal.session_open(key).value)
    close_ns = int(cal.session_close(key).value)
    duration_s = (close_ns - open_ns) // NS_PER_SECOND
    return SessionInfo(
        trading_date=day,
        rth_open_ts_ns=open_ns,
        rth_close_ts_ns=close_ns,
        session_duration_s=duration_s,
        is_early_close=(duration_s < STANDARD_RTH_DURATION_S),
    )


def trading_days_in_range(start_date: dt.date, end_date: dt.date) -> list[dt.date]:
    """Return sorted NYSE trading dates in `[start_date, end_date]` inclusive."""
    if end_date < start_date:
        return []
    sessions = _xnys().sessions_in_range(start_date.isoformat(), end_date.isoformat())
    return [ts.date() for ts in sessions]
