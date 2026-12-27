"""NYSE trading calendar & DST-aware RTH session boundary helpers (`America/New_York`).

Uses `exchange_calendars` (`XNYS`) so DST transitions (EST/EDT) and NYSE early closes
(13:00 ET, `session_duration_s = 12600`) are handled identically across all stages.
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


@dataclass(frozen=True)
class SessionInfo:
    """Exact UTC nanosecond RTH bounds for one NYSE trading session."""

    trading_date: dt.date
    rth_open_ts_ns: int
    rth_close_ts_ns: int
    session_duration_s: int
    is_early_close: bool


@lru_cache(maxsize=1)
def _xnys():
    return xcals.get_calendar("XNYS")


def is_trading_day(day: dt.date) -> bool:
    """Return True if `day` is a scheduled NYSE trading session."""
    cal = _xnys()
    return bool(cal.is_session(day.isoformat()))


def session_info(day: dt.date) -> SessionInfo:
    """Return exact UTC nanosecond RTH open/close bounds and early-close flag for `day`."""
    cal = _xnys()
    key = day.isoformat()
    if not cal.is_session(key):
        raise ValueError(f"{key} is not a valid NYSE (XNYS) trading session")
    open_ts = cal.session_open(key)
    close_ts = cal.session_close(key)
    open_ns = int(open_ts.value)
    close_ns = int(close_ts.value)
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
    cal = _xnys()
    sessions = cal.sessions_in_range(start_date.isoformat(), end_date.isoformat())
    return [ts.date() for ts in sessions]


def prior_trading_days(
    trading_date: dt.date,
    count: int,
    *,
    exclude_early_close: bool = False,
) -> list[dt.date]:
    """Return up to `count` NYSE trading dates strictly `< trading_date` (oldest -> newest)."""
    if count <= 0:
        return []
    cal = _xnys()
    # Fetch generous calendar span (~2x trading days + buffer) to handle holidays & early closes.
    lookback_cal_days = max(count * 3, 60)
    start_probe = trading_date - dt.timedelta(days=lookback_cal_days)
    end_probe = trading_date - dt.timedelta(days=1)
    sessions = cal.sessions_in_range(start_probe.isoformat(), end_probe.isoformat())
    days = [ts.date() for ts in sessions]
    if exclude_early_close:
        days = [d for d in days if not session_info(d).is_early_close]
    return days[-count:]


def future_trading_days(trading_date: dt.date, count: int) -> list[dt.date]:
    """Return the next `count` NYSE trading dates strictly `> trading_date`."""
    if count <= 0:
        return []
    cal = _xnys()
    end_probe = trading_date + dt.timedelta(days=max(count * 3, 60))
    start_probe = trading_date + dt.timedelta(days=1)
    sessions = cal.sessions_in_range(start_probe.isoformat(), end_probe.isoformat())
    return [ts.date() for ts in sessions[:count]]


def trading_days_between(earlier_date: dt.date, later_date: dt.date) -> int:
    """Return exact number of NYSE trading sessions in `(earlier_date, later_date]`."""
    if later_date <= earlier_date:
        return 0
    cal = _xnys()
    sessions = cal.sessions_in_range(
        (earlier_date + dt.timedelta(days=1)).isoformat(),
        later_date.isoformat(),
    )
    return len(sessions)
