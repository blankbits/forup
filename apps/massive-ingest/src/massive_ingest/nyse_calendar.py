"""Lightweight stdlib NYSE holiday & trading-date estimation for the web UI."""

from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

MARKET_TZ = ZoneInfo("America/New_York")


def _easter_sunday(year: int) -> dt.date:
    """Anonymous Gregorian algorithm for Easter Sunday."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l_val = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l_val) // 451
    month = (h + l_val - 7 * m + 114) // 31
    day = ((h + l_val - 7 * m + 114) % 31) + 1
    return dt.date(year, month, day)


def _observed_holiday(day: dt.date) -> dt.date:
    if day.weekday() == 5:  # Saturday -> Friday
        return day - dt.timedelta(days=1)
    if day.weekday() == 6:  # Sunday -> Monday
        return day + dt.timedelta(days=1)
    return day


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> dt.date:
    first = dt.date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + dt.timedelta(days=offset + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> dt.date:
    nxt = dt.date(year + 1, 1, 1) if month == 12 else dt.date(year, month + 1, 1)
    last = nxt - dt.timedelta(days=1)
    offset = (last.weekday() - weekday) % 7
    return last - dt.timedelta(days=offset)


_SPECIAL_CLOSURES: dict[int, tuple[dt.date, ...]] = {
    2012: (dt.date(2012, 10, 29), dt.date(2012, 10, 30)),  # Hurricane Sandy
    2018: (dt.date(2018, 12, 5),),  # George H.W. Bush mourning
    2025: (dt.date(2025, 1, 9),),  # Jimmy Carter mourning
}


def nyse_holidays(year: int) -> set[dt.date]:
    """Return observed NYSE holiday dates for `year` (stdlib-only)."""
    holidays: set[dt.date] = {
        _nth_weekday(year, 1, 0, 3),
        _nth_weekday(year, 2, 0, 3),
        _easter_sunday(year) - dt.timedelta(days=2),
        _last_weekday(year, 5, 0),
        _observed_holiday(dt.date(year, 7, 4)),
        _nth_weekday(year, 9, 0, 1),
        _nth_weekday(year, 11, 3, 4),
        _observed_holiday(dt.date(year, 12, 25)),
    }
    # NYSE Rule: if New Year's Day falls on Saturday, the preceding Friday (Dec 31) stays open.
    nyd = dt.date(year, 1, 1)
    if nyd.weekday() == 6:  # Sunday -> Monday
        holidays.add(nyd + dt.timedelta(days=1))
    elif nyd.weekday() != 5:
        holidays.add(nyd)
    if year >= 2022:
        holidays.add(_observed_holiday(dt.date(year, 6, 19)))
    holidays.update(_SPECIAL_CLOSURES.get(year, ()))
    return holidays


def estimate_trading_dates(
    start_date: dt.date,
    end_date: dt.date,
    explicit_dates: frozenset[dt.date] | None,
    *,
    cap_today: bool = True,
) -> list[dt.date]:
    """Estimate NYSE trading dates in `[start_date, end_date]` without heavy calendar deps."""
    today_et = dt.datetime.now(MARKET_TZ).date()
    effective_end = min(end_date, today_et) if cap_today else end_date
    if effective_end < start_date:
        return []
    holiday_cache: dict[int, set[dt.date]] = {}
    if explicit_dates is not None:
        candidates = [d for d in sorted(explicit_dates) if start_date <= d <= effective_end]
    else:
        candidates = []
        cur = start_date
        while cur <= effective_end:
            candidates.append(cur)
            cur += dt.timedelta(days=1)

    out: list[dt.date] = []
    for day in candidates:
        if day.weekday() >= 5:
            continue
        hols = holiday_cache.get(day.year)
        if hols is None:
            hols = nyse_holidays(day.year)
            holiday_cache[day.year] = hols
        if day in hols:
            continue
        out.append(day)
    return out
