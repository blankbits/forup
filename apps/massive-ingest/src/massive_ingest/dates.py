"""Date-specification parsing helper for `massive-ingest` CLI, API, and run specs."""

from __future__ import annotations

import datetime as dt
from collections.abc import Sequence


def parse_dates_spec(
    dates: Sequence[str] | None = None,
    *,
    start: dt.date | None = None,
    end: dt.date | None = None,
) -> tuple[dt.date, dt.date, frozenset[dt.date] | None]:
    """Parse explicit date lists/spans and/or `[start, end]` bounds.

    Returns `(min_date, max_date, explicit_dates)` where `explicit_dates` is `None`
    for a contiguous `[start, end]` range and a `frozenset[dt.date]` when explicit
    date tokens are provided.
    """
    explicit: set[dt.date] = set()

    if dates:
        for raw in dates:
            for part in str(raw).replace(";", ",").split(","):
                for token in part.split():
                    cleaned = token.strip()
                    if not cleaned:
                        continue
                    span_sep = ".." if ".." in cleaned else (":" if ":" in cleaned else None)
                    if span_sep is not None:
                        left_raw, right_raw = cleaned.split(span_sep, 1)
                        try:
                            d_start = dt.date.fromisoformat(left_raw.strip())
                            d_end = dt.date.fromisoformat(right_raw.strip())
                        except ValueError as exc:
                            raise ValueError(
                                f"Invalid date span {cleaned!r}; expected YYYY-MM-DD..YYYY-MM-DD"
                            ) from exc
                        if d_end < d_start:
                            raise ValueError(f"Date span end precedes start: {cleaned!r}")
                        cur = d_start
                        while cur <= d_end:
                            explicit.add(cur)
                            cur += dt.timedelta(days=1)
                    else:
                        try:
                            explicit.add(dt.date.fromisoformat(cleaned))
                        except ValueError as exc:
                            raise ValueError(
                                f"Invalid date {cleaned!r}; expected YYYY-MM-DD"
                            ) from exc

    if start is not None or end is not None:
        if start is None or end is None:
            raise ValueError("Both --start and --end must be provided when specifying a range.")
        if end < start:
            raise ValueError(f"End date ({end}) precedes start date ({start}).")
        if not explicit:
            return start, end, None
        cur = start
        while cur <= end:
            explicit.add(cur)
            cur += dt.timedelta(days=1)

    if not explicit:
        raise ValueError("Provide --dates (or --dates-file) and/or --start with --end.")

    ordered = sorted(explicit)
    return ordered[0], ordered[-1], frozenset(ordered)
