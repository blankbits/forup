"""Fast Massive daily-bar validator for compiled point-in-time universe intervals.

Uses Massive's `/v2/aggs/ticker/{symbol}/range/1/day/{start}/{end}` endpoint across a
thread pool to compare every `[valid_from, valid_to)` interval against the `SPY`
NYSE trading calendar.

Classification rules:
- Hard errors (`is_error=True`):
  - `all_missing`: zero trading days observed during the interval
  - `leading_gap`: missing trading day(s) before the first observed bar in the interval
  - `interior_gap`: interior gap > `max_halt_days` trading days (catches missed renames
    such as `FISV -> FI -> FISV`)
  - `trailing_gap`: trailing gap > `max_delist_lag_days` (default `0`, so ANY missing
    trailing trading day fails validation)
- Expected market exceptions (`is_error=False`):
  - `short_halt`: interior gap <= `max_halt_days` trading days (e.g., 1-day FDA halts;
    when running live with `MASSIVE_API_KEY`, minute bars are checked to confirm Massive
    data availability on the halt date)
  - `delist_lag`: closed interval trailing gap <= `max_delist_lag_days` trading days
    (when a caller explicitly overrides `max_delist_lag_days > 0`)
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Literal

from market_metadata.client import MarketMetadata

DEFAULT_CALENDAR_SYMBOL = "SPY"
DEFAULT_MAX_HALT_DAYS = 2
DEFAULT_MAX_DELIST_LAG_DAYS = 0


@dataclass(frozen=True)
class IntervalFinding:
    """Validation discrepancy (hard error or expected market exception) for one interval."""

    symbol: str
    valid_from: str
    valid_to: str | None
    name: str
    kind: Literal[
        "all_missing",
        "leading_gap",
        "interior_gap",
        "short_halt",
        "trailing_gap",
        "delist_lag",
    ]
    is_error: bool
    missing_days: int
    expected_days: int
    gap_start: str
    gap_end: str
    detail: str


@dataclass(frozen=True)
class ValidationReport:
    """Aggregated validation outcome for a universe against Massive daily bars."""

    universe_id: str
    calendar_symbol: str
    calendar_start: str
    calendar_end: str
    trading_days: int
    intervals_checked: int
    clean_intervals: int
    errors: list[IntervalFinding]
    exceptions: list[IntervalFinding]
    fetch_errors: dict[str, str]

    @property
    def ok(self) -> bool:
        return not self.errors and not self.fetch_errors

    def to_dict(self) -> dict:
        return {
            "universe_id": self.universe_id,
            "ok": self.ok,
            "calendar_symbol": self.calendar_symbol,
            "calendar_start": self.calendar_start,
            "calendar_end": self.calendar_end,
            "trading_days": self.trading_days,
            "intervals_checked": self.intervals_checked,
            "clean_intervals": self.clean_intervals,
            "error_count": len(self.errors),
            "exception_count": len(self.exceptions),
            "fetch_error_count": len(self.fetch_errors),
            "errors": [asdict(item) for item in self.errors],
            "exceptions": [asdict(item) for item in self.exceptions],
            "fetch_errors": dict(sorted(self.fetch_errors.items())),
        }


def _contiguous_runs(dates: list[str], calendar_index: dict[str, int]) -> list[list[str]]:
    if not dates:
        return []
    ordered = sorted(dates)
    runs: list[list[str]] = [[ordered[0]]]
    for d in ordered[1:]:
        if calendar_index[d] == calendar_index[runs[-1][-1]] + 1:
            runs[-1].append(d)
        else:
            runs.append([d])
    return runs


def classify_interval_gaps(
    *,
    symbol: str,
    valid_from: dt.date,
    valid_to: dt.date | None,
    name: str,
    trading_calendar: list[str],
    actual_dates: set[str],
    max_halt_days: int = DEFAULT_MAX_HALT_DAYS,
    max_delist_lag_days: int = DEFAULT_MAX_DELIST_LAG_DAYS,
) -> list[IntervalFinding]:
    """Compare one `[valid_from, valid_to)` interval against the reference trading calendar."""
    vf_s = valid_from.isoformat()
    vt_s = valid_to.isoformat() if valid_to is not None else "9999-12-31"
    vt_out = valid_to.isoformat() if valid_to is not None else None
    expected = [d for d in trading_calendar if vf_s <= d < vt_s]
    if not expected:
        return []

    cal_idx = {d: i for i, d in enumerate(expected)}
    present = [d for d in expected if d in actual_dates]
    missing = [d for d in expected if d not in actual_dates]
    if not missing:
        return []

    if not present:
        return [
            IntervalFinding(
                symbol=symbol,
                valid_from=vf_s,
                valid_to=vt_out,
                name=name,
                kind="all_missing",
                is_error=True,
                missing_days=len(expected),
                expected_days=len(expected),
                gap_start=expected[0],
                gap_end=expected[-1],
                detail=f"Zero Massive daily bars found across {len(expected)} trading day(s).",
            )
        ]

    first_p, last_p = present[0], present[-1]
    lead = [d for d in missing if d < first_p]
    mid = [d for d in missing if first_p < d < last_p]
    trail = [d for d in missing if d > last_p]

    findings: list[IntervalFinding] = []
    if lead:
        findings.append(
            IntervalFinding(
                symbol=symbol,
                valid_from=vf_s,
                valid_to=vt_out,
                name=name,
                kind="leading_gap",
                is_error=True,
                missing_days=len(lead),
                expected_days=len(expected),
                gap_start=lead[0],
                gap_end=lead[-1],
                detail=(
                    f"Missing {len(lead)} leading trading day(s) "
                    f"({lead[0]}..{lead[-1]}) before first bar {first_p}."
                ),
            )
        )

    for run in _contiguous_runs(mid, cal_idx):
        is_short = len(run) <= max_halt_days
        findings.append(
            IntervalFinding(
                symbol=symbol,
                valid_from=vf_s,
                valid_to=vt_out,
                name=name,
                kind="short_halt" if is_short else "interior_gap",
                is_error=not is_short,
                missing_days=len(run),
                expected_days=len(expected),
                gap_start=run[0],
                gap_end=run[-1],
                detail=(
                    f"Interior gap of {len(run)} trading day(s) ({run[0]}..{run[-1]})."
                ),
            )
        )

    if trail:
        is_delist_lag = (valid_to is not None) and (len(trail) <= max_delist_lag_days)
        findings.append(
            IntervalFinding(
                symbol=symbol,
                valid_from=vf_s,
                valid_to=vt_out,
                name=name,
                kind="delist_lag" if is_delist_lag else "trailing_gap",
                is_error=not is_delist_lag,
                missing_days=len(trail),
                expected_days=len(expected),
                gap_start=trail[0],
                gap_end=trail[-1],
                detail=(
                    f"Missing {len(trail)} trailing trading day(s) "
                    f"({trail[0]}..{trail[-1]}) after last bar {last_p}."
                ),
            )
        )

    return findings


def fetch_massive_trading_dates(
    symbol: str,
    start_date: dt.date,
    end_date: dt.date,
    api_key: str,
    *,
    base_url: str = "https://api.massive.com",
    timeout: float = 25.0,
    max_retries: int = 5,
) -> tuple[str, list[str], str | None]:
    """Fetch all Massive daily-bar ISO dates for `symbol` over `[start_date, end_date]`."""
    end_inclusive = (end_date + dt.timedelta(days=1)).isoformat()
    url = (
        f"{base_url.rstrip('/')}/v2/aggs/ticker/{symbol}/range/1/day/"
        f"{start_date.isoformat()}/{end_inclusive}?adjusted=false&sort=asc&limit=50000"
    )
    headers = {"Authorization": f"Bearer {api_key}"}

    for attempt in range(max_retries + 1):
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            results = payload.get("results") or []
            dates = [
                dt.datetime.fromtimestamp(r["t"] / 1000, dt.UTC).date().isoformat()
                for r in results
            ]
            lo, hi = start_date.isoformat(), end_date.isoformat()
            clamped = [d for d in dates if lo <= d <= hi]
            return symbol, clamped, None
        except urllib.error.HTTPError as exc:
            if exc.code == 429 and attempt < max_retries:
                retry_after = exc.headers.get("Retry-After")
                if retry_after:
                    try:
                        sleep_s = float(retry_after)
                    except ValueError:
                        sleep_s = min(60.0, 2.0 * (attempt + 1))
                else:
                    sleep_s = min(60.0, 2.0 * (attempt + 1))
                time.sleep(max(1.0, sleep_s))
                continue
            return symbol, [], f"HTTP {exc.code}"
        except Exception as exc:
            if attempt < max_retries:
                time.sleep(1.0 * (attempt + 1))
                continue
            return symbol, [], f"{type(exc).__name__}: {exc}"
    return symbol, [], "max_retries"


def fetch_massive_minute_bar_count(
    symbol: str,
    trading_date: str,
    api_key: str,
    *,
    base_url: str = "https://api.massive.com",
    timeout: float = 20.0,
) -> int:
    """Return the number of Massive 1-minute bars available for `symbol` on `trading_date`."""
    url = (
        f"{base_url.rstrip('/')}/v2/aggs/ticker/{symbol}/range/1/minute/"
        f"{trading_date}/{trading_date}?adjusted=false&limit=1"
    )
    req = urllib.request.Request(
        url,
        headers={"Authorization": f"Bearer {api_key}"},
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return int(payload.get("resultsCount") or len(payload.get("results") or []))


def validate_universe(
    universe_id: str,
    *,
    storage_uri: str | Path | None = None,
    api_key: str | None = None,
    calendar_symbol: str = DEFAULT_CALENDAR_SYMBOL,
    max_workers: int = 10,
    max_halt_days: int = DEFAULT_MAX_HALT_DAYS,
    max_delist_lag_days: int = DEFAULT_MAX_DELIST_LAG_DAYS,
    cache_file: Path | None = None,
    check_intraday: bool = True,
) -> ValidationReport:
    """Validate every compiled interval of `universe_id` against Massive daily bars."""
    uid = universe_id.upper()
    meta = MarketMetadata(storage_uri)
    cov_start, cov_end = meta.universe_coverage(uid)

    con = meta.connect()
    try:
        rows = (
            meta.universe_history(uid, con=con)
            .project("symbol, valid_from, valid_to, name")
            .fetchall()
        )
    finally:
        con.close()

    unique_symbols = sorted({str(row[0]) for row in rows} | {calendar_symbol})

    sym_dates: dict[str, list[str]] = {}
    fetch_errors: dict[str, str] = {}
    if cache_file is not None and cache_file.is_file():
        cached = json.loads(cache_file.read_text(encoding="utf-8"))
        if isinstance(cached, dict):
            sym_dates.update({str(k): list(v) for k, v in cached.items()})

    resolved_key = api_key if api_key is not None else os.environ.get("MASSIVE_API_KEY")
    missing_syms = [s for s in unique_symbols if s not in sym_dates]
    if missing_syms:
        if not resolved_key:
            raise RuntimeError(
                "MASSIVE_API_KEY must be set to fetch uncached symbols for validation"
            )
        workers = max(1, int(max_workers))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [
                pool.submit(fetch_massive_trading_dates, sym, cov_start, cov_end, resolved_key)
                for sym in missing_syms
            ]
            for fut in as_completed(futs):
                sym, ds, err = fut.result()
                if err is not None:
                    fetch_errors[sym] = err
                else:
                    sym_dates[sym] = ds

        if cache_file is not None and not fetch_errors:
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(json.dumps(sym_dates), encoding="utf-8")

    raw_cal = sorted(set(sym_dates.get(calendar_symbol, [])))
    if not raw_cal:
        raise RuntimeError(
            f"No trading-calendar dates returned for {calendar_symbol} "
            f"in [{cov_start.isoformat()} .. {cov_end.isoformat()}]"
        )
    cal_lo, cal_hi = cov_start.isoformat(), cov_end.isoformat()
    trading_calendar = [d for d in raw_cal if cal_lo <= d <= cal_hi]
    if not trading_calendar:
        raise RuntimeError(
            f"Reference calendar {calendar_symbol} has zero days in [{cal_lo} .. {cal_hi}]"
        )

    errors: list[IntervalFinding] = []
    exceptions: list[IntervalFinding] = []
    clean_intervals = 0

    for sym, valid_from, valid_to, name in rows:
        sym_str = str(sym)
        if sym_str in fetch_errors:
            continue
        actual_dates = set(sym_dates.get(sym_str, []))
        findings = classify_interval_gaps(
            symbol=sym_str,
            valid_from=valid_from,
            valid_to=valid_to,
            name=str(name),
            trading_calendar=trading_calendar,
            actual_dates=actual_dates,
            max_halt_days=max_halt_days,
            max_delist_lag_days=max_delist_lag_days,
        )
        if not findings:
            clean_intervals += 1
            continue

        for finding in findings:
            if finding.kind == "short_halt" and check_intraday and resolved_key:
                halt_days = [
                    d
                    for d in trading_calendar
                    if finding.gap_start <= d <= finding.gap_end
                ]
                try:
                    present_intraday = all(
                        fetch_massive_minute_bar_count(sym_str, d, resolved_key) > 0
                        for d in halt_days
                    )
                    if present_intraday:
                        finding = replace(
                            finding,
                            detail=f"{finding.detail} Verified present in Massive minute bars.",
                        )
                    else:
                        finding = replace(
                            finding,
                            detail=f"{finding.detail} No Massive minute bars found on halt date.",
                        )
                except Exception as exc:
                    finding = replace(
                        finding,
                        detail=f"{finding.detail} Intraday check failed: {type(exc).__name__}.",
                    )

            if finding.is_error:
                errors.append(finding)
            else:
                exceptions.append(finding)

    return ValidationReport(
        universe_id=uid,
        calendar_symbol=calendar_symbol,
        calendar_start=trading_calendar[0],
        calendar_end=trading_calendar[-1],
        trading_days=len(trading_calendar),
        intervals_checked=len(rows),
        clean_intervals=clean_intervals,
        errors=errors,
        exceptions=exceptions,
        fetch_errors=fetch_errors,
    )
