"""Offline Silver-Parquet validator for compiled point-in-time universe intervals.

Queries `<massive_uri>/silver/us_stocks_sip/day_aggs_v1` (and `minute_aggs_v1` for
short-halt intraday checks) via DuckDB to compare every `[valid_from, valid_to)`
interval against the `SPY` NYSE trading calendar. All Massive API access lives
exclusively in `apps/massive-ingest`.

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
    when `check_intraday=True` and `minute_aggs_v1` is present for the halt date,
    minute bars are checked to confirm availability)
  - `delist_lag`: closed interval trailing gap <= `max_delist_lag_days` trading days
    (when a caller explicitly overrides `max_delist_lag_days > 0`)
"""

from __future__ import annotations

import datetime as dt
import tempfile
from collections import defaultdict
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Literal

import duckdb
from forup_lake.paths import resolve_lake_uris
from forup_lake.storage import StorageBackend, create_storage_backend, stage_local_input

from refdata._common import (
    DAY_AGGS_REL_PREFIX,
    MINUTE_AGGS_REL_PREFIX,
    stage_day_aggs_paths,
)
from refdata._common import list_day_aggs_files as _list_day_aggs_files
from refdata._common import minute_aggs_rel_path as _minute_aggs_rel_path
from refdata.client import RefdataClient

DEFAULT_CALENDAR_SYMBOL = "SPY"
DEFAULT_MAX_HALT_DAYS = 2
DEFAULT_MAX_DELIST_LAG_DAYS = 0

__all__ = [
    "DAY_AGGS_REL_PREFIX",
    "MINUTE_AGGS_REL_PREFIX",
    "DEFAULT_CALENDAR_SYMBOL",
    "DEFAULT_MAX_HALT_DAYS",
    "DEFAULT_MAX_DELIST_LAG_DAYS",
    "IntervalFinding",
    "ValidationReport",
    "validate_universe",
]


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


def _count_minute_bars_in_lake(
    massive_storage: StorageBackend,
    symbol: str,
    iso_date: str,
    *,
    stage_dir: Path | None = None,
    staged_day_cache: dict[str, Path | None] | None = None,
) -> int | None:
    """Return minute bar count for `(symbol, iso_date)` from Silver Parquet, or `None`."""
    rel = _minute_aggs_rel_path(iso_date)
    if staged_day_cache is not None and iso_date in staged_day_cache:
        local_path = staged_day_cache[iso_date]
        if local_path is None:
            return None
        con = duckdb.connect(database=":memory:")
        try:
            row = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?) WHERE ticker = ?",
                [str(local_path), symbol],
            ).fetchone()
            return int(row[0]) if row is not None else 0
        finally:
            con.close()

    if not massive_storage.exists(rel):
        if staged_day_cache is not None:
            staged_day_cache[iso_date] = None
        return None

    def _query(target_path: Path) -> int:
        con = duckdb.connect(database=":memory:")
        try:
            row = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?) WHERE ticker = ?",
                [str(target_path), symbol],
            ).fetchone()
            return int(row[0]) if row is not None else 0
        finally:
            con.close()

    if stage_dir is not None:
        local_path = stage_local_input(massive_storage, rel, stage_dir, reuse_cached=True)
        if staged_day_cache is not None:
            staged_day_cache[iso_date] = local_path
        return _query(local_path)

    with tempfile.TemporaryDirectory(prefix="refdata_min_chk_") as tmpdir:
        local_path = stage_local_input(massive_storage, rel, Path(tmpdir), reuse_cached=True)
        return _query(local_path)


def _load_symbol_dates_from_lake(
    massive_storage: StorageBackend,
    day_files: list[tuple[dt.date, str]],
    unique_symbols: list[str],
) -> dict[str, set[str]]:
    """Scan `day_aggs_v1` Silver Parquet files in DuckDB for `(ticker, date)` presence."""
    sym_dates: dict[str, set[str]] = defaultdict(set)

    with tempfile.TemporaryDirectory(prefix="refdata_val_day_aggs_") as tmpdir:
        local_paths = stage_day_aggs_paths(massive_storage, day_files, tmpdir)

        con = duckdb.connect(database=":memory:")
        try:
            con.execute("CREATE TEMP TABLE scope_syms (ticker VARCHAR)")
            con.executemany(
                "INSERT INTO scope_syms VALUES (?)",
                [(s.upper(),) for s in unique_symbols],
            )
            rows = con.execute(
                """
                SELECT DISTINCT d.ticker AS ticker,
                       regexp_extract(d.filename, 'date=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1)
                           AS trading_date
                FROM read_parquet(?, filename=true) AS d
                SEMI JOIN scope_syms AS s ON d.ticker = s.ticker
                """,
                [local_paths],
            ).fetchall()
        finally:
            con.close()

    for ticker, t_date in rows:
        sym_dates[str(ticker)].add(str(t_date)[:10])
    return sym_dates


def validate_universe(
    universe_id: str,
    *,
    storage_uri: str | Path | None = None,
    massive_uri: str | Path | None = None,
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
    calendar_symbol: str = DEFAULT_CALENDAR_SYMBOL,
    max_halt_days: int = DEFAULT_MAX_HALT_DAYS,
    max_delist_lag_days: int = DEFAULT_MAX_DELIST_LAG_DAYS,
    check_intraday: bool = True,
) -> ValidationReport:
    """Validate compiled intervals of `universe_id` offline against `day_aggs_v1` Parquet."""
    uid = universe_id.upper()
    meta = RefdataClient(storage_uri)
    cov_start, cov_end = meta.universe_coverage(uid)
    eff_start = max(cov_start, start_date) if start_date is not None else cov_start
    eff_end = min(cov_end, end_date) if end_date is not None else cov_end
    if eff_end < eff_start:
        raise ValueError(
            f"Validation window [{eff_start.isoformat()} .. {eff_end.isoformat()}] is empty."
        )

    resolved_massive = (
        str(massive_uri) if massive_uri is not None else resolve_lake_uris().massive_uri
    )
    massive_storage = create_storage_backend(resolved_massive)
    day_files = _list_day_aggs_files(massive_storage, start_date=eff_start, end_date=eff_end)
    if not day_files:
        missing_uri = massive_storage.uri_for(DAY_AGGS_REL_PREFIX)
        raise FileNotFoundError(
            f"No Silver day_aggs_v1 Parquet files found under {missing_uri} "
            f"for [{eff_start.isoformat()} .. {eff_end.isoformat()}]. "
            "Run `massive-ingest ingest --datasets us_stocks_sip/day_aggs_v1` first."
        )

    con = meta.connect()
    try:
        rows = (
            meta.universe_history(uid, con=con)
            .project("ticker, valid_from, valid_to, name")
            .fetchall()
        )
    finally:
        con.close()

    cal_sym = calendar_symbol.upper()
    unique_symbols = sorted({str(row[0]).upper() for row in rows} | {cal_sym})
    sym_dates = _load_symbol_dates_from_lake(massive_storage, day_files, unique_symbols)

    cal_lo, cal_hi = eff_start.isoformat(), eff_end.isoformat()
    trading_calendar = sorted(d for d in sym_dates.get(cal_sym, set()) if cal_lo <= d <= cal_hi)
    if not trading_calendar:
        raise RuntimeError(
            f"Reference calendar {cal_sym} has zero days in [{cal_lo} .. {cal_hi}]"
        )

    errors: list[IntervalFinding] = []
    exceptions: list[IntervalFinding] = []
    clean_intervals = 0
    minute_cache: dict[tuple[str, str], int | None] = {}
    staged_day_cache: dict[str, Path | None] = {}

    with tempfile.TemporaryDirectory(prefix="refdata_min_chk_") as min_stage_dir:
        min_stage_path = Path(min_stage_dir)
        for sym, valid_from, valid_to, name in rows:
            sym_str = str(sym).upper()
            actual_dates = sym_dates.get(sym_str, set())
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
                if finding.kind == "short_halt" and check_intraday:
                    halt_days = [
                        d
                        for d in trading_calendar
                        if finding.gap_start <= d <= finding.gap_end
                    ]
                    counts: list[int | None] = []
                    for halt_day in halt_days:
                        ck = (sym_str, halt_day)
                        if ck not in minute_cache:
                            minute_cache[ck] = _count_minute_bars_in_lake(
                                massive_storage,
                                sym_str,
                                halt_day,
                                stage_dir=min_stage_path,
                                staged_day_cache=staged_day_cache,
                            )
                        counts.append(minute_cache[ck])
                    if any(c is None for c in counts):
                        finding = replace(
                            finding,
                            detail=f"{finding.detail} Minute bars not ingested for halt date.",
                        )
                    elif all((c or 0) > 0 for c in counts):
                        finding = replace(
                            finding,
                            detail=f"{finding.detail} Verified present in Massive minute bars.",
                        )
                    else:
                        finding = replace(
                            finding,
                            detail=f"{finding.detail} No Massive minute bars found on halt date.",
                        )
                if finding.is_error:
                    errors.append(finding)
                else:
                    exceptions.append(finding)

    return ValidationReport(
        universe_id=uid,
        calendar_symbol=cal_sym,
        calendar_start=trading_calendar[0],
        calendar_end=trading_calendar[-1],
        trading_days=len(trading_calendar),
        intervals_checked=len(rows),
        clean_intervals=clean_intervals,
        errors=errors,
        exceptions=exceptions,
        fetch_errors={},
    )
