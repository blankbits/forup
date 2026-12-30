"""Validation checks for `ew_sp500_1s` benchmark and `session_levels` baselines."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
from forup_lake.calendar import SessionInfo, min_effective_days, prior_trading_days
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.paths import ew_benchmark_rel_path, session_levels_rel_path
from forup_lake.storage import StorageBackend

StageFn = Callable[[StorageBackend, str, Path], Path]
IssueFactory = Callable[[str, str, str, str], Any]

_SESSION_LEVEL_DATE_COLS: tuple[str, ...] = (
    "high_1td_date", "low_1td_date", "high_5td_date", "low_5td_date",
    "high_20td_date", "low_20td_date", "high_60td_date", "low_60td_date",
)

_LEVEL_FLOAT_CANDIDATES: tuple[str, ...] = (
    "prev_close", "prev_rth_vol_1td", "prev_rth_dollar_vol_1td",
    "high_1td", "low_1td", "high_5td", "low_5td",
    "high_20td", "low_20td", "high_60td", "low_60td",
    "avg_rth_vol_5td", "std_rth_vol_5td", "avg_log_rth_vol_5td", "std_log_rth_vol_5td",
    "avg_rth_dollar_vol_5td", "avg_rth_vol_20td", "std_rth_vol_20td",
    "avg_log_rth_vol_20td", "std_log_rth_vol_20td", "avg_rth_dollar_vol_20td",
    "avg_rth_vol_60td", "std_rth_vol_60td", "avg_log_rth_vol_60td",
    "std_log_rth_vol_60td", "avg_rth_dollar_vol_60td", "avg_range_pct_20td",
)


def _fetchone(con: duckdb.DuckDBPyConnection, sql: str) -> tuple:
    row = con.execute(sql).fetchone()
    if row is None:
        raise RuntimeError(f"Expected row from query: {sql.strip()[:120]}")
    return row


def validate_ew_benchmark_for_date(
    con: duckdb.DuckDBPyConnection,
    day: dt.date,
    sess: SessionInfo,
    *,
    universe_id: str,
    derived_storage: StorageBackend,
    existing_files: set[str],
    tmp: Path,
    require_all: bool,
    stage_fn: StageFn,
    issue_cls: IssueFactory,
) -> tuple[int, list[Any]]:
    """Validate `ew_sp500_1s` dense grid, monotonicity, constituent, and return invariants."""
    day_iso = day.isoformat()
    bench_rel = ew_benchmark_rel_path(day, universe_id=universe_id)
    issues: list[Any] = []
    if bench_rel not in existing_files:
        msg = f"Missing {bench_rel}"
        return 0, ([issue_cls("ew_sp500_1s", day_iso, "missing_table", msg)] if require_all else [])

    bench_local = stage_fn(derived_storage, bench_rel, tmp)
    bench_sql = _quote_sql_str(str(bench_local))
    missing = validate_parquet_schema(bench_local, "derived.benchmarks.ew_sp500_1s")
    if missing:
        msg = f"Missing catalog columns: {missing}"
        return 1, [issue_cls("ew_sp500_1s", day_iso, "catalog_columns", msg)]

    expected_rows = sess.session_duration_s
    expected_min_ts = sess.rth_open_ts_ns + 1_000_000_000
    expected_max_ts = sess.rth_close_ts_ns
    row_cnt, bad_ts, bad_active, bad_idx, bad_vals, bad_bounds, max_active = _fetchone(
        con,
        f"""
        WITH ordered AS (
            SELECT
                trading_date, sec_since_open, bucket_end_ts,
                LAG(bucket_end_ts) OVER (ORDER BY sec_since_open) AS prev_ts,
                universe_constituents, active_constituents, traded_constituents,
                LAG(active_constituents) OVER (ORDER BY sec_since_open) AS prev_active,
                ew_ret_1s, ew_index,
                LAG(ew_index) OVER (ORDER BY sec_since_open) AS prev_idx,
                ew_cum_log_ret, ew_dollar_volume_1s, max_constituent_abs_ret_1s
            FROM read_parquet({bench_sql})
        )
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE prev_ts IS NOT NULL AND bucket_end_ts <= prev_ts),
            COUNT(*) FILTER (WHERE prev_active IS NOT NULL AND active_constituents < prev_active),
            COUNT(*) FILTER (WHERE ew_index IS NULL OR NOT isfinite(ew_index) OR ew_index <= 0),
            COUNT(*) FILTER (
                WHERE trading_date IS NULL OR trading_date != DATE '{day_iso}'
                   OR sec_since_open IS NULL OR bucket_end_ts IS NULL
                   OR bucket_end_ts != (
                       {sess.rth_open_ts_ns} + sec_since_open::BIGINT * 1000000000
                   )
                   OR ew_ret_1s IS NULL OR NOT isfinite(ew_ret_1s)
                   OR ew_cum_log_ret IS NULL OR NOT isfinite(ew_cum_log_ret)
                   OR ew_dollar_volume_1s IS NULL OR NOT isfinite(ew_dollar_volume_1s)
                   OR ew_dollar_volume_1s < 0
                   OR max_constituent_abs_ret_1s IS NULL OR NOT isfinite(max_constituent_abs_ret_1s)
                   OR max_constituent_abs_ret_1s < 0
                   OR universe_constituents IS NULL OR active_constituents IS NULL
                   OR traded_constituents IS NULL
                   OR active_constituents > universe_constituents
                   OR traded_constituents > active_constituents
                   OR (
                       ew_index IS NOT NULL AND isfinite(ew_index) AND ew_index > 0
                       AND ew_cum_log_ret IS NOT NULL AND isfinite(ew_cum_log_ret)
                       AND ABS(LN(ew_index) - ew_cum_log_ret) > 1e-9
                   )
                   OR (
                       prev_idx IS NOT NULL AND isfinite(prev_idx) AND prev_idx > 0
                       AND ew_index IS NOT NULL AND isfinite(ew_index)
                       AND ew_ret_1s IS NOT NULL AND isfinite(ew_ret_1s)
                       AND ABS(ew_ret_1s - (ew_index / prev_idx - 1.0)) > 1e-9
                   )
                   OR (prev_idx IS NULL AND ew_ret_1s IS NOT NULL AND ABS(ew_ret_1s) > 1e-12)
            ),
            CASE
                WHEN COUNT(*) > 0 AND (
                    MIN(sec_since_open) != 1 OR MAX(sec_since_open) != {expected_rows}
                    OR MIN(bucket_end_ts) != {expected_min_ts}
                    OR MAX(bucket_end_ts) != {expected_max_ts}
                )
                THEN 1 ELSE 0
            END,
            COALESCE(MAX(active_constituents), 0)
        FROM ordered
        """,
    )
    if row_cnt != expected_rows:
        issues.append(
            issue_cls(
                "ew_sp500_1s",
                day_iso,
                "dense_grid_rows",
                f"Expected {expected_rows} rows, found {row_cnt}.",
            )
        )
    if row_cnt > 0 and max_active <= 0:
        issues.append(
            issue_cls(
                "ew_sp500_1s",
                day_iso,
                "nonzero_active_constituents",
                "MAX(active_constituents) <= 0 for ew_sp500_1s.",
            )
        )
    checks = (
        (bad_ts, "monotonic_ts", f"Found {bad_ts} non-increasing bucket_end_ts rows."),
        (
            bad_active,
            "monotonic_active_constituents",
            f"Found {bad_active} decreasing active_constituents rows.",
        ),
        (
            bad_idx,
            "finite_positive_index",
            f"Found {bad_idx} non-finite or non-positive ew_index rows.",
        ),
        (
            bad_vals,
            "benchmark_value_invariants",
            f"Found {bad_vals} rows failing finite/constituent/log-index/return invariants.",
        ),
        (
            bad_bounds,
            "timestamp_bounds",
            "ew_sp500_1s min/max sec_since_open or bucket_end_ts does not match NYSE session "
            "bounds.",
        ),
    )
    for count, rule, detail in checks:
        if count > 0:
            issues.append(issue_cls("ew_sp500_1s", day_iso, rule, detail))
    return 1, issues


def _check_session_level_dates_and_meta(
    con: duckdb.DuckDBPyConnection,
    day: dt.date,
    sess: SessionInfo,
    lv_sql: str,
    lv_cols: set[str],
    issue_cls: IssueFactory,
) -> list[Any]:
    day_iso = day.isoformat()
    issues: list[Any] = []
    meta_preds = [f"(trading_date IS NULL OR trading_date != DATE '{day_iso}')"]
    if "is_early_close" in lv_cols:
        meta_preds.append(
            f"(is_early_close IS NULL OR is_early_close != {str(sess.is_early_close).upper()})"
        )
    if {"history_td_count", "calendar_td_available"}.issubset(lv_cols):
        meta_preds.append(
            "(history_td_count IS NOT NULL AND calendar_td_available IS NOT NULL "
            "AND history_td_count > calendar_td_available)"
        )
    (bad_meta,) = _fetchone(
        con,
        f"SELECT COUNT(*) FROM read_parquet({lv_sql}) WHERE {' OR '.join(meta_preds)}",
    )
    if bad_meta > 0:
        issues.append(
            issue_cls(
                "session_levels",
                day_iso,
                "session_metadata_bounds",
                f"Found {bad_meta} rows with invalid trading_date, is_early_close, or "
                "history_td_count > calendar_td_available.",
            )
        )

    present_date_cols = [c for c in _SESSION_LEVEL_DATE_COLS if c in lv_cols]
    if present_date_cols:
        pred_parts: list[str] = []
        for col in present_date_cols:
            pred_parts.append(f"({col} IS NOT NULL AND {col} >= trading_date)")
            for w in (1, 5, 20, 60):
                if col.endswith(f"_{w}td_date"):
                    win_days = prior_trading_days(day, w, exclude_early_close=False)
                    if win_days:
                        pred_parts.append(
                            f"({col} IS NOT NULL AND {col} < DATE '{win_days[0].isoformat()}')"
                        )
                    break
        (future_lv,) = _fetchone(
            con,
            f"SELECT COUNT(*) FROM read_parquet({lv_sql}) WHERE {' OR '.join(pred_parts)}",
        )
        if future_lv > 0:
            issues.append(
                issue_cls(
                    "session_levels",
                    day_iso,
                    "strict_causality",
                    f"Found {future_lv} rows with level date outside strict [T-W, T-1] window.",
                )
            )
    return issues


def validate_session_levels_for_date(
    con: duckdb.DuckDBPyConnection,
    day: dt.date,
    sess: SessionInfo,
    *,
    derived_storage: StorageBackend,
    existing_files: set[str],
    tmp: Path,
    require_all: bool,
    stage_fn: StageFn,
    issue_cls: IssueFactory,
) -> tuple[int, list[Any]]:
    """Validate `session_levels` schema, causality, monotonicity, and value bounds."""
    day_iso = day.isoformat()
    lv_rel = session_levels_rel_path(day)
    issues: list[Any] = []
    if lv_rel not in existing_files:
        if require_all:
            issues.append(
                issue_cls("session_levels", day_iso, "missing_table", f"Missing {lv_rel}")
            )
        return 0, issues

    lv_local = stage_fn(derived_storage, lv_rel, tmp)
    lv_sql = _quote_sql_str(str(lv_local))
    missing = validate_parquet_schema(lv_local, "derived.baselines.session_levels")
    if missing:
        issues.append(
            issue_cls(
                "session_levels",
                day_iso,
                "catalog_columns",
                f"Missing catalog columns: {missing}",
            )
        )
        return 1, issues

    lv_cnt, dup_count = _fetchone(
        con,
        f"SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT composite_figi) FROM read_parquet({lv_sql})",
    )
    if lv_cnt == 0:
        issues.append(
            issue_cls("session_levels", day_iso, "non_empty", "session_levels table has 0 rows.")
        )
    if dup_count > 0:
        issues.append(
            issue_cls(
                "session_levels",
                day_iso,
                "unique_figi",
                f"Found {dup_count} duplicate composite_figi rows.",
            )
        )

    lv_cols = {
        str(r[0])
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({lv_sql})").fetchall()
    }
    issues.extend(
        _check_session_level_dates_and_meta(con, day, sess, lv_sql, lv_cols, issue_cls)
    )

    (mono_bad,) = _fetchone(
        con,
        f"""
        SELECT COUNT(*)
        FROM read_parquet({lv_sql})
        WHERE (high_1td IS NOT NULL AND high_5td IS NOT NULL AND high_1td > high_5td + 1e-9)
           OR (high_5td IS NOT NULL AND high_20td IS NOT NULL AND high_5td > high_20td + 1e-9)
           OR (high_20td IS NOT NULL AND high_60td IS NOT NULL AND high_20td > high_60td + 1e-9)
           OR (low_1td IS NOT NULL AND low_5td IS NOT NULL AND low_1td + 1e-9 < low_5td)
           OR (low_5td IS NOT NULL AND low_20td IS NOT NULL AND low_5td + 1e-9 < low_20td)
           OR (low_20td IS NOT NULL AND low_60td IS NOT NULL AND low_20td + 1e-9 < low_60td)
        """,
    )
    if mono_bad > 0:
        issues.append(
            issue_cls(
                "session_levels",
                day_iso,
                "monotone_nesting",
                f"Found {mono_bad} rows violating nested high/low monotonicity.",
            )
        )

    lv_bound_preds = [
        f"({c} IS NOT NULL AND NOT isfinite({c}))"
        for c in _LEVEL_FLOAT_CANDIDATES
        if c in lv_cols
    ]
    for w in (1, 5, 20, 60):
        if f"low_{w}td" in lv_cols and f"high_{w}td" in lv_cols:
            lv_bound_preds.append(
                f"(low_{w}td IS NOT NULL AND high_{w}td IS NOT NULL "
                f"AND low_{w}td > high_{w}td + 1e-9)"
            )
    if {"prev_close", "low_1td", "high_1td"}.issubset(lv_cols):
        lv_bound_preds.append(
            "(prev_close IS NOT NULL AND low_1td IS NOT NULL AND high_1td IS NOT NULL AND "
            "(prev_close < low_1td - 1e-9 OR prev_close > high_1td + 1e-9))"
        )
    if lv_bound_preds:
        (lv_bad,) = _fetchone(
            con,
            f"SELECT COUNT(*) FROM read_parquet({lv_sql}) WHERE {' OR '.join(lv_bound_preds)}",
        )
        if lv_bad > 0:
            issues.append(
                issue_cls(
                    "session_levels",
                    day_iso,
                    "level_value_bounds",
                    f"Found {lv_bad} rows with non-finite values, low > high, or "
                    "prev_close outside [low_1td, high_1td].",
                )
            )

    if {"history_td_count", "avg_rth_vol_60td"}.issubset(lv_cols):
        max_hist, non_null_v60 = _fetchone(
            con,
            f"""
            SELECT COALESCE(MAX(history_td_count), 0),
                   COUNT(*) FILTER (WHERE avg_rth_vol_60td IS NOT NULL)
            FROM read_parquet({lv_sql})
            """,
        )
        min_60 = min_effective_days(60)
        if int(max_hist) >= min_60 and int(non_null_v60) == 0:
            issues.append(
                issue_cls(
                    "session_levels",
                    day_iso,
                    "no_early_close_60td_collapse",
                    f"max history_td_count={max_hist} (>= {min_60}) but all "
                    "avg_rth_vol_60td values are NULL.",
                )
            )
    return 1, issues
