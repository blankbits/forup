"""Validation checks for `trades_1s`, `rth_daily_summary`, and `tod_10s_daily`."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
from forup_lake.calendar import SessionInfo
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.paths import (
    rth_daily_summary_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.storage import StorageBackend

from derived_market_data.bars import TOD_10S_ROLLUP_BIN_WIDTH_S

StageFn = Callable[[StorageBackend, str, Path], Path]
IssueFactory = Callable[[str, str, str, str], Any]


def _fetchone(con: duckdb.DuckDBPyConnection, sql: str) -> tuple:
    row = con.execute(sql).fetchone()
    if row is None:
        raise RuntimeError(f"Expected row from query: {sql.strip()[:120]}")
    return row


def _opt_pos_finite(col: str) -> str:
    return f"({col} IS NOT NULL AND (NOT isfinite({col}) OR {col} <= 0))"


def validate_trades_1s_for_date(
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
    """Validate `trades_1s` schema, uniqueness, positivity, and bucket invariants."""
    day_iso, bars_rel = day.isoformat(), trades_1s_rel_path(day)
    if bars_rel not in existing_files:
        msg = f"Missing {bars_rel}"
        return 0, ([issue_cls("trades_1s", day_iso, "missing_table", msg)] if require_all else [])

    bars_local = stage_fn(derived_storage, bars_rel, tmp)
    bars_sql = _quote_sql_str(str(bars_local))
    schema_errs = validate_parquet_schema(bars_local, "derived.bars.trades_1s")
    if schema_errs:
        msg = f"Catalog schema violations: {schema_errs}"
        return 1, [issue_cls("trades_1s", day_iso, "catalog_schema", msg)]

    issues: list[Any] = []
    bar_cnt, dup_bars = _fetchone(
        con,
        "SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT (composite_figi, bucket_end_ts)) "
        f"FROM read_parquet({bars_sql})",
    )
    if bar_cnt == 0:
        issues.append(issue_cls("trades_1s", day_iso, "non_empty", "trades_1s table has 0 rows."))
    if dup_bars > 0:
        msg = f"Found {dup_bars} duplicate (composite_figi, bucket_end_ts) rows."
        issues.append(issue_cls("trades_1s", day_iso, "unique_figi_ts", msg))

    pos_cols = (
        "open",
        "high",
        "low",
        "close",
        "settled_high_override",
        "settled_low_override",
        "settled_close_override",
    )
    preds = [
        *(_opt_pos_finite(c) for c in pos_cols),
        "(high IS NOT NULL AND low IS NOT NULL AND low > high + 1e-9)",
        "(open IS NOT NULL AND low IS NOT NULL AND open < low - 1e-9)",
        "(open IS NOT NULL AND high IS NOT NULL AND open > high + 1e-9)",
        "(close IS NOT NULL AND low IS NOT NULL AND close < low - 1e-9)",
        "(close IS NOT NULL AND high IS NOT NULL AND close > high + 1e-9)",
        "dollar_volume IS NULL OR NOT isfinite(dollar_volume) OR dollar_volume < 0",
        "volume IS NULL OR volume < 0 OR stale_volume IS NULL OR stale_volume < 0",
        "odd_lot_volume IS NULL OR odd_lot_volume < 0 OR odd_lot_volume > volume",
        "iso_volume IS NULL OR iso_volume < 0 OR iso_volume > volume",
        "trade_count IS NULL OR price_eligible_count IS NULL OR price_eligible_count > trade_count",
        "(settled_dollar_volume_override IS NOT NULL AND "
        "(NOT isfinite(settled_dollar_volume_override) OR settled_dollar_volume_override < 0))",
        "(settled_volume_override IS NOT NULL AND settled_volume_override < 0)",
        "(settled_high_override IS NOT NULL AND settled_low_override IS NOT NULL "
        "AND settled_low_override > settled_high_override + 1e-9)",
        "(settled_close_override IS NOT NULL AND settled_low_override IS NOT NULL "
        "AND settled_close_override < settled_low_override - 1e-9)",
        "(settled_close_override IS NOT NULL AND settled_high_override IS NOT NULL "
        "AND settled_close_override > settled_high_override + 1e-9)",
        "(first_sip_offset_ns IS NOT NULL AND last_sip_offset_ns IS NOT NULL "
        "AND first_sip_offset_ns > last_sip_offset_ns)",
        "(last_sip_offset_ns IS NOT NULL AND last_sip_offset_ns >= 1000000000)",
        f"bucket_end_ts IS NULL OR sec_since_open IS NULL OR bucket_end_ts != "
        f"({sess.rth_open_ts_ns} + sec_since_open::BIGINT * 1000000000)",
        f"is_rth IS NULL OR is_rth != (sec_since_open BETWEEN 1 AND {sess.session_duration_s})",
    ]
    (bad_bars,) = _fetchone(
        con, f"SELECT COUNT(*) FROM read_parquet({bars_sql}) WHERE {' OR '.join(preds)}"
    )
    if bad_bars > 0:
        msg = f"Found {bad_bars} rows violating OHLCV/finite/offset/RTH invariants."
        issues.append(issue_cls("trades_1s", day_iso, "ohlcv_invariants", msg))
    return 1, issues


def validate_rth_daily_summary_for_date(
    con: duckdb.DuckDBPyConnection,
    day: dt.date,
    *,
    derived_storage: StorageBackend,
    existing_files: set[str],
    tmp: Path,
    require_all: bool,
    stage_fn: StageFn,
    issue_cls: IssueFactory,
) -> tuple[int, str | None, list[Any]]:
    """Validate `rth_daily_summary` schema, non-emptiness, uniqueness, and OHLCV bounds."""
    day_iso, sum_rel = day.isoformat(), rth_daily_summary_rel_path(day)
    if sum_rel not in existing_files:
        iss = [issue_cls("rth_daily_summary", day_iso, "missing_table", f"Missing {sum_rel}")]
        return 0, None, (iss if require_all else [])

    sum_local = stage_fn(derived_storage, sum_rel, tmp)
    sum_sql = _quote_sql_str(str(sum_local))
    missing = validate_parquet_schema(sum_local, "derived.rollups.rth_daily_summary")
    if missing:
        msg = f"Missing catalog columns: {missing}"
        return 1, None, [issue_cls("rth_daily_summary", day_iso, "catalog_columns", msg)]

    issues: list[Any] = []
    sum_cnt, dup_sum = _fetchone(
        con,
        f"SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT composite_figi) FROM read_parquet({sum_sql})",
    )
    if sum_cnt == 0:
        msg = "rth_daily_summary table has 0 rows."
        issues.append(issue_cls("rth_daily_summary", day_iso, "non_empty", msg))
    if dup_sum > 0:
        msg = f"Found {dup_sum} duplicate composite_figi rows."
        issues.append(issue_cls("rth_daily_summary", day_iso, "unique_figi", msg))

    sum_cols = {
        str(r[0])
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({sum_sql}) LIMIT 0").fetchall()
    }
    preds = [
        f"trading_date IS NULL OR trading_date != DATE '{day_iso}'",
        "settled_high IS NULL OR NOT isfinite(settled_high) OR settled_high <= 0",
        "settled_low IS NULL OR NOT isfinite(settled_low) OR settled_low <= 0",
        _opt_pos_finite("settled_close"),
        "settled_rth_volume IS NULL OR settled_rth_volume < 0",
        "settled_rth_dollar_volume IS NULL OR NOT isfinite(settled_rth_dollar_volume)",
        "settled_rth_dollar_volume < 0",
        "settled_low > settled_high + 1e-9",
        "(settled_close IS NOT NULL AND settled_close < settled_low - 1e-9)",
        "(settled_close IS NOT NULL AND settled_close > settled_high + 1e-9)",
    ]
    if "settled_closing_auction_volume" in sum_cols:
        preds.extend(
            [
                "settled_closing_auction_volume IS NULL OR settled_closing_auction_volume < 0",
                "settled_closing_auction_volume > settled_rth_volume",
                "settled_closing_auction_dollar_volume IS NULL",
                "NOT isfinite(settled_closing_auction_dollar_volume)",
                "settled_closing_auction_dollar_volume < 0",
                "settled_closing_auction_dollar_volume > settled_rth_dollar_volume + 1e-6",
            ]
        )
    (bad_sum,) = _fetchone(
        con, f"SELECT COUNT(*) FROM read_parquet({sum_sql}) WHERE {' OR '.join(preds)}"
    )
    if bad_sum > 0:
        msg = f"Found {bad_sum} rows violating settled daily OHLCV bounds."
        issues.append(issue_cls("rth_daily_summary", day_iso, "ohlcv_invariants", msg))
    return 1, sum_sql, issues


def validate_tod_10s_daily_for_date(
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
) -> tuple[int, str | None, list[Any]]:
    """Validate `tod_10s_daily` schema, non-emptiness, uniqueness, and bin bounds."""
    day_iso, tod_rel = day.isoformat(), tod_10s_daily_rel_path(day)
    if tod_rel not in existing_files:
        msg = f"Missing {tod_rel}"
        return (
            0,
            None,
            ([issue_cls("tod_10s_daily", day_iso, "missing_table", msg)] if require_all else []),
        )

    tod_local = stage_fn(derived_storage, tod_rel, tmp)
    tod_sql = _quote_sql_str(str(tod_local))
    missing = validate_parquet_schema(tod_local, "derived.rollups.tod_10s_daily")
    if missing:
        msg = f"Missing catalog columns: {missing}"
        return 1, None, [issue_cls("tod_10s_daily", day_iso, "catalog_columns", msg)]

    issues: list[Any] = []
    max_bins = sess.session_duration_s // TOD_10S_ROLLUP_BIN_WIDTH_S
    tod_cnt, dup_tod = _fetchone(
        con,
        "SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT (composite_figi, bin_idx)) "
        f"FROM read_parquet({tod_sql})",
    )
    if tod_cnt == 0:
        issues.append(
            issue_cls("tod_10s_daily", day_iso, "non_empty", "tod_10s_daily table has 0 rows.")
        )
    if dup_tod > 0:
        msg = f"Found {dup_tod} duplicate (composite_figi, bin_idx) rows."
        issues.append(issue_cls("tod_10s_daily", day_iso, "unique_figi_bin", msg))
    (bad_tod,) = _fetchone(
        con,
        f"SELECT COUNT(*) FROM read_parquet({tod_sql}) "
        f"WHERE trading_date IS NULL OR trading_date != DATE '{day_iso}' "
        f"OR bin_idx IS NULL OR bin_idx < 0 OR bin_idx >= {max_bins} "
        "OR settled_volume IS NULL OR settled_volume < 0",
    )
    if bad_tod > 0:
        msg = f"Found {bad_tod} rows violating bin_idx or volume bounds."
        issues.append(issue_cls("tod_10s_daily", day_iso, "bin_bounds", msg))
    return 1, tod_sql, issues


def validate_tod_reconciliation(
    con: duckdb.DuckDBPyConnection,
    day_iso: str,
    sum_sql_valid: str,
    tod_sql_valid: str,
    *,
    issue_cls: IssueFactory,
) -> list[Any]:
    """Reconcile `SUM(tod_10s_daily.settled_volume)` against continuous RTH settled volume."""
    rth_sum_cols = {
        str(r[0])
        for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet({sum_sql_valid}) LIMIT 0"
        ).fetchall()
    }
    cont_vol_expr = (
        "COALESCE(r.settled_rth_volume, 0) - COALESCE(r.settled_closing_auction_volume, 0)"
        if "settled_closing_auction_volume" in rth_sum_cols
        else "COALESCE(r.settled_rth_volume, 0)"
    )
    (vol_mismatch,) = _fetchone(
        con,
        f"""
        WITH tod_tot AS (
            SELECT composite_figi, SUM(settled_volume)::BIGINT AS tod_vol
            FROM read_parquet({tod_sql_valid}) GROUP BY composite_figi
        )
        SELECT COUNT(*) FROM read_parquet({sum_sql_valid}) AS r
        FULL OUTER JOIN tod_tot AS t ON r.composite_figi = t.composite_figi
        WHERE ({cont_vol_expr}) != COALESCE(t.tod_vol, 0)
        """,
    )
    if vol_mismatch > 0:
        msg = (
            f"Found {vol_mismatch} symbols where SUM(tod_10s_daily) != "
            "continuous RTH settled volume."
        )
        return [issue_cls("tod_10s_daily", day_iso, "tod_volume_reconciliation", msg)]
    return []
