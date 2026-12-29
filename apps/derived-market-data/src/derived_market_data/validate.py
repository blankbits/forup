"""Schema, causality, monotonicity, and uniqueness QA validator for foundational derived data."""

from __future__ import annotations

import datetime as dt
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb
from forup_lake.calendar import min_effective_days, session_info
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import configure_duckdb_from_config
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.paths import (
    ew_benchmark_rel_path,
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.storage import StorageBackend, stage_local_input

from derived_market_data.bars import TOD_10S_ROLLUP_BIN_WIDTH_S
from derived_market_data.config import DerivedMarketDataConfig

_SESSION_LEVEL_DATE_COLS: tuple[str, ...] = (
    "high_1td_date",
    "low_1td_date",
    "high_5td_date",
    "low_5td_date",
    "high_20td_date",
    "low_20td_date",
    "high_60td_date",
    "low_60td_date",
)


@dataclass(frozen=True)
class ValidationIssue:
    stage: str
    trading_date: str
    rule: str
    detail: str


@dataclass(frozen=True)
class ValidationReport:
    dates_checked: int
    tables_checked: int
    issues: list[ValidationIssue]

    @property
    def ok(self) -> bool:
        return not self.issues

    def to_dict(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "dates_checked": self.dates_checked,
            "tables_checked": self.tables_checked,
            "issue_count": len(self.issues),
            "issues": [asdict(i) for i in self.issues],
        }


def _fetchone(con: duckdb.DuckDBPyConnection, sql: str) -> tuple:
    row = con.execute(sql).fetchone()
    if row is None:
        raise RuntimeError(f"Expected row from query: {sql.strip()[:120]}")
    return row


def _stage_unique(derived_storage: StorageBackend, rel_path: str, tmp: Path) -> Path:
    return stage_local_input(
        derived_storage,
        rel_path,
        tmp,
        filename=rel_path.replace("/", "__"),
    )


def validate_derived_dates(
    dates: list[dt.date],
    *,
    config: DerivedMarketDataConfig,
    derived_storage: StorageBackend,
    require_all: bool = False,
    allow_empty: bool = False,
) -> ValidationReport:
    """Run catalog, uniqueness, causality, and monotonicity invariants across all 5 tables."""
    issues: list[ValidationIssue] = []
    tables_checked = 0
    unique_dates = sorted(set(dates))

    base_scratch = Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    bench_prefix = f"benchmarks/ew_{config.universe.universe_id.lower()}_1s/v=1/"
    existing_files: set[str] = set()
    for prefix in (
        "bars/trades_1s/v=3/",
        "rollups/rth_daily_summary/v=1/",
        "rollups/tod_10s_daily/v=1/",
        bench_prefix,
        "baselines/session_levels/v=1/",
    ):
        existing_files.update(derived_storage.list_files(prefix))

    duck_tmpdir = tempfile.TemporaryDirectory(prefix="dmd_duck_", dir=base_scratch)
    duck_tmp = Path(duck_tmpdir.name)
    con = duckdb.connect(database=":memory:")
    try:
        configure_duckdb_from_config(con, config.parquet, duck_tmp, preserve_insertion_order=False)
        for day in unique_dates:
            with tempfile.TemporaryDirectory(prefix="dmd_val_", dir=base_scratch) as tmpdir:
                tmp = Path(tmpdir)
                day_iso = day.isoformat()
                sess = session_info(day)
                sum_sql_valid: str | None = None
                tod_sql_valid: str | None = None

                # 1. trades_1s checks
                bars_rel = trades_1s_rel_path(day)
                if bars_rel in existing_files:
                    tables_checked += 1
                    bars_local = _stage_unique(derived_storage, bars_rel, tmp)
                    bars_sql = _quote_sql_str(str(bars_local))
                    schema_errs = validate_parquet_schema(bars_local, "derived.bars.trades_1s")
                    if schema_errs:
                        issues.append(
                            ValidationIssue(
                                "trades_1s",
                                day_iso,
                                "catalog_schema",
                                f"Catalog schema violations: {schema_errs}",
                            )
                        )
                    else:
                        (dup_bars,) = _fetchone(
                            con,
                            f"""
                            SELECT COUNT(*) - COUNT(DISTINCT (composite_figi, bucket_end_ts))
                            FROM read_parquet({bars_sql})
                            """,
                        )
                        if dup_bars > 0:
                            issues.append(
                                ValidationIssue(
                                    "trades_1s",
                                    day_iso,
                                    "unique_figi_ts",
                                    f"Found {dup_bars} duplicate (composite_figi, bucket_end_ts) "
                                    "rows.",
                                )
                            )
                        (bad_bars,) = _fetchone(
                            con,
                            f"""
                            SELECT COUNT(*)
                            FROM read_parquet({bars_sql})
                            WHERE (high IS NOT NULL AND low IS NOT NULL AND low > high + 1e-9)
                               OR (open IS NOT NULL AND low IS NOT NULL AND open < low - 1e-9)
                               OR (open IS NOT NULL AND high IS NOT NULL AND open > high + 1e-9)
                               OR (close IS NOT NULL AND low IS NOT NULL AND close < low - 1e-9)
                               OR (close IS NOT NULL AND high IS NOT NULL AND close > high + 1e-9)
                               OR (open IS NOT NULL AND NOT isfinite(open))
                               OR (high IS NOT NULL AND NOT isfinite(high))
                               OR (low IS NOT NULL AND NOT isfinite(low))
                               OR (close IS NOT NULL AND NOT isfinite(close))
                               OR dollar_volume IS NULL
                               OR NOT isfinite(dollar_volume)
                               OR volume < 0
                               OR stale_volume < 0
                               OR dollar_volume < 0
                               OR (
                                   settled_high_override IS NOT NULL
                                   AND NOT isfinite(settled_high_override)
                               )
                               OR (
                                   settled_low_override IS NOT NULL
                                   AND NOT isfinite(settled_low_override)
                               )
                               OR (
                                   settled_close_override IS NOT NULL
                                   AND NOT isfinite(settled_close_override)
                               )
                               OR (
                                   settled_dollar_volume_override IS NOT NULL
                                   AND (
                                       NOT isfinite(settled_dollar_volume_override)
                                       OR settled_dollar_volume_override < 0
                                   )
                               )
                               OR (
                                   settled_volume_override IS NOT NULL
                                   AND settled_volume_override < 0
                               )
                               OR (
                                   settled_high_override IS NOT NULL
                                   AND settled_low_override IS NOT NULL
                                   AND settled_low_override > settled_high_override + 1e-9
                               )
                               OR (
                                   settled_close_override IS NOT NULL
                                   AND settled_low_override IS NOT NULL
                                   AND settled_close_override < settled_low_override - 1e-9
                               )
                               OR (
                                   settled_close_override IS NOT NULL
                                   AND settled_high_override IS NOT NULL
                                   AND settled_close_override > settled_high_override + 1e-9
                               )
                               OR (
                                   first_sip_offset_ns IS NOT NULL
                                   AND last_sip_offset_ns IS NOT NULL
                                   AND first_sip_offset_ns > last_sip_offset_ns
                               )
                               OR (
                                   last_sip_offset_ns IS NOT NULL
                                   AND last_sip_offset_ns >= 1000000000
                               )
                               OR (
                                   is_rth != (
                                       sec_since_open BETWEEN 1 AND {sess.session_duration_s}
                                   )
                               )
                            """,
                        )
                        if bad_bars > 0:
                            issues.append(
                                ValidationIssue(
                                    "trades_1s",
                                    day_iso,
                                    "ohlcv_invariants",
                                    f"Found {bad_bars} rows violating OHLCV/finite/offset/RTH "
                                    "invariants.",
                                )
                            )
                elif require_all:
                    issues.append(
                        ValidationIssue(
                            "trades_1s", day_iso, "missing_table", f"Missing {bars_rel}"
                        )
                    )

                # 2. rth_daily_summary checks
                sum_rel = rth_daily_summary_rel_path(day)
                if sum_rel in existing_files:
                    tables_checked += 1
                    sum_local = _stage_unique(derived_storage, sum_rel, tmp)
                    sum_sql = _quote_sql_str(str(sum_local))
                    missing = validate_parquet_schema(
                        sum_local, "derived.rollups.rth_daily_summary"
                    )
                    if missing:
                        issues.append(
                            ValidationIssue(
                                "rth_daily_summary",
                                day_iso,
                                "catalog_columns",
                                f"Missing catalog columns: {missing}",
                            )
                        )
                    else:
                        sum_sql_valid = sum_sql
                        (dup_sum,) = _fetchone(
                            con,
                            f"SELECT COUNT(*) - COUNT(DISTINCT composite_figi) "
                            f"FROM read_parquet({sum_sql})",
                        )
                        if dup_sum > 0:
                            issues.append(
                                ValidationIssue(
                                    "rth_daily_summary",
                                    day_iso,
                                    "unique_figi",
                                    f"Found {dup_sum} duplicate composite_figi rows.",
                                )
                            )
                        sum_cols = {
                            str(r[0])
                            for r in con.execute(
                                f"DESCRIBE SELECT * FROM read_parquet({sum_sql}) LIMIT 0"
                            ).fetchall()
                        }
                        has_ca_vol = "settled_closing_auction_volume" in sum_cols
                        ca_check = (
                            "OR settled_closing_auction_volume < 0 "
                            "OR settled_closing_auction_volume > settled_rth_volume "
                            "OR settled_closing_auction_dollar_volume IS NULL "
                            "OR NOT isfinite(settled_closing_auction_dollar_volume) "
                            "OR settled_closing_auction_dollar_volume < 0 "
                            "OR settled_closing_auction_dollar_volume "
                            "> settled_rth_dollar_volume + 1e-6 "
                            if has_ca_vol
                            else ""
                        )
                        (bad_sum,) = _fetchone(
                            con,
                            f"""
                            SELECT COUNT(*)
                            FROM read_parquet({sum_sql})
                            WHERE NOT isfinite(settled_high)
                               OR NOT isfinite(settled_low)
                               OR (settled_close IS NOT NULL AND NOT isfinite(settled_close))
                               OR NOT isfinite(settled_rth_dollar_volume)
                               OR settled_low > settled_high + 1e-9
                               OR (settled_close IS NOT NULL AND settled_close < settled_low - 1e-9)
                               OR (
                                   settled_close IS NOT NULL
                                   AND settled_close > settled_high + 1e-9
                               )
                               OR settled_rth_volume < 0
                               OR settled_rth_dollar_volume < 0
                               {ca_check}
                            """,
                        )
                        if bad_sum > 0:
                            issues.append(
                                ValidationIssue(
                                    "rth_daily_summary",
                                    day_iso,
                                    "ohlcv_invariants",
                                    f"Found {bad_sum} rows violating settled daily OHLCV bounds.",
                                )
                            )
                elif require_all:
                    issues.append(
                        ValidationIssue(
                            "rth_daily_summary", day_iso, "missing_table", f"Missing {sum_rel}"
                        )
                    )

                # 3. tod_10s_daily checks
                tod_rel = tod_10s_daily_rel_path(day)
                if tod_rel in existing_files:
                    tables_checked += 1
                    tod_local = _stage_unique(derived_storage, tod_rel, tmp)
                    tod_sql = _quote_sql_str(str(tod_local))
                    missing = validate_parquet_schema(tod_local, "derived.rollups.tod_10s_daily")
                    if missing:
                        issues.append(
                            ValidationIssue(
                                "tod_10s_daily",
                                day_iso,
                                "catalog_columns",
                                f"Missing catalog columns: {missing}",
                            )
                        )
                    else:
                        tod_sql_valid = tod_sql
                        max_bins = sess.session_duration_s // TOD_10S_ROLLUP_BIN_WIDTH_S
                        (dup_tod,) = _fetchone(
                            con,
                            f"""
                            SELECT COUNT(*) - COUNT(DISTINCT (composite_figi, bin_idx))
                            FROM read_parquet({tod_sql})
                            """,
                        )
                        if dup_tod > 0:
                            issues.append(
                                ValidationIssue(
                                    "tod_10s_daily",
                                    day_iso,
                                    "unique_figi_bin",
                                    f"Found {dup_tod} duplicate (composite_figi, bin_idx) rows.",
                                )
                            )
                        (bad_tod,) = _fetchone(
                            con,
                            f"""
                            SELECT COUNT(*)
                            FROM read_parquet({tod_sql})
                            WHERE bin_idx < 0
                               OR bin_idx >= {max_bins}
                               OR settled_volume < 0
                            """,
                        )
                        if bad_tod > 0:
                            issues.append(
                                ValidationIssue(
                                    "tod_10s_daily",
                                    day_iso,
                                    "bin_bounds",
                                    f"Found {bad_tod} rows violating bin_idx or volume bounds.",
                                )
                            )
                elif require_all:
                    issues.append(
                        ValidationIssue(
                            "tod_10s_daily", day_iso, "missing_table", f"Missing {tod_rel}"
                        )
                    )

                if sum_sql_valid is not None and tod_sql_valid is not None:
                    rth_sum_cols = {
                        str(r[0])
                        for r in con.execute(
                            f"DESCRIBE SELECT * FROM read_parquet({sum_sql_valid}) LIMIT 0"
                        ).fetchall()
                    }
                    cont_vol_expr = (
                        "COALESCE(r.settled_rth_volume, 0) "
                        "- COALESCE(r.settled_closing_auction_volume, 0)"
                        if "settled_closing_auction_volume" in rth_sum_cols
                        else "COALESCE(r.settled_rth_volume, 0)"
                    )
                    (vol_mismatch,) = _fetchone(
                        con,
                        f"""
                        WITH tod_tot AS (
                            SELECT composite_figi, SUM(settled_volume)::BIGINT AS tod_vol
                            FROM read_parquet({tod_sql_valid})
                            GROUP BY composite_figi
                        )
                        SELECT COUNT(*)
                        FROM read_parquet({sum_sql_valid}) AS r
                        FULL OUTER JOIN tod_tot AS t
                          ON r.composite_figi = t.composite_figi
                        WHERE ({cont_vol_expr}) != COALESCE(t.tod_vol, 0)
                        """,
                    )
                    if vol_mismatch > 0:
                        issues.append(
                            ValidationIssue(
                                "tod_10s_daily",
                                day_iso,
                                "tod_volume_reconciliation",
                                f"Found {vol_mismatch} symbols where SUM(tod_10s_daily) != "
                                "continuous RTH settled volume.",
                            )
                        )

                # 4. ew_sp500_1s benchmark checks
                bench_rel = ew_benchmark_rel_path(day, universe_id=config.universe.universe_id)
                if bench_rel in existing_files:
                    tables_checked += 1
                    bench_local = _stage_unique(derived_storage, bench_rel, tmp)
                    bench_sql = _quote_sql_str(str(bench_local))
                    missing = validate_parquet_schema(
                        bench_local, "derived.benchmarks.ew_sp500_1s"
                    )
                    if missing:
                        issues.append(
                            ValidationIssue(
                                "ew_sp500_1s",
                                day_iso,
                                "catalog_columns",
                                f"Missing catalog columns: {missing}",
                            )
                        )
                    else:
                        expected_rows = session_info(day).session_duration_s
                        expected_min_ts = sess.rth_open_ts_ns + 1_000_000_000
                        expected_max_ts = sess.rth_close_ts_ns
                        (
                            row_cnt,
                            bad_ts,
                            bad_active,
                            bad_idx,
                            bad_vals,
                            bad_bounds,
                        ) = _fetchone(
                            con,
                            f"""
                            WITH ordered AS (
                                SELECT
                                    sec_since_open,
                                    bucket_end_ts,
                                    LAG(bucket_end_ts) OVER (ORDER BY sec_since_open) AS prev_ts,
                                    universe_constituents,
                                    active_constituents,
                                    traded_constituents,
                                    LAG(active_constituents) OVER (ORDER BY sec_since_open)
                                        AS prev_active,
                                    ew_ret_1s,
                                    ew_index,
                                    ew_cum_log_ret,
                                    ew_dollar_volume_1s,
                                    max_constituent_abs_ret_1s
                                FROM read_parquet({bench_sql})
                            )
                            SELECT
                                COUNT(*),
                                COUNT(*) FILTER (
                                    WHERE prev_ts IS NOT NULL AND bucket_end_ts <= prev_ts
                                ),
                                COUNT(*) FILTER (
                                    WHERE prev_active IS NOT NULL
                                      AND active_constituents < prev_active
                                ),
                                COUNT(*) FILTER (
                                    WHERE ew_index IS NULL
                                       OR NOT isfinite(ew_index)
                                       OR ew_index <= 0
                                ),
                                COUNT(*) FILTER (
                                    WHERE ew_ret_1s IS NULL OR NOT isfinite(ew_ret_1s)
                                       OR ew_cum_log_ret IS NULL OR NOT isfinite(ew_cum_log_ret)
                                       OR ew_dollar_volume_1s IS NULL
                                       OR NOT isfinite(ew_dollar_volume_1s)
                                       OR ew_dollar_volume_1s < 0
                                       OR max_constituent_abs_ret_1s IS NULL
                                       OR NOT isfinite(max_constituent_abs_ret_1s)
                                       OR max_constituent_abs_ret_1s < 0
                                       OR active_constituents > universe_constituents
                                       OR traded_constituents > active_constituents
                                       OR (
                                           ew_index IS NOT NULL AND isfinite(ew_index)
                                           AND ew_index > 0 AND ew_cum_log_ret IS NOT NULL
                                           AND isfinite(ew_cum_log_ret)
                                           AND ABS(LN(ew_index) - ew_cum_log_ret) > 1e-9
                                       )
                                ),
                                CASE
                                    WHEN COUNT(*) > 0 AND (
                                        MIN(sec_since_open) != 1
                                        OR MAX(sec_since_open) != {expected_rows}
                                        OR MIN(bucket_end_ts) != {expected_min_ts}
                                        OR MAX(bucket_end_ts) != {expected_max_ts}
                                    )
                                    THEN 1
                                    ELSE 0
                                END
                            FROM ordered
                            """,
                        )
                        if row_cnt != expected_rows:
                            issues.append(
                                ValidationIssue(
                                    "ew_sp500_1s",
                                    day_iso,
                                    "dense_grid_rows",
                                    f"Expected {expected_rows} rows, found {row_cnt}.",
                                )
                            )
                        if bad_ts > 0:
                            issues.append(
                                ValidationIssue(
                                    "ew_sp500_1s",
                                    day_iso,
                                    "monotonic_ts",
                                    f"Found {bad_ts} non-increasing bucket_end_ts rows.",
                                )
                            )
                        if bad_active > 0:
                            issues.append(
                                ValidationIssue(
                                    "ew_sp500_1s",
                                    day_iso,
                                    "monotonic_active_constituents",
                                    f"Found {bad_active} decreasing active_constituents rows.",
                                )
                            )
                        if bad_idx > 0:
                            issues.append(
                                ValidationIssue(
                                    "ew_sp500_1s",
                                    day_iso,
                                    "finite_positive_index",
                                    f"Found {bad_idx} non-finite or non-positive ew_index rows.",
                                )
                            )
                        if bad_vals > 0:
                            issues.append(
                                ValidationIssue(
                                    "ew_sp500_1s",
                                    day_iso,
                                    "benchmark_value_invariants",
                                    f"Found {bad_vals} rows failing finite/constituent/"
                                    "log-index invariants.",
                                )
                            )
                        if bad_bounds > 0:
                            issues.append(
                                ValidationIssue(
                                    "ew_sp500_1s",
                                    day_iso,
                                    "timestamp_bounds",
                                    "ew_sp500_1s min/max sec_since_open or bucket_end_ts "
                                    "does not match NYSE session bounds.",
                                )
                            )
                elif require_all:
                    issues.append(
                        ValidationIssue(
                            "ew_sp500_1s", day_iso, "missing_table", f"Missing {bench_rel}"
                        )
                    )

                # 5. session_levels checks
                lv_rel = session_levels_rel_path(day)
                if lv_rel in existing_files:
                    tables_checked += 1
                    lv_local = _stage_unique(derived_storage, lv_rel, tmp)
                    lv_sql = _quote_sql_str(str(lv_local))
                    missing = validate_parquet_schema(
                        lv_local, "derived.baselines.session_levels"
                    )
                    if missing:
                        issues.append(
                            ValidationIssue(
                                "session_levels",
                                day_iso,
                                "catalog_columns",
                                f"Missing catalog columns: {missing}",
                            )
                        )
                    else:
                        (dup_count,) = _fetchone(
                            con,
                            f"SELECT COUNT(*) - COUNT(DISTINCT composite_figi) "
                            f"FROM read_parquet({lv_sql})",
                        )
                        if dup_count > 0:
                            issues.append(
                                ValidationIssue(
                                    "session_levels",
                                    day_iso,
                                    "unique_figi",
                                    f"Found {dup_count} duplicate composite_figi rows.",
                                )
                            )

                        lv_cols = {
                            str(r[0])
                            for r in con.execute(
                                f"DESCRIBE SELECT * FROM read_parquet({lv_sql})"
                            ).fetchall()
                        }
                        present_date_cols = [c for c in _SESSION_LEVEL_DATE_COLS if c in lv_cols]
                        if present_date_cols:
                            pred = " OR ".join(
                                f"({col} IS NOT NULL AND {col} >= trading_date)"
                                for col in present_date_cols
                            )
                            (future_lv,) = _fetchone(
                                con,
                                f"SELECT COUNT(*) FROM read_parquet({lv_sql}) WHERE {pred}",
                            )
                            if future_lv > 0:
                                issues.append(
                                    ValidationIssue(
                                        "session_levels",
                                        day_iso,
                                        "strict_causality",
                                        f"Found {future_lv} rows with level date >= trading_date.",
                                    )
                                )

                        (mono_bad,) = _fetchone(
                            con,
                            f"""
                            SELECT COUNT(*)
                            FROM read_parquet({lv_sql})
                            WHERE (high_1td IS NOT NULL AND high_5td IS NOT NULL
                                   AND high_1td > high_5td + 1e-9)
                               OR (high_5td IS NOT NULL AND high_20td IS NOT NULL
                                   AND high_5td > high_20td + 1e-9)
                               OR (high_20td IS NOT NULL AND high_60td IS NOT NULL
                                   AND high_20td > high_60td + 1e-9)
                               OR (low_1td IS NOT NULL AND low_5td IS NOT NULL
                                   AND low_1td + 1e-9 < low_5td)
                               OR (low_5td IS NOT NULL AND low_20td IS NOT NULL
                                   AND low_5td + 1e-9 < low_20td)
                               OR (low_20td IS NOT NULL AND low_60td IS NOT NULL
                                   AND low_20td + 1e-9 < low_60td)
                            """,
                        )
                        if mono_bad > 0:
                            issues.append(
                                ValidationIssue(
                                    "session_levels",
                                    day_iso,
                                    "monotone_nesting",
                                    f"Found {mono_bad} rows violating nested high/low "
                                    "monotonicity.",
                                )
                            )

                        lv_float_candidates = (
                            "prev_close",
                            "prev_rth_vol_1td",
                            "prev_rth_dollar_vol_1td",
                            "high_1td",
                            "low_1td",
                            "high_5td",
                            "low_5td",
                            "high_20td",
                            "low_20td",
                            "high_60td",
                            "low_60td",
                            "avg_rth_vol_5td",
                            "std_rth_vol_5td",
                            "avg_log_rth_vol_5td",
                            "std_log_rth_vol_5td",
                            "avg_rth_dollar_vol_5td",
                            "avg_rth_vol_20td",
                            "std_rth_vol_20td",
                            "avg_log_rth_vol_20td",
                            "std_log_rth_vol_20td",
                            "avg_rth_dollar_vol_20td",
                            "avg_rth_vol_60td",
                            "std_rth_vol_60td",
                            "avg_log_rth_vol_60td",
                            "std_log_rth_vol_60td",
                            "avg_rth_dollar_vol_60td",
                            "avg_range_pct_20td",
                        )
                        lv_bound_preds = [
                            f"({c} IS NOT NULL AND NOT isfinite({c}))"
                            for c in lv_float_candidates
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
                                "(prev_close IS NOT NULL AND low_1td IS NOT NULL "
                                "AND high_1td IS NOT NULL AND "
                                "(prev_close < low_1td - 1e-9 OR prev_close > high_1td + 1e-9))"
                            )
                        if lv_bound_preds:
                            (lv_bad,) = _fetchone(
                                con,
                                f"SELECT COUNT(*) FROM read_parquet({lv_sql}) "
                                f"WHERE {' OR '.join(lv_bound_preds)}",
                            )
                            if lv_bad > 0:
                                issues.append(
                                    ValidationIssue(
                                        "session_levels",
                                        day_iso,
                                        "level_value_bounds",
                                        f"Found {lv_bad} rows with non-finite values, "
                                        "low > high, or prev_close outside [low_1td, high_1td].",
                                    )
                                )

                        if "history_td_count" in lv_cols and "avg_rth_vol_60td" in lv_cols:
                            max_hist, non_null_v60 = _fetchone(
                                con,
                                f"""
                                SELECT
                                    COALESCE(MAX(history_td_count), 0),
                                    COUNT(*) FILTER (WHERE avg_rth_vol_60td IS NOT NULL)
                                FROM read_parquet({lv_sql})
                                """,
                            )
                            min_60 = min_effective_days(60)
                            if int(max_hist) >= min_60 and int(non_null_v60) == 0:
                                issues.append(
                                    ValidationIssue(
                                        "session_levels",
                                        day_iso,
                                        "no_early_close_60td_collapse",
                                        f"max history_td_count={max_hist} (>= {min_60}) but all "
                                        "avg_rth_vol_60td values are NULL.",
                                    )
                                )
                elif require_all:
                    issues.append(
                        ValidationIssue(
                            "session_levels", day_iso, "missing_table", f"Missing {lv_rel}"
                        )
                    )
    finally:
        con.close()
        duck_tmpdir.cleanup()

    if unique_dates and tables_checked == 0 and not allow_empty and not require_all:
        issues.append(
            ValidationIssue(
                "all",
                unique_dates[0].isoformat(),
                "missing_outputs",
                f"No derived output files found for {len(unique_dates)} requested date(s).",
            )
        )

    return ValidationReport(
        dates_checked=len(unique_dates),
        tables_checked=tables_checked,
        issues=issues,
    )
