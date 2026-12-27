"""Cross-table causality, monotonicity, uniqueness, and reconciliation QA validator."""

from __future__ import annotations

import datetime as dt
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str

from candidate_pipeline.calendar import session_info
from candidate_pipeline.config import PipelineConfig
from candidate_pipeline.storage import (
    StorageBackend,
    ew_benchmark_rel_path,
    level_touches_rel_path,
    nbbo_features_rel_path,
    session_levels_rel_path,
    stage_local_input,
)


@dataclass(frozen=True)
class ValidationIssue:
    stage: str
    trading_date: str
    rule: str
    detail: str


@dataclass(frozen=True)
class PipelineValidationReport:
    dates_checked: int
    issues: list[ValidationIssue]

    @property
    def ok(self) -> bool:
        return not self.issues

    def to_dict(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "dates_checked": self.dates_checked,
            "issue_count": len(self.issues),
            "issues": [asdict(i) for i in self.issues],
        }




def validate_derived_dates(
    dates: list[dt.date],
    *,
    config: PipelineConfig,
    derived_storage: StorageBackend,
    signals_storage: StorageBackend | None = None,
) -> PipelineValidationReport:
    """Run strict causality and structural invariants over built derived tables."""
    sig_storage = signals_storage if signals_storage is not None else derived_storage
    issues: list[ValidationIssue] = []
    ver = config.candidates.version

    with tempfile.TemporaryDirectory(prefix="cp_val_") as tmpdir:
        tmp = Path(tmpdir)
        con = duckdb.connect(database=":memory:")
        try:
            for day in sorted(set(dates)):
                day_iso = day.isoformat()

                # 1. session_levels checks
                lv_rel = session_levels_rel_path(day)
                if derived_storage.exists(lv_rel):
                    lv_local = stage_local_input(derived_storage, lv_rel, tmp)
                    lv_sql = _quote_sql_str(str(lv_local))

                    (dup_count,) = con.execute(
                        f"SELECT COUNT(*) - COUNT(DISTINCT composite_figi) "
                        f"FROM read_parquet({lv_sql})"
                    ).fetchone()
                    if dup_count > 0:
                        issues.append(
                            ValidationIssue(
                                "session_levels",
                                day_iso,
                                "unique_figi",
                                f"Found {dup_count} duplicate composite_figi rows.",
                            )
                        )

                    # Strict causality: all level dates strictly < trading_date.
                    (future_lv,) = con.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM read_parquet({lv_sql})
                        WHERE (high_1td_date IS NOT NULL AND high_1td_date >= trading_date)
                           OR (low_1td_date IS NOT NULL AND low_1td_date >= trading_date)
                           OR (high_5td_date IS NOT NULL AND high_5td_date >= trading_date)
                           OR (low_5td_date IS NOT NULL AND low_5td_date >= trading_date)
                           OR (high_20td_date IS NOT NULL AND high_20td_date >= trading_date)
                           OR (low_20td_date IS NOT NULL AND low_20td_date >= trading_date)
                           OR (high_60td_date IS NOT NULL AND high_60td_date >= trading_date)
                           OR (low_60td_date IS NOT NULL AND low_60td_date >= trading_date)
                        """
                    ).fetchone()
                    if future_lv > 0:
                        issues.append(
                            ValidationIssue(
                                "session_levels",
                                day_iso,
                                "strict_causality",
                                f"Found {future_lv} rows with level date >= trading_date.",
                            )
                        )

                    # Monotone nesting: high_1 <= high_5 <= high_20 <= high_60,
                    # low_1 >= low_5 >= low_20 >= low_60.
                    (mono_bad,) = con.execute(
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
                        """
                    ).fetchone()
                    if mono_bad > 0:
                        issues.append(
                            ValidationIssue(
                                "session_levels",
                                day_iso,
                                "monotone_nesting",
                                f"Found {mono_bad} rows violating nested high/low monotonicity.",
                            )
                        )

                # 2. level_touches checks
                cand_rel = level_touches_rel_path(day, version=ver)
                if sig_storage.exists(cand_rel):
                    cand_local = stage_local_input(sig_storage, cand_rel, tmp)
                    cand_sql = _quote_sql_str(str(cand_local))

                    (dup_ev,) = con.execute(
                        f"SELECT COUNT(*) - COUNT(DISTINCT event_id) "
                        f"FROM read_parquet({cand_sql})"
                    ).fetchone()
                    if dup_ev > 0:
                        issues.append(
                            ValidationIssue(
                                "level_touches",
                                day_iso,
                                "unique_event_id",
                                f"Found {dup_ev} duplicate event_id rows.",
                            )
                        )

                    (bad_cand,) = con.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM read_parquet({cand_sql})
                        WHERE primary_level_date >= trading_date
                           OR vol_10s > vol_60s
                           OR vol_60s > vol_300s
                           OR vol_300s > cum_vol
                           OR level_count_touched != len(levels_touched)
                           OR approach_side NOT IN ('from_below', 'from_above', 'gapped_beyond')
                           OR level_side NOT IN ('high', 'low')
                        """
                    ).fetchone()
                    if bad_cand > 0:
                        issues.append(
                            ValidationIssue(
                                "level_touches",
                                day_iso,
                                "structural_invariants",
                                f"Found {bad_cand} candidate rows failing "
                                "causality/volume/schema checks.",
                            )
                        )

                # 3. level_touches_nbbo checks (optional Stage 2)
                nbbo_rel = nbbo_features_rel_path(day, version=ver)
                if sig_storage.exists(nbbo_rel):
                    nbbo_local = stage_local_input(sig_storage, nbbo_rel, tmp)
                    nbbo_sql = _quote_sql_str(str(nbbo_local))

                    (bad_nbbo,) = con.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM read_parquet({nbbo_sql})
                        WHERE (quote_bucket_end_ts IS NOT NULL
                               AND quote_bucket_end_ts > signal_ts_ns)
                           OR (quote_last_sip_ts IS NOT NULL
                               AND quote_last_sip_ts > signal_ts_ns)
                           OR (bid_price IS NOT NULL AND ask_price IS NOT NULL
                               AND bid_price > ask_price)
                        """
                    ).fetchone()
                    if bad_nbbo > 0:
                        issues.append(
                            ValidationIssue(
                                "level_touches_nbbo",
                                day_iso,
                                "strict_nbbo_causality",
                                f"Found {bad_nbbo} rows with future quote timestamps "
                                "or crossed quotes.",
                            )
                        )

                # 4. ew_sp500_1s benchmark checks (optional causal benchmark)
                bench_rel = ew_benchmark_rel_path(day, universe_id=config.universe.universe_id)
                if derived_storage.exists(bench_rel):
                    bench_local = stage_local_input(derived_storage, bench_rel, tmp)
                    bench_sql = _quote_sql_str(str(bench_local))
                    expected_rows = session_info(day).session_duration_s
                    row_cnt, bad_ts, bad_active, bad_idx = con.execute(
                        f"""
                        WITH ordered AS (
                            SELECT
                                bucket_end_ts,
                                LAG(bucket_end_ts) OVER (ORDER BY sec_since_open) AS prev_ts,
                                active_constituents,
                                LAG(active_constituents) OVER (ORDER BY sec_since_open)
                                    AS prev_active,
                                ew_index
                            FROM read_parquet({bench_sql})
                        )
                        SELECT
                            COUNT(*),
                            COUNT(*) FILTER (
                                WHERE prev_ts IS NOT NULL AND bucket_end_ts <= prev_ts
                            ),
                            COUNT(*) FILTER (
                                WHERE prev_active IS NOT NULL AND active_constituents < prev_active
                            ),
                            COUNT(*) FILTER (
                                WHERE ew_index IS NULL OR NOT isfinite(ew_index) OR ew_index <= 0
                            )
                        FROM ordered
                        """
                    ).fetchone()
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
        finally:
            con.close()

    return PipelineValidationReport(dates_checked=len(set(dates)), issues=issues)
