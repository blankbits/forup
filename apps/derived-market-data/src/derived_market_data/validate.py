"""Schema, causality, monotonicity, and uniqueness QA validator for foundational derived data."""

from __future__ import annotations

import datetime as dt
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb
from forup_lake.calendar import session_info
from forup_lake.duckdb_utils import configure_duckdb_from_config
from forup_lake.storage import StorageBackend, stage_local_input

from derived_market_data.config import DerivedMarketDataConfig
from derived_market_data.validate_bars_rollups import (
    validate_rth_daily_summary_for_date,
    validate_tod_10s_daily_for_date,
    validate_tod_reconciliation,
    validate_trades_1s_for_date,
)
from derived_market_data.validate_derived_outputs import (
    validate_ew_benchmark_for_date,
    validate_session_levels_for_date,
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
                sess = session_info(day)

                n_bars, bar_issues = validate_trades_1s_for_date(
                    con,
                    day,
                    sess,
                    derived_storage=derived_storage,
                    existing_files=existing_files,
                    tmp=tmp,
                    require_all=require_all,
                    stage_fn=_stage_unique,
                    issue_cls=ValidationIssue,
                )
                tables_checked += n_bars
                issues.extend(bar_issues)

                n_sum, sum_sql_valid, sum_issues = validate_rth_daily_summary_for_date(
                    con,
                    day,
                    derived_storage=derived_storage,
                    existing_files=existing_files,
                    tmp=tmp,
                    require_all=require_all,
                    stage_fn=_stage_unique,
                    issue_cls=ValidationIssue,
                )
                tables_checked += n_sum
                issues.extend(sum_issues)

                n_tod, tod_sql_valid, tod_issues = validate_tod_10s_daily_for_date(
                    con,
                    day,
                    sess,
                    derived_storage=derived_storage,
                    existing_files=existing_files,
                    tmp=tmp,
                    require_all=require_all,
                    stage_fn=_stage_unique,
                    issue_cls=ValidationIssue,
                )
                tables_checked += n_tod
                issues.extend(tod_issues)

                if sum_sql_valid is not None and tod_sql_valid is not None:
                    issues.extend(
                        validate_tod_reconciliation(
                            con,
                            day.isoformat(),
                            sum_sql_valid,
                            tod_sql_valid,
                            issue_cls=ValidationIssue,
                        )
                    )

                n_bench, bench_issues = validate_ew_benchmark_for_date(
                    con,
                    day,
                    sess,
                    universe_id=config.universe.universe_id,
                    derived_storage=derived_storage,
                    existing_files=existing_files,
                    tmp=tmp,
                    require_all=require_all,
                    stage_fn=_stage_unique,
                    issue_cls=ValidationIssue,
                )
                tables_checked += n_bench
                issues.extend(bench_issues)

                n_lv, lv_issues = validate_session_levels_for_date(
                    con,
                    day,
                    sess,
                    derived_storage=derived_storage,
                    existing_files=existing_files,
                    tmp=tmp,
                    require_all=require_all,
                    stage_fn=_stage_unique,
                    issue_cls=ValidationIssue,
                )
                tables_checked += n_lv
                issues.extend(lv_issues)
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
