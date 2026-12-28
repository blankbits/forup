"""End-to-end offline tests using `forup_lake.testing.build_mini_lake` and CLI."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from dataclasses import asdict
from pathlib import Path

from forup_lake.storage import LocalStorage
from forup_lake.testing import build_mini_lake

from derived_market_data.cli import main as cli_main
from derived_market_data.config import DerivedMarketDataConfig, StorageConfig
from derived_market_data.pipeline import DerivedMarketDataPipeline
from derived_market_data.validate import validate_derived_dates


def _expected_hash(payload: dict[str, object]) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def test_stage_config_hashes_are_stable() -> None:
    cfg = DerivedMarketDataConfig()
    assert cfg.stage_config_hash("trades_1s") == _expected_hash(
        {
            "universe": asdict(cfg.universe),
            "correction_mode": "hybrid_live_and_settled_v4",
        }
    )
    assert cfg.stage_config_hash("ew_sp500_1s") == _expected_hash(
        {
            "universe_id": cfg.universe.universe_id,
            "schema_version": 1,
            "audit_schema": "corrected_and_step_guard_v3",
        }
    )
    assert cfg.stage_config_hash("session_levels") == _expected_hash(
        {
            "universe": asdict(cfg.universe),
            "baselines": asdict(cfg.baselines),
            "td_window_policy": "strict_calendar_td_v2",
        }
    )


def test_mini_lake_pipeline_validate_and_cli(tmp_path: Path, capsys) -> None:
    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    dates = [dt.date(2024, 6, 13), dt.date(2024, 6, 14)]

    pipe = DerivedMarketDataPipeline(cfg)
    summaries = pipe.run_stages(["benchmark", "baselines"], dates, force=True)
    assert [s.stage for s in summaries] == ["ew_sp500_1s", "session_levels"]
    assert all(s.built == 2 and s.failed == 0 for s in summaries)

    derived = LocalStorage(lake / "derived")
    report = validate_derived_dates(dates, config=cfg, derived_storage=derived, require_all=True)
    assert report.ok, report.issues
    assert report.dates_checked == 2
    assert report.tables_checked == 10  # 5 foundational tables x 2 dates

    # Missing table fails when require_all=True.
    missing_report = validate_derived_dates(
        [dt.date(2024, 6, 3)], config=cfg, derived_storage=derived, require_all=True
    )
    assert not missing_report.ok
    assert any(i.rule == "missing_table" for i in missing_report.issues)

    # CLI smoke checks: status, validate --require-all --format json, run --dry-run
    assert cli_main(["--storage-uri", str(lake), "status"]) == 0
    status_out = capsys.readouterr().out
    assert "ew_sp500_1s" in status_out
    assert "session_levels" in status_out

    assert (
        cli_main(
            [
                "--storage-uri",
                str(lake),
                "validate",
                "--start",
                "2024-06-13",
                "--end",
                "2024-06-14",
                "--require-all",
                "--format",
                "json",
            ]
        )
        == 0
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["dates_checked"] == 2
    assert payload["tables_checked"] == 10
    assert payload["issue_count"] == 0

    assert (
        cli_main(
            [
                "--storage-uri",
                str(lake),
                "run",
                "--start",
                "2024-06-13",
                "--end",
                "2024-06-14",
                "--stages",
                "bars,benchmark,baselines",
                "--dry-run",
            ]
        )
        == 0
    )
    dry_out = capsys.readouterr().out
    assert "[trades_1s]" in dry_out
    assert "[ew_sp500_1s]" in dry_out
    assert "[session_levels]" in dry_out


def test_validate_detects_tod_mismatch_and_60td_collapse(tmp_path: Path) -> None:
    import duckdb
    from forup_lake.paths import session_levels_rel_path, tod_10s_daily_rel_path

    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    derived = LocalStorage(lake / "derived")
    day = dt.date(2024, 6, 14)

    # Corrupt tod_10s_daily volume so reconciliation catches it.
    tod_path = Path(derived.uri_for(tod_10s_daily_rel_path(day)))
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"COPY (SELECT trading_date, composite_figi, bin_idx, 1::BIGINT AS settled_volume "
            f"FROM read_parquet('{tod_path}', hive_partitioning=false)) "
            f"TO '{tod_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{tod_path}.tmp").replace(tod_path)

        # Corrupt session_levels so max history_td_count=60 with all-NULL avg_rth_vol_60td.
        lv_path = Path(derived.uri_for(session_levels_rel_path(day)))
        con.execute(
            f"COPY (SELECT * REPLACE (60::SMALLINT AS history_td_count, "
            f"NULL::DOUBLE AS avg_rth_vol_60td) "
            f"FROM read_parquet('{lv_path}', hive_partitioning=false)) "
            f"TO '{lv_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{lv_path}.tmp").replace(lv_path)
    finally:
        con.close()

    report = validate_derived_dates([day], config=cfg, derived_storage=derived)
    rules = {i.rule for i in report.issues}
    assert "tod_volume_reconciliation" in rules
    assert "no_early_close_60td_collapse" in rules


def test_validate_derived_dates_missing_outputs_unless_allow_empty(tmp_path: Path) -> None:
    empty_derived = LocalStorage(tmp_path / "empty_derived")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    dates = [dt.date(2024, 6, 14)]

    report_fail = validate_derived_dates(dates, config=cfg, derived_storage=empty_derived)
    assert report_fail.ok is False
    assert any(issue.rule == "missing_outputs" for issue in report_fail.issues)

    report_ok = validate_derived_dates(
        dates, config=cfg, derived_storage=empty_derived, allow_empty=True
    )
    assert report_ok.ok is True
    assert report_ok.tables_checked == 0
