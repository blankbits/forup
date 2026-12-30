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
            "correction_mode": "hybrid_live_and_settled_v6",
        }
    )
    assert cfg.stage_config_hash("ew_sp500_1s") == _expected_hash(
        {
            "universe_id": cfg.universe.universe_id,
            "schema_version": 1,
            "audit_schema": "intraday_buy_and_hold_v5",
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


def test_validate_derived_dates_cleans_up_staged_files_per_day(
    tmp_path: Path, monkeypatch
) -> None:
    import derived_market_data.validate as val_mod

    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    derived = LocalStorage(lake / "derived")
    dates = [dt.date(2024, 6, 13), dt.date(2024, 6, 14)]
    DerivedMarketDataPipeline(cfg).run_stages(["benchmark", "baselines"], dates, force=True)

    orig_stage_unique = val_mod._stage_unique
    seen_dirs: list[Path] = []
    seen_dir_set: set[Path] = set()

    def _tracking_stage_unique(derived_storage: LocalStorage, rel_path: str, tmp: Path) -> Path:
        if tmp not in seen_dir_set:
            for prev in seen_dirs:
                assert not prev.exists(), f"Previous day's temp dir still exists: {prev}"
            seen_dirs.append(tmp)
            seen_dir_set.add(tmp)
        return orig_stage_unique(derived_storage, rel_path, tmp)

    monkeypatch.setattr(val_mod, "_stage_unique", _tracking_stage_unique)
    report = validate_derived_dates(dates, config=cfg, derived_storage=derived, require_all=True)
    assert report.ok, report.issues
    assert len(seen_dirs) == len(dates)
    assert all(not d.exists() for d in seen_dirs)


def test_run_stages_rejects_sharded_trades_1s_with_downstream(tmp_path: Path) -> None:
    import pytest

    from derived_market_data.pipeline import DerivedMarketDataPipeline

    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    pipe = DerivedMarketDataPipeline(cfg)
    with pytest.raises(ValueError, match="Cannot combine sharded trades_1s"):
        pipe.run_stages(["trades_1s", "ew_sp500_1s"], [dt.date(2024, 6, 14)], shard_count=2)


def test_trades_1s_receipt_skip_rebuilds_when_companion_rollup_missing(tmp_path: Path) -> None:
    from unittest.mock import patch

    from forup_lake.manifest import StageManifest, StageReceipt, hash_input_fingerprints
    from forup_lake.paths import (
        massive_dataset_rel_path,
        rth_daily_summary_rel_path,
        tod_10s_daily_rel_path,
        trades_1s_rel_path,
    )

    from derived_market_data.bars import (
        RAW_TRADES_DATASET,
        TRADES_1S_SCHEMA_VERSION,
        TRADES_1S_STAGE,
    )
    from derived_market_data.pipeline import DerivedMarketDataPipeline

    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    day = dt.date(2024, 6, 14)

    # Create a matching massive trades_v1 dummy file and receipt for trades_1s.
    raw_rel = massive_dataset_rel_path(RAW_TRADES_DATASET, day)
    raw_path = lake / "massive" / raw_rel
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_bytes(b"raw")

    derived = LocalStorage(lake / "derived")
    pipe = DerivedMarketDataPipeline(
        cfg,
        massive_storage=LocalStorage(lake / "massive"),
        refdata_storage=LocalStorage(lake / "refdata"),
        derived_storage=derived,
    )
    out_rel = trades_1s_rel_path(day)
    out_size = derived.file_size(out_rel) or 0
    inputs_hash = hash_input_fingerprints(
        {
            "trades_v1_size": str(raw_path.stat().st_size),
            "memberships_sha256": pipe.refdata(require_splits=False).memberships_sha256[:16],
        }
    )
    manifest = StageManifest.load(TRADES_1S_STAGE, derived)
    manifest.save_receipt(
        StageReceipt(
            stage=TRADES_1S_STAGE,
            trading_date=day.isoformat(),
            schema_version=TRADES_1S_SCHEMA_VERSION,
            config_hash=cfg.stage_config_hash(TRADES_1S_STAGE),
            inputs_hash=inputs_hash,
            input_fingerprints={},
            output_uri=derived.uri_for(out_rel),
            output_size_bytes=out_size,
            row_count=12,
            distinct_instruments=3,
            built_at_utc="2024-06-14T20:00:00+00:00",
        )
    )

    # With both companion rollups present, dry_run skips.
    s_skip = pipe.run_stage(TRADES_1S_STAGE, [day], dry_run=True)
    assert s_skip.skipped == 1
    assert s_skip.built == 0

    # Delete tod_10s_daily companion rollup -> must NOT skip.
    tod_path = Path(derived.uri_for(tod_10s_daily_rel_path(day)))
    rth_path = Path(derived.uri_for(rth_daily_summary_rel_path(day)))
    assert rth_path.is_file()
    tod_path.unlink()
    with patch("derived_market_data.pipeline.LOGGER.info"):
        s_rebuild = pipe.run_stage(TRADES_1S_STAGE, [day], dry_run=True)
    assert s_rebuild.skipped == 0
    assert s_rebuild.built == 1


def test_validate_catches_nan_inverted_levels_and_bad_is_rth(tmp_path: Path) -> None:
    import duckdb
    from forup_lake.paths import (
        ew_benchmark_rel_path,
        session_levels_rel_path,
        trades_1s_rel_path,
    )

    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    derived = LocalStorage(lake / "derived")
    day = dt.date(2024, 6, 14)

    con = duckdb.connect(":memory:")
    try:
        t1s_path = Path(derived.uri_for(trades_1s_rel_path(day)))
        con.execute(
            f"COPY (SELECT * REPLACE (false AS is_rth, CAST('NaN' AS DOUBLE) AS dollar_volume) "
            f"FROM read_parquet('{t1s_path}', hive_partitioning=false)) "
            f"TO '{t1s_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{t1s_path}.tmp").replace(t1s_path)

        bm_path = Path(derived.uri_for(ew_benchmark_rel_path(day)))
        con.execute(
            f"COPY (SELECT * REPLACE (CAST('NaN' AS DOUBLE) AS ew_ret_1s) "
            f"FROM read_parquet('{bm_path}', hive_partitioning=false)) "
            f"TO '{bm_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{bm_path}.tmp").replace(bm_path)

        lv_path = Path(derived.uri_for(session_levels_rel_path(day)))
        con.execute(
            f"COPY (SELECT * REPLACE (999.0::DOUBLE AS low_1td, 1.0::DOUBLE AS high_1td) "
            f"FROM read_parquet('{lv_path}', hive_partitioning=false)) "
            f"TO '{lv_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{lv_path}.tmp").replace(lv_path)
    finally:
        con.close()

    report = validate_derived_dates([day], config=cfg, derived_storage=derived)
    rules = {(i.stage, i.rule) for i in report.issues}
    assert ("trades_1s", "ohlcv_invariants") in rules
    assert ("ew_sp500_1s", "benchmark_value_invariants") in rules
    assert ("session_levels", "level_value_bounds") in rules


def test_cli_returns_143_when_cancelled(monkeypatch, tmp_path: Path) -> None:
    import argparse

    from derived_market_data import cli as dmd_cli
    from derived_market_data.pipeline import StageRunSummary

    monkeypatch.setattr(
        dmd_cli.DerivedMarketDataPipeline,
        "run_stages",
        lambda self, *a, **kw: [
            StageRunSummary(
                stage="trades_1s",
                shard_index=0,
                shard_count=1,
                total_dates=1,
                shard_planned=1,
                built=0,
                skipped=0,
                failed=0,
                total_rows=0,
                total_bytes=0,
                failures=[],
                cancelled=True,
            )
        ],
    )
    args = argparse.Namespace(
        dates=["2024-06-13"],
        start=None,
        end=None,
        include_warmup=False,
        shard_index=0,
        shard_count=1,
        force=False,
        dry_run=False,
    )
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    assert dmd_cli._run_stages_cmd(["trades_1s"], args, cfg) == 143


def test_pipeline_rebuilds_on_companion_rollup_size_mismatch(tmp_path: Path) -> None:
    from forup_lake.manifest import StageManifest, StageReceipt, hash_input_fingerprints
    from forup_lake.paths import (
        massive_dataset_rel_path,
        rth_daily_summary_rel_path,
        tod_10s_daily_rel_path,
        trades_1s_rel_path,
    )

    from derived_market_data.bars import (
        RAW_TRADES_DATASET,
        TRADES_1S_SCHEMA_VERSION,
        TRADES_1S_STAGE,
    )

    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    day = dt.date(2024, 6, 14)

    raw_rel = massive_dataset_rel_path(RAW_TRADES_DATASET, day)
    raw_path = lake / "massive" / raw_rel
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_bytes(b"raw")

    derived = LocalStorage(lake / "derived")
    pipe = DerivedMarketDataPipeline(
        cfg,
        massive_storage=LocalStorage(lake / "massive"),
        refdata_storage=LocalStorage(lake / "refdata"),
        derived_storage=derived,
    )
    out_rel = trades_1s_rel_path(day)
    out_size = derived.file_size(out_rel) or 0
    rth_sz = derived.file_size(rth_daily_summary_rel_path(day)) or 0
    tod_sz = derived.file_size(tod_10s_daily_rel_path(day)) or 0
    inputs_hash = hash_input_fingerprints(
        {
            "trades_v1_size": str(raw_path.stat().st_size),
            "memberships_sha256": pipe.refdata(require_splits=False).memberships_sha256[:16],
        }
    )
    manifest = StageManifest.load(TRADES_1S_STAGE, derived)
    manifest.save_receipt(
        StageReceipt(
            stage=TRADES_1S_STAGE,
            trading_date=day.isoformat(),
            schema_version=TRADES_1S_SCHEMA_VERSION,
            config_hash=cfg.stage_config_hash(TRADES_1S_STAGE),
            inputs_hash=inputs_hash,
            input_fingerprints={},
            output_uri=derived.uri_for(out_rel),
            output_size_bytes=out_size,
            row_count=12,
            distinct_instruments=3,
            built_at_utc="2024-06-14T20:00:00+00:00",
            extra={
                "rth_daily_summary_size_bytes": rth_sz,
                "tod_10s_daily_size_bytes": tod_sz,
            },
        )
    )
    s_skip = pipe.run_stage(TRADES_1S_STAGE, [day], dry_run=True)
    assert s_skip.built == 0
    assert s_skip.skipped == 1

    # Tamper recorded size -> mismatch triggers rebuild.
    manifest.save_receipt(
        StageReceipt(
            stage=TRADES_1S_STAGE,
            trading_date=day.isoformat(),
            schema_version=TRADES_1S_SCHEMA_VERSION,
            config_hash=cfg.stage_config_hash(TRADES_1S_STAGE),
            inputs_hash=inputs_hash,
            input_fingerprints={},
            output_uri=derived.uri_for(out_rel),
            output_size_bytes=out_size,
            row_count=12,
            distinct_instruments=3,
            built_at_utc="2024-06-14T20:00:00+00:00",
            extra={
                "rth_daily_summary_size_bytes": rth_sz + 123,
                "tod_10s_daily_size_bytes": tod_sz,
            },
        )
    )
    dry = pipe.run_stage(TRADES_1S_STAGE, [day], dry_run=True)
    assert dry.built == 1
    assert dry.skipped == 0


def test_validate_catches_hardened_audit3_invariants(tmp_path: Path) -> None:
    import duckdb
    from forup_lake.paths import (
        ew_benchmark_rel_path,
        rth_daily_summary_rel_path,
        session_levels_rel_path,
        trades_1s_rel_path,
    )

    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    day = dt.date(2024, 6, 13)
    derived = LocalStorage(lake / "derived")

    con = duckdb.connect(":memory:")
    try:
        # trades_1s: odd_lot_volume > volume
        bars_path = Path(derived.uri_for(trades_1s_rel_path(day)))
        con.execute(
            f"COPY (SELECT * REPLACE ((volume + 1)::BIGINT AS odd_lot_volume) "
            f"FROM read_parquet('{bars_path}', hive_partitioning=false)) "
            f"TO '{bars_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{bars_path}.tmp").replace(bars_path)

        # rth_daily_summary: empty table
        sum_path = Path(derived.uri_for(rth_daily_summary_rel_path(day)))
        con.execute(
            f"COPY (SELECT * FROM read_parquet('{sum_path}', hive_partitioning=false) LIMIT 0) "
            f"TO '{sum_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{sum_path}.tmp").replace(sum_path)

        # ew_sp500_1s: inconsistent ew_ret_1s
        bm_path = Path(derived.uri_for(ew_benchmark_rel_path(day, universe_id="SP500")))
        con.execute(
            f"COPY (SELECT * REPLACE (0.5::DOUBLE AS ew_ret_1s) "
            f"FROM read_parquet('{bm_path}', hive_partitioning=false)) "
            f"TO '{bm_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{bm_path}.tmp").replace(bm_path)

        # session_levels: wrong is_early_close and out-of-window high_5td_date
        lv_path = Path(derived.uri_for(session_levels_rel_path(day)))
        con.execute(
            f"COPY (SELECT * REPLACE (true AS is_early_close, DATE '2024-01-02' AS high_5td_date) "
            f"FROM read_parquet('{lv_path}', hive_partitioning=false)) "
            f"TO '{lv_path}.tmp' (FORMAT PARQUET)"
        )
        Path(f"{lv_path}.tmp").replace(lv_path)
    finally:
        con.close()

    report = validate_derived_dates([day], config=cfg, derived_storage=derived)
    rules = {(i.stage, i.rule) for i in report.issues}
    assert ("trades_1s", "ohlcv_invariants") in rules
    assert ("rth_daily_summary", "non_empty") in rules
    assert ("ew_sp500_1s", "benchmark_value_invariants") in rules
    assert ("session_levels", "session_metadata_bounds") in rules
    assert ("session_levels", "strict_causality") in rules
