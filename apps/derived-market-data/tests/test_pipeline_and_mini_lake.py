"""End-to-end offline tests using `forup_lake.testing.build_mini_lake` and CLI."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from dataclasses import asdict
from pathlib import Path

from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import LocalStorage
from forup_lake.testing import build_mini_lake

from derived_market_data.baselines import compute_tod_baselines_for_points
from derived_market_data.cli import main as cli_main
from derived_market_data.config import DerivedMarketDataConfig, StorageConfig
from derived_market_data.pipeline import DerivedMarketDataPipeline
from derived_market_data.validate import validate_derived_dates


def _expected_hash(payload: dict[str, object]) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def test_stage_config_hashes_match_candidate_pipeline_receipts() -> None:
    cfg = DerivedMarketDataConfig()
    assert cfg.stage_config_hash("trades_1s") == _expected_hash(
        {
            "universe": asdict(cfg.universe),
            "correction_mode": "hybrid_live_and_settled",
        }
    )
    assert cfg.stage_config_hash("ew_sp500_1s") == _expected_hash(
        {
            "universe_id": cfg.universe.universe_id,
            "schema_version": 1,
        }
    )
    assert cfg.stage_config_hash("session_levels") == _expected_hash(
        {
            "universe": asdict(cfg.universe),
            "baselines": asdict(cfg.baselines),
        }
    )


def test_mini_lake_pipeline_validate_tod_and_cli(tmp_path: Path, capsys) -> None:
    lake = build_mini_lake(tmp_path / "lake")
    cfg = DerivedMarketDataConfig(storage=StorageConfig(root_uri=str(lake)))
    dates = [dt.date(2024, 6, 13), dt.date(2024, 6, 14)]

    pipe = DerivedMarketDataPipeline(cfg)
    summaries = pipe.run_stages(["benchmark", "baselines"], dates, force=True)
    assert [s.stage for s in summaries] == ["ew_sp500_1s", "session_levels"]
    assert all(s.built == 2 and s.failed == 0 for s in summaries)

    derived = LocalStorage(lake / "derived")
    report = validate_derived_dates(dates, config=cfg, derived_storage=derived)
    assert report.ok, report.issues
    assert report.dates_checked == 2
    assert report.tables_checked == 10  # 5 foundational tables x 2 dates

    ref = RefdataSnapshot.load(LocalStorage(lake / "refdata"))
    tod_lookup, hist_days = compute_tod_baselines_for_points(
        dt.date(2024, 6, 14),
        {("BBG000000001", 10)},
        config=cfg,
        derived_storage=derived,
        refdata=ref,
    )
    assert hist_days == 4
    assert ("BBG000000001", 10) in tod_lookup

    # CLI smoke checks: status, validate --format json, run --dry-run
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
