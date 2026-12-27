"""Offline tests for `DetectorRegistry`, plugin extensibility, config hashes, and TOD scoring."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest
from forup_lake.manifest import StageReceipt, hash_input_fingerprints
from forup_lake.refdata import MembershipInterval, RefdataSnapshot, SplitEvent
from forup_lake.storage import LocalStorage
from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake

from signals.calendar import NS_PER_SECOND, prior_trading_days, session_info
from signals.config import SignalsConfig, StorageConfig
from signals.detectors import (
    LevelTouchesDetector,
    LevelTouchesNbboDetector,
    register_builtin_detectors,
)
from signals.registry import (
    DEFAULT_REGISTRY,
    DetectorBuildResult,
    DetectorContext,
    DetectorRegistry,
    ValidationIssue,
)
from signals.runner import SignalsRunner
from signals.tod import compute_tod_baselines_for_points
from signals.validate import validate_signals_dates


class _MockOrbDetector:
    """Minimal synthetic plugin proving new detectors plug in without touching existing code."""

    name = "orb"
    dataset_id = "derived.signals.orb"
    schema_version = 1
    depends_on: tuple[str, ...] = ()
    aliases: tuple[str, ...] = ("opening_range_breakout",)
    uses_rollup_cache = False
    description = "Synthetic opening range breakout detector plugin."

    def output_prefix(self, config: SignalsConfig) -> str:
        return "signals/orb/v=1/"

    def output_rel_path(self, trading_date: dt.date, config: SignalsConfig) -> str:
        return (
            f"signals/orb/v=1/year={trading_date:%Y}/month={trading_date:%m}/"
            f"date={trading_date:%Y-%m-%d}/data.parquet"
        )

    def config_hash(self, config: SignalsConfig) -> str:
        return "orb_cfg_v1"

    def input_fingerprints(self, trading_date: dt.date, ctx: DetectorContext) -> dict[str, str]:
        return {"day": trading_date.isoformat()}

    def build_date(self, trading_date: dt.date, ctx: DetectorContext) -> DetectorBuildResult:
        rel = self.output_rel_path(trading_date, ctx.config)
        dest = Path(ctx.derived_storage.uri_for(rel))
        dest.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute(
                f"""
                COPY (
                    SELECT
                        '{trading_date.isoformat()}:AAA'::VARCHAR AS event_id,
                        DATE '{trading_date.isoformat()}' AS trading_date
                ) TO '{dest}' (FORMAT PARQUET)
                """
            )
        finally:
            con.close()
        size = dest.stat().st_size
        fps = self.input_fingerprints(trading_date, ctx)
        receipt = StageReceipt(
            stage=self.name,
            trading_date=trading_date.isoformat(),
            schema_version=self.schema_version,
            config_hash=self.config_hash(ctx.config),
            inputs_hash=hash_input_fingerprints(fps),
            input_fingerprints=fps,
            output_uri=ctx.derived_storage.uri_for(rel),
            output_size_bytes=size,
            row_count=1,
            distinct_instruments=1,
            built_at_utc="2024-06-14T20:00:00+00:00",
        )
        return DetectorBuildResult(
            detector=self.name,
            trading_date=trading_date,
            output_uri=receipt.output_uri,
            output_size_bytes=size,
            row_count=1,
            distinct_instruments=1,
            receipt=receipt,
        )

    def validate_date(
        self,
        trading_date: dt.date,
        *,
        config: SignalsConfig,
        derived_storage: LocalStorage,
        con: duckdb.DuckDBPyConnection,
        tmp_dir: Path,
    ) -> list[ValidationIssue]:
        return []


def test_builtin_registry_order_and_aliases() -> None:
    assert DEFAULT_REGISTRY.names() == ("level_touches", "level_touches_nbbo")
    assert DEFAULT_REGISTRY.get("candidates").name == "level_touches"
    assert DEFAULT_REGISTRY.get("features").name == "level_touches_nbbo"
    assert DEFAULT_REGISTRY.get("nbbo").name == "level_touches_nbbo"

    resolved = DEFAULT_REGISTRY.resolve(["nbbo"], include_dependencies=True)
    assert [d.name for d in resolved] == ["level_touches", "level_touches_nbbo"]

    resolved_all = DEFAULT_REGISTRY.resolve(["all"])
    assert [d.name for d in resolved_all] == ["level_touches", "level_touches_nbbo"]


def test_registry_guards_duplicates_unknowns_and_cycles() -> None:
    reg = DetectorRegistry()
    reg.register(_MockOrbDetector())

    with pytest.raises(ValueError, match="already registered"):
        reg.register(_MockOrbDetector())

    class _DupAlias(_MockOrbDetector):
        name = "other"
        aliases = ("opening_range_breakout",)

    with pytest.raises(ValueError, match="alias already registered"):
        reg.register(_DupAlias())

    class _BadDep(_MockOrbDetector):
        name = "bad_dep"
        aliases = ()
        depends_on = ("nonexistent",)

    bad_reg = DetectorRegistry()
    bad_reg.register(_BadDep())
    with pytest.raises(ValueError, match="unknown detector"):
        bad_reg.all()

    class _CycleA(_MockOrbDetector):
        name = "cyc_a"
        aliases = ()
        depends_on = ("cyc_b",)

    class _CycleB(_MockOrbDetector):
        name = "cyc_b"
        aliases = ()
        depends_on = ("cyc_a",)

    cyc_reg = DetectorRegistry()
    cyc_reg.register(_CycleA())
    cyc_reg.register(_CycleB())
    with pytest.raises(ValueError, match="Circular detector dependency"):
        cyc_reg.all()


def test_plugin_extensibility_via_runner_and_validator(tmp_path: Path) -> None:
    lake = build_mini_lake(tmp_path / "lake")
    reg = register_builtin_detectors(DetectorRegistry())
    reg.register(_MockOrbDetector())

    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(lake)))
    runner = SignalsRunner(cfg, registry=reg)
    target_days = [dt.date(2024, 6, 13), dt.date(2024, 6, 14)]

    s0 = runner.run_detector("opening_range_breakout", target_days, shard_index=0, shard_count=2)
    s1 = runner.run_detector("orb", target_days, shard_index=1, shard_count=2)
    assert s0.failed == 0 and s0.built == 1
    assert s1.failed == 0 and s1.built == 1

    # Re-run skips cleanly via StageManifest.
    rerun = runner.run_detectors(["orb"], target_days)
    assert len(rerun) == 1
    assert rerun[0].built == 0 and rerun[0].skipped == 2 and rerun[0].failed == 0

    report = validate_signals_dates(
        target_days,
        config=cfg,
        derived_storage=runner.derived_storage,
        detectors=["orb"],
        registry=reg,
    )
    assert report.ok, f"Unexpected issues: {report.issues}"


def test_default_config_hashes_match_existing_gcs_receipts() -> None:
    cfg = SignalsConfig()
    assert LevelTouchesDetector().config_hash(cfg) == "fb5151ce8637c16e"
    assert LevelTouchesNbboDetector().config_hash(cfg) == "55e26fd4788001eb"


def test_validate_mini_lake_nbbo_compatibility(tmp_path: Path) -> None:
    lake = build_mini_lake(tmp_path / "lake")
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(lake)))
    report = validate_signals_dates(
        [MINI_LAKE_DATES[-1]],
        config=cfg,
        derived_storage=LocalStorage(lake / "derived"),
        detectors=["level_touches_nbbo"],
    )
    assert report.ok, f"Unexpected issues on mini-lake NBBO: {report.issues}"


def test_on_demand_tod_baselines_rollup_split_and_bars_fallback(tmp_path: Path) -> None:
    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 6, 14)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=True)
    figi = "BBG000TEST01"
    split_day = prior5[-1]  # 2-for-1 split effective on last prior day

    con = duckdb.connect(":memory:")
    try:
        for idx, d in enumerate(prior5):
            vol = 100 * (idx + 1)
            if idx == 0:
                # Write trades_1s ONLY (no tod_10s_daily rollup) to verify fallback path.
                open_ns = session_info(d).rth_open_ts_ns
                bar_path = Path(
                    derived.uri_for(
                        f"bars/trades_1s/v=3/year={d:%Y}/month={d:%m}/date={d:%Y-%m-%d}/data.parquet"
                    )
                )
                bar_path.parent.mkdir(parents=True, exist_ok=True)
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            '{figi}'::VARCHAR AS composite_figi,
                            'TST'::VARCHAR AS ticker,
                            {open_ns + 5 * NS_PER_SECOND}::BIGINT AS bucket_end_ts,
                            5::INTEGER AS sec_since_open,
                            true AS is_rth,
                            100.0::DOUBLE AS high,
                            100.0::DOUBLE AS low,
                            100.0::DOUBLE AS close,
                            {vol}::BIGINT AS volume,
                            NULL::DOUBLE AS settled_high_override,
                            NULL::DOUBLE AS settled_low_override,
                            NULL::DOUBLE AS settled_close_override,
                            NULL::BIGINT AS settled_volume_override,
                            false AS has_later_corrected_trade
                    ) TO '{bar_path}' (FORMAT PARQUET)
                    """
                )
            else:
                tod_path = Path(
                    derived.uri_for(
                        f"rollups/tod_10s_daily/v=1/year={d:%Y}/month={d:%m}/"
                        f"date={d:%Y-%m-%d}/data.parquet"
                    )
                )
                tod_path.parent.mkdir(parents=True, exist_ok=True)
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            DATE '{d.isoformat()}' AS trading_date,
                            '{figi}'::VARCHAR AS composite_figi,
                            0::SMALLINT AS bin_idx,
                            {vol}::BIGINT AS settled_volume
                    ) TO '{tod_path}' (FORMAT PARQUET)
                    """
                )
    finally:
        con.close()

    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval(
                universe_id="SP500",
                symbol="TST",
                valid_from=dt.date(2020, 1, 1),
                valid_to=None,
                composite_figi=figi,
            )
        ],
        splits=[
            SplitEvent(
                split_id="sp-1",
                composite_figi=figi,
                ticker="TST",
                execution_date=split_day,
                price_factor=0.5,
                volume_factor=2.0,
            )
        ],
        memberships_sha256="m" * 64,
        splits_sha256="s" * 64,
    )

    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    lookup, hist_days = compute_tod_baselines_for_points(
        target_day,
        {(figi, 10)},
        config=cfg,
        derived_storage=derived,
        refdata=ref,
    )
    assert hist_days == 5
    stats = lookup[(figi, 10)]
    # Days 0..3 adjusted by 2.0: [200, 400, 600, 800]; day 4 (split_day): 500 -> mean = 500.0
    assert stats["v10s_mean_5td"] == pytest.approx(500.0)
    assert stats["vcum_mean_5td"] == pytest.approx(500.0)
    assert stats["sample_days_5td"] == pytest.approx(5.0)
