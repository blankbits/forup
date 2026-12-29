"""Offline tests for `DetectorRegistry`, plugin extensibility, config hashes, and TOD scoring."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest
from forup_lake.calendar import NS_PER_SECOND, prior_trading_days, session_info
from forup_lake.manifest import StageReceipt, hash_input_fingerprints
from forup_lake.refdata import MembershipInterval, RefdataSnapshot, SplitEvent
from forup_lake.storage import LocalStorage
from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake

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
    dataset_id = "signals.orb"
    schema_version = 1
    depends_on: tuple[str, ...] = ()
    aliases: tuple[str, ...] = ("opening_range_breakout",)
    uses_rollup_cache = False
    description = "Synthetic opening range breakout detector plugin."

    def output_prefix(self, config: SignalsConfig) -> str:
        return "orb/v=1/"

    def output_rel_path(self, trading_date: dt.date, config: SignalsConfig) -> str:
        return (
            f"orb/v=1/year={trading_date:%Y}/month={trading_date:%m}/"
            f"date={trading_date:%Y-%m-%d}/data.parquet"
        )

    def config_hash(self, config: SignalsConfig) -> str:
        return "orb_cfg_v1"

    def input_fingerprints(self, trading_date: dt.date, ctx: DetectorContext) -> dict[str, str]:
        return {"day": trading_date.isoformat()}

    def build_date(self, trading_date: dt.date, ctx: DetectorContext) -> DetectorBuildResult:
        rel = self.output_rel_path(trading_date, ctx.config)
        dest = Path(ctx.signals_storage.uri_for(rel))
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
            output_uri=ctx.signals_storage.uri_for(rel),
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
        signals_storage: LocalStorage,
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
        signals_storage=runner.signals_storage,
        detectors=["orb"],
        registry=reg,
    )
    assert report.ok, f"Unexpected issues: {report.issues}"


def test_validate_signals_dates_cleans_up_tmp_dir_per_day(tmp_path: Path) -> None:
    seen_dirs: list[Path] = []

    class _TrackingOrbDetector(_MockOrbDetector):
        def validate_date(
            self,
            trading_date: dt.date,
            *,
            config: SignalsConfig,
            signals_storage: LocalStorage,
            con: duckdb.DuckDBPyConnection,
            tmp_dir: Path,
        ) -> list[ValidationIssue]:
            for prev in seen_dirs:
                assert not prev.exists(), f"Previous day's temp dir still exists: {prev}"
            marker = tmp_dir / f"{trading_date.isoformat()}.parquet"
            marker.write_bytes(b"ok")
            seen_dirs.append(tmp_dir)
            return []

    lake = build_mini_lake(tmp_path / "lake")
    reg = DetectorRegistry()
    reg.register(_TrackingOrbDetector())
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(lake)))
    runner = SignalsRunner(cfg, registry=reg)
    target_days = [dt.date(2024, 6, 13), dt.date(2024, 6, 14)]
    runner.run_detectors(["orb"], target_days)

    report = validate_signals_dates(
        target_days,
        config=cfg,
        signals_storage=runner.signals_storage,
        detectors=["orb"],
        registry=reg,
    )
    assert report.ok, report.issues
    assert len(seen_dirs) == len(target_days)
    assert len(set(seen_dirs)) == len(target_days)
    assert all(not d.exists() for d in seen_dirs)


def test_default_config_hashes_are_stable() -> None:
    cfg = SignalsConfig()
    assert LevelTouchesDetector().config_hash(cfg) == "4f28f3419368faf2"
    assert LevelTouchesNbboDetector().config_hash(cfg) == "1874ee115c3243d6"


def test_validate_mini_lake_nbbo_compatibility(tmp_path: Path) -> None:
    lake = build_mini_lake(tmp_path / "lake")
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(lake)))
    report = validate_signals_dates(
        [MINI_LAKE_DATES[-1]],
        config=cfg,
        signals_storage=LocalStorage(lake / "signals"),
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
                ticker="TST",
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


def test_build_v10s_pool_pairs_symmetric_open_close_isolation() -> None:
    from signals.tod import _build_v10s_pool_pairs

    num_bins = 2340
    pairs = _build_v10s_pool_pairs(num_bins, pool_radius=2)
    by_target: dict[int, set[int]] = {}
    for tb, sb in pairs:
        by_target.setdefault(tb, set()).add(sb)

    assert by_target[0] == {0}
    assert by_target[num_bins - 1] == {num_bins - 1}
    assert 0 not in by_target[1]
    assert (num_bins - 1) not in by_target[num_bins - 2]
    assert by_target[1] == {1, 2}
    assert by_target[num_bins - 2] == {num_bins - 3, num_bins - 2}


def test_tod_strict_td_censoring_and_mad_zero_fallback(tmp_path: Path) -> None:
    import math

    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 7, 5)  # 2024-07-03 (T-1) is an early-close session inside [T-5, T-1]
    prior6 = prior_trading_days(target_day, 6, exclude_early_close=False)
    poison_day = prior6[0]  # T-6: MUST be excluded from 5td stats!
    early_day = dt.date(2024, 7, 3)
    assert early_day in prior6[1:]
    figi = "BBG000STRICT"

    full_vols = [0, 0, 0, 100]
    full_idx = 0
    con = duckdb.connect(":memory:")
    try:
        for d in prior6:
            if d == poison_day:
                rows = [(0, 9_999_999)]
            elif d == early_day:
                rows = [(0, 777_777)]
            else:
                vol = full_vols[full_idx]
                full_idx += 1
                rows = [(0, vol)] if vol > 0 else [(10, 50)]
            tod_path = Path(
                derived.uri_for(
                    f"rollups/tod_10s_daily/v=1/year={d:%Y}/month={d:%m}/"
                    f"date={d:%Y-%m-%d}/data.parquet"
                )
            )
            tod_path.parent.mkdir(parents=True, exist_ok=True)
            vals = ", ".join(
                f"(DATE '{d.isoformat()}', '{figi}'::VARCHAR, {b}::SMALLINT, {v}::BIGINT)"
                for b, v in rows
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES {vals})
                    AS t(trading_date, composite_figi, bin_idx, settled_volume)
                ) TO '{tod_path}' (FORMAT PARQUET)
                """
            )
    finally:
        con.close()

    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "STR", dt.date(2020, 1, 1), None, figi)
        ],
        splits=[],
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
    # max_window=60 discovers 5 full days (4 in [T-5, T-1] + T-6), while 5td MUST exclude T-6.
    assert hist_days == 5
    stats = lookup[(figi, 10)]
    assert stats["sample_days_5td"] == pytest.approx(4.0)
    assert stats["v10s_mean_5td"] == pytest.approx(25.0)
    # 3 zeros + 1 value of ln(101) -> MAD is 0.0, must fall back to stddev_samp > 0.
    lv = [0.0, 0.0, 0.0, math.log1p(100.0)]
    mean_lv = sum(lv) / 4.0
    expected_std = math.sqrt(sum((x - mean_lv) ** 2 for x in lv) / 3.0)
    assert stats["v10s_log_mad_5td"] == pytest.approx(expected_std)
    assert stats["v10s_log_mad_5td"] > 0.0


def test_tod_dual_anchor_early_close_alignment(tmp_path: Path) -> None:
    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 11, 29)  # Black Friday early close (12,600s -> 1,260 bins)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=False)
    assert all(not session_info(d).is_early_close for d in prior5)
    figi = "BBG000EARLYC"

    con = duckdb.connect(":memory:")
    try:
        for d in prior5:
            tod_path = Path(
                derived.uri_for(
                    f"rollups/tod_10s_daily/v=1/year={d:%Y}/month={d:%m}/"
                    f"date={d:%Y-%m-%d}/data.parquet"
                )
            )
            tod_path.parent.mkdir(parents=True, exist_ok=True)
            # bin_idx=1259 (12,600s) has 100 shares -> cumulative at 12,600s = 100
            # bin_idx=2339 (23,400s, closing bin) has 900 shares -> rate at close = 900
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (DATE '{d.isoformat()}', '{figi}'::VARCHAR, 1259::SMALLINT, 100::BIGINT),
                        (DATE '{d.isoformat()}', '{figi}'::VARCHAR, 2339::SMALLINT, 900::BIGINT)
                    ) AS t(trading_date, composite_figi, bin_idx, settled_volume)
                ) TO '{tod_path}' (FORMAT PARQUET)
                """
            )
    finally:
        con.close()

    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "ERL", dt.date(2020, 1, 1), None, figi)
        ],
        splits=[],
        memberships_sha256="m" * 64,
        splits_sha256="s" * 64,
    )
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    lookup, hist_days = compute_tod_baselines_for_points(
        target_day,
        {(figi, 12_600)},
        config=cfg,
        derived_storage=derived,
        refdata=ref,
    )
    assert hist_days == 5
    stats = lookup[(figi, 12_600)]
    assert stats["v10s_mean_5td"] == pytest.approx(900.0)
    assert stats["v60s_mean_5td"] == pytest.approx(900.0)
    assert stats["v300s_mean_5td"] == pytest.approx(900.0)
    assert stats["vcum_mean_5td"] == pytest.approx(100.0)


def test_tod_dual_anchor_early_close_smooth_blend(tmp_path: Path) -> None:
    from signals.tod import _map_rate_bin_blend

    # Early-close 2024-11-29: 12,600s session, anchor_start=10,800s, ramp_s=900s -> mid 11,250s.
    c_bin, c_wt = _map_rate_bin_blend(
        1124,
        is_early_close=True,
        target_num_bins=1260,
        full_num_bins=2340,
        bin_width_s=10,
        session_duration_s=12_600,
        close_anchor_s=1800,
    )
    assert c_bin == 2204
    assert c_wt == pytest.approx(0.5)

    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 11, 29)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=False)
    assert all(not session_info(d).is_early_close for d in prior5)
    figi = "BBG000BLEND1"

    # Populate pool radius=2 around open-anchored 1124 (100/bin) and close-anchored 2204 (900/bin).
    value_tuples = [(b, 100) for b in range(1122, 1127)] + [(b, 900) for b in range(2202, 2207)]
    con = duckdb.connect(":memory:")
    try:
        for d in prior5:
            tod_path = Path(
                derived.uri_for(
                    f"rollups/tod_10s_daily/v=1/year={d:%Y}/month={d:%m}/"
                    f"date={d:%Y-%m-%d}/data.parquet"
                )
            )
            tod_path.parent.mkdir(parents=True, exist_ok=True)
            vals = ", ".join(
                f"(DATE '{d.isoformat()}', '{figi}'::VARCHAR, {b}::SMALLINT, {v}::BIGINT)"
                for b, v in value_tuples
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES {vals})
                    AS t(trading_date, composite_figi, bin_idx, settled_volume)
                ) TO '{tod_path}' (FORMAT PARQUET)
                """
            )
    finally:
        con.close()

    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "BLD", dt.date(2020, 1, 1), None, figi)
        ],
        splits=[],
        memberships_sha256="m" * 64,
        splits_sha256="s" * 64,
    )
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    lookup, hist_days = compute_tod_baselines_for_points(
        target_day,
        {(figi, 11_250)},
        config=cfg,
        derived_storage=derived,
        refdata=ref,
    )
    assert hist_days == 5
    stats = lookup[(figi, 11_250)]
    # 0.5 * 100 + 0.5 * 900 = 500.0 for v10s; 3 bins in [1122..1124] & [2202..2204] -> 1500.0.
    assert stats["v10s_mean_5td"] == pytest.approx(500.0)
    assert stats["v60s_mean_5td"] == pytest.approx(1500.0)
    assert stats["v300s_mean_5td"] == pytest.approx(1500.0)
    # Cumulative stays 100% open-anchored: 3 bins * 100 = 300.0.
    assert stats["vcum_mean_5td"] == pytest.approx(300.0)


def test_tod_fallback_excludes_odd_lot_only_days_and_keeps_valid_days_odd_lot_bins(
    tmp_path: Path,
) -> None:
    from forup_lake.paths import trades_1s_rel_path

    derived = LocalStorage(tmp_path / "derived")
    target_day = dt.date(2024, 6, 14)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=False)
    figi_valid = "BBG_VALID"
    figi_odd_only = "BBG_ODD"

    con = duckdb.connect(":memory:")
    try:
        for i, d in enumerate(prior5):
            sess = session_info(d)
            bar_path = Path(derived.uri_for(trades_1s_rel_path(d)))
            bar_path.parent.mkdir(parents=True, exist_ok=True)
            rows: list[tuple[object, ...]] = [
                # Valid instrument: bin 0 (sec 5) odd-lot only (high/low NULL),
                # bin 1 (sec 15) has a price-eligible print so the day is valid.
                (figi_valid, "VLD", sess.rth_open_ts_ns + 5_000_000_000, 5, True,
                 None, None, None, None, 50, None, None, None, None, None, False),
                (figi_valid, "VLD", sess.rth_open_ts_ns + 15_000_000_000, 15, True,
                 100.0, 100.0, 100.0, 100.0, 200, None, None, None, None, None, False),
            ]
            if i == 0:
                # Day 0: odd-only instrument has NO price-eligible RTH print -> excluded!
                rows.append(
                    (figi_odd_only, "ODD", sess.rth_open_ts_ns + 5_000_000_000, 5, True,
                     None, None, None, None, 999, None, None, None, None, None, False)
                )
            else:
                rows.append(
                    (figi_odd_only, "ODD", sess.rth_open_ts_ns + 5_000_000_000, 5, True,
                     50.0, 50.0, 50.0, 50.0, 100, None, None, None, None, None, False)
                )
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE fb_bars (
                    composite_figi VARCHAR, ticker VARCHAR, bucket_end_ts BIGINT,
                    sec_since_open INTEGER, is_rth BOOLEAN,
                    open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
                    volume BIGINT,
                    settled_high_override DOUBLE, settled_low_override DOUBLE,
                    settled_close_override DOUBLE, settled_volume_override BIGINT,
                    settled_dollar_volume_override DOUBLE,
                    has_later_corrected_trade BOOLEAN
                )
                """
            )
            con.executemany(
                "INSERT INTO fb_bars VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            con.execute(f"COPY fb_bars TO '{bar_path}' (FORMAT PARQUET)")
    finally:
        con.close()

    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "VLD", dt.date(2020, 1, 1), None, figi_valid),
            MembershipInterval("SP500", "ODD", dt.date(2020, 1, 1), None, figi_odd_only),
        ],
        splits=[],
        memberships_sha256="m" * 64,
        splits_sha256="s" * 64,
    )
    cfg = SignalsConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    lookup, hist_days = compute_tod_baselines_for_points(
        target_day,
        {(figi_valid, 10), (figi_odd_only, 10)},
        config=cfg,
        derived_storage=derived,
        refdata=ref,
    )
    assert hist_days == 5
    # Valid instrument keeps its odd-lot-only bin 0 on all 5 days.
    assert lookup[(figi_valid, 10)]["sample_days_5td"] == pytest.approx(5.0)
    assert lookup[(figi_valid, 10)]["v10s_mean_5td"] == pytest.approx(50.0)
    # Odd-only instrument drops day 0 (999 shares) -> only 4 valid days with mean 100.
    assert lookup[(figi_odd_only, 10)]["sample_days_5td"] == pytest.approx(4.0)
    assert lookup[(figi_odd_only, 10)]["v10s_mean_5td"] == pytest.approx(100.0)

