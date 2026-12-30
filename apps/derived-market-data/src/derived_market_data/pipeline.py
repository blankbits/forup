"""Stage orchestration, date parsing, Cloud Run Job sharding, and idempotent execution."""

from __future__ import annotations

import datetime as dt
import json
import logging
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path

from forup_lake.calendar import prior_trading_days
from forup_lake.cli_utils import parse_trading_dates as parse_trading_dates
from forup_lake.manifest import StageManifest, hash_input_fingerprints, receipt_rel_path
from forup_lake.paths import (
    ew_benchmark_rel_path,
    massive_dataset_rel_path,
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import StorageBackend, create_storage_backend

from derived_market_data.bars import (
    RAW_TRADES_DATASET,
    TRADES_1S_SCHEMA_VERSION,
    TRADES_1S_STAGE,
    build_trades_1s_for_date,
)
from derived_market_data.baselines import (
    SESSION_LEVELS_SCHEMA_VERSION,
    SESSION_LEVELS_STAGE,
    build_session_levels_for_date,
    discover_prior_baseline_inputs,
)
from derived_market_data.benchmarks import (
    EW_BENCHMARK_SCHEMA_VERSION,
    EW_BENCHMARK_STAGE,
    build_ew_benchmark_1s_for_date,
)
from derived_market_data.config import DerivedMarketDataConfig

LOGGER = logging.getLogger(__name__)

# Canonical topological stage order (produces all 5 foundational derived datasets).
ALL_STAGE_IDS: tuple[str, ...] = (
    TRADES_1S_STAGE,
    EW_BENCHMARK_STAGE,
    SESSION_LEVELS_STAGE,
)

STAGE_ALIASES: dict[str, tuple[str, ...]] = {
    "bars": (TRADES_1S_STAGE,),
    "trades_1s": (TRADES_1S_STAGE,),
    "rollups": (TRADES_1S_STAGE,),
    "benchmark": (EW_BENCHMARK_STAGE,),
    "benchmarks": (EW_BENCHMARK_STAGE,),
    "ew_sp500_1s": (EW_BENCHMARK_STAGE,),
    "baselines": (SESSION_LEVELS_STAGE,),
    "session_levels": (SESSION_LEVELS_STAGE,),
}


@dataclass(frozen=True)
class StageRunSummary:
    stage: str
    shard_index: int
    shard_count: int
    total_dates: int
    shard_planned: int
    built: int
    skipped: int
    failed: int
    total_rows: int
    total_bytes: int
    cancelled: bool = False
    failures: list[str] = field(default_factory=list)


def expand_stage_names(stage_tokens: list[str] | tuple[str, ...]) -> list[str]:
    """Expand CLI stage aliases (e.g. `bars,benchmark,baselines`) in topological order."""
    selected: set[str] = set()
    for raw in stage_tokens:
        for part in str(raw).split(","):
            key = part.strip().lower()
            if not key:
                continue
            if key not in STAGE_ALIASES:
                valid = ", ".join(sorted(STAGE_ALIASES))
                raise ValueError(f"Unknown stage {key!r}; valid stages: {valid}")
            selected.update(STAGE_ALIASES[key])
    return [s for s in ALL_STAGE_IDS if s in selected]


class DerivedMarketDataPipeline:
    """Coordinator for idempotent, shardable foundational derived market data stages."""

    def __init__(
        self,
        config: DerivedMarketDataConfig,
        *,
        massive_storage: StorageBackend | None = None,
        refdata_storage: StorageBackend | None = None,
        derived_storage: StorageBackend | None = None,
    ) -> None:
        self.config = config
        self.massive_storage = massive_storage or create_storage_backend(
            config.storage.resolved_massive_uri()
        )
        self.refdata_storage = refdata_storage or create_storage_backend(
            config.storage.resolved_refdata_uri()
        )
        self.derived_storage = derived_storage or create_storage_backend(
            config.storage.resolved_derived_uri()
        )
        self._refdata_cache: RefdataSnapshot | None = None
        self._refdata_splits_loaded: bool = False

    def refdata(self, *, require_splits: bool = False) -> RefdataSnapshot:
        needs_splits = require_splits and (
            not self._refdata_splits_loaded
            and self._refdata_cache is not None
            and self._refdata_cache.splits_sha256 == "none"
        )
        if self._refdata_cache is None or needs_splits:
            self._refdata_cache = RefdataSnapshot.load(
                self.refdata_storage,
                universe_id=self.config.universe.universe_id,
                require_splits=require_splits,
            )
            self._refdata_splits_loaded = self._refdata_splits_loaded or require_splits
        return self._refdata_cache

    def _stage_schema_version(self, stage: str) -> int:
        return {
            TRADES_1S_STAGE: TRADES_1S_SCHEMA_VERSION,
            EW_BENCHMARK_STAGE: EW_BENCHMARK_SCHEMA_VERSION,
            SESSION_LEVELS_STAGE: SESSION_LEVELS_SCHEMA_VERSION,
        }[stage]

    def _stage_output_rel_path(self, stage: str, day: dt.date) -> str:
        if stage == TRADES_1S_STAGE:
            return trades_1s_rel_path(day)
        if stage == EW_BENCHMARK_STAGE:
            return ew_benchmark_rel_path(day, universe_id=self.config.universe.universe_id)
        if stage == SESSION_LEVELS_STAGE:
            return session_levels_rel_path(day)
        raise ValueError(f"Unknown stage: {stage}")

    def _stage_output_prefix(self, stage: str) -> str:
        uid = self.config.universe.universe_id.strip().lower()
        return {
            TRADES_1S_STAGE: "bars/trades_1s/v=3/",
            EW_BENCHMARK_STAGE: f"benchmarks/ew_{uid}_1s/v=1/",
            SESSION_LEVELS_STAGE: "baselines/session_levels/v=1/",
        }[stage]

    def _inputs_hash_for_date(
        self,
        stage: str,
        day: dt.date,
        *,
        bars_file_sizes: dict[str, int] | None = None,
    ) -> str:
        """Compute lightweight upstream fingerprint hash for skip detection."""
        if stage == TRADES_1S_STAGE:
            ref = self.refdata(require_splits=False)
            raw_size = self.massive_storage.file_size(
                massive_dataset_rel_path(RAW_TRADES_DATASET, day)
            )
            return hash_input_fingerprints(
                {
                    "trades_v1_size": str(raw_size or 0),
                    "memberships_sha256": ref.memberships_sha256[:16],
                }
            )
        if stage == EW_BENCHMARK_STAGE:
            ref = self.refdata(require_splits=False)
            bars_rel = trades_1s_rel_path(day)
            if bars_file_sizes is not None:
                bars_size = bars_file_sizes.get(bars_rel, 0)
            else:
                bars_size = self.derived_storage.file_size(bars_rel) or 0
            return hash_input_fingerprints(
                {
                    "trades_1s_size": str(bars_size),
                    "memberships_sha256": ref.memberships_sha256[:16],
                }
            )
        if stage == SESSION_LEVELS_STAGE:
            ref = self.refdata(require_splits=True)
            max_w = max(
                *self.config.baselines.level_windows_td,
                *self.config.baselines.tod_windows_td,
            )
            prior_available = discover_prior_baseline_inputs(
                day,
                max_w,
                self.derived_storage,
                exclude_early_close=False,
                preferred_rel_fn=rth_daily_summary_rel_path,
                known_file_sizes=bars_file_sizes,
            )
            return hash_input_fingerprints(
                {
                    "memberships_sha256": ref.memberships_sha256[:16],
                    "splits_sha256": ref.splits_sha256[:16],
                    "prior_days_count": str(len(prior_available)),
                    "prior_days_sig": hash_input_fingerprints(
                        {
                            d.isoformat(): f"{'r' if is_r else 'b'}:{sz}"
                            for d, _rel, sz, is_r in prior_available
                        }
                    ),
                }
            )
        return ""

    def run_stage(
        self,
        stage: str,
        dates: list[dt.date],
        *,
        shard_index: int = 0,
        shard_count: int = 1,
        force: bool = False,
        dry_run: bool = False,
        cancel_event: threading.Event | None = None,
        scratch_root: Path | None = None,
        rollup_cache_dir: Path | None = None,
    ) -> StageRunSummary:
        """Execute one stage across `dates` with contiguous Cloud Run Job date-block sharding."""
        if shard_count < 1 or not (0 <= shard_index < shard_count):
            raise ValueError(
                f"Invalid shard ({shard_index}/{shard_count}); expected 0 <= index < count"
            )

        ordered_dates = sorted(set(dates))
        # Balanced contiguous date slice maximizes rolling 60td rollup cache hits across days.
        from forup_lake.duckdb_utils import slice_contiguous_shard

        shard_dates = slice_contiguous_shard(ordered_dates, shard_index, shard_count)

        manifest = StageManifest.load(stage, self.derived_storage)
        output_sizes = self.derived_storage.list_files_with_sizes(
            self._stage_output_prefix(stage)
        )
        bars_file_sizes: dict[str, int] | None = None
        if stage in (EW_BENCHMARK_STAGE, SESSION_LEVELS_STAGE):
            bars_file_sizes = {
                **self.derived_storage.list_files_with_sizes("bars/"),
                **self.derived_storage.list_files_with_sizes("rollups/"),
            }
        rollup_sizes: dict[str, int] | None = None
        if stage == TRADES_1S_STAGE:
            rollup_sizes = self.derived_storage.list_files_with_sizes("rollups/")

        schema_ver = self._stage_schema_version(stage)
        config_hash = self.config.stage_config_hash(stage)

        built = 0
        skipped = 0
        failed = 0
        total_rows = 0
        total_bytes = 0
        failures: list[str] = []
        cancelled = False

        base_scratch = scratch_root or (
            Path(self.config.storage.scratch_dir) if self.config.storage.scratch_dir else None
        )
        owns_cache = rollup_cache_dir is None and stage == SESSION_LEVELS_STAGE
        temp_cache_ctx = (
            tempfile.TemporaryDirectory(prefix="dmd_rollup_cache_", dir=base_scratch)
            if owns_cache
            else None
        )
        active_cache_dir = (
            Path(temp_cache_ctx.name) if temp_cache_ctx is not None else rollup_cache_dir
        )

        try:
            for day in shard_dates:
                if cancel_event is not None and cancel_event.is_set():
                    cancelled = True
                    break

                out_rel = self._stage_output_rel_path(stage, day)
                if force:
                    should_build, reason = True, "forced"
                else:
                    inputs_hash = self._inputs_hash_for_date(
                        stage, day, bars_file_sizes=bars_file_sizes
                    )
                    should_build, reason = manifest.check_existing(
                        day,
                        schema_version=schema_ver,
                        config_hash=config_hash,
                        inputs_hash=inputs_hash,
                        output_rel_path=out_rel,
                        output_sizes=output_sizes,
                        force=False,
                    )
                    if not should_build and stage == TRADES_1S_STAGE:
                        should_build, reason = self._check_companion_rollups(
                            stage, day, rollup_sizes
                        )
                if not should_build:
                    skipped += 1
                    LOGGER.debug("Skipping %s %s (%s)", stage, day.isoformat(), reason)
                    continue

                if dry_run:
                    LOGGER.info("[dry-run] Would build %s %s (%s)", stage, day.isoformat(), reason)
                    built += 1
                    continue

                try:
                    if stage == TRADES_1S_STAGE:
                        res = build_trades_1s_for_date(
                            day,
                            config=self.config,
                            massive_storage=self.massive_storage,
                            derived_storage=self.derived_storage,
                            refdata=self.refdata(require_splits=False),
                            scratch_root=scratch_root,
                        )
                    elif stage == EW_BENCHMARK_STAGE:
                        res = build_ew_benchmark_1s_for_date(
                            day,
                            config=self.config,
                            derived_storage=self.derived_storage,
                            refdata=self.refdata(require_splits=False),
                            known_bars_sizes=bars_file_sizes,
                            scratch_root=scratch_root,
                        )
                    elif stage == SESSION_LEVELS_STAGE:
                        res = build_session_levels_for_date(
                            day,
                            config=self.config,
                            derived_storage=self.derived_storage,
                            refdata=self.refdata(require_splits=True),
                            known_file_sizes=bars_file_sizes,
                            rollup_cache_dir=active_cache_dir,
                            scratch_root=scratch_root,
                        )
                    else:
                        raise ValueError(f"Unsupported stage: {stage}")

                    manifest.save_receipt(res.receipt)
                    output_sizes[out_rel] = res.output_size_bytes
                    built += 1
                    total_rows += res.row_count
                    total_bytes += res.output_size_bytes
                    LOGGER.info(
                        "Built %s %s: rows=%d instruments=%d size=%dB",
                        stage,
                        day.isoformat(),
                        res.row_count,
                        res.distinct_instruments,
                        res.output_size_bytes,
                    )
                except Exception as exc:  # noqa: BLE001
                    failed += 1
                    msg = f"{stage} {day.isoformat()}: {type(exc).__name__}: {exc}"
                    failures.append(msg)
                    LOGGER.error("Failed %s", msg)
        finally:
            if temp_cache_ctx is not None:
                temp_cache_ctx.cleanup()

        return StageRunSummary(
            stage=stage,
            shard_index=shard_index,
            shard_count=shard_count,
            total_dates=len(ordered_dates),
            shard_planned=len(shard_dates),
            built=built,
            skipped=skipped,
            failed=failed,
            total_rows=total_rows,
            total_bytes=total_bytes,
            cancelled=cancelled,
            failures=failures,
        )

    def run_stages(
        self,
        stages: list[str],
        dates: list[dt.date],
        *,
        include_warmup: bool = False,
        shard_index: int = 0,
        shard_count: int = 1,
        force: bool = False,
        dry_run: bool = False,
        cancel_event: threading.Event | None = None,
        scratch_root: Path | None = None,
    ) -> list[StageRunSummary]:
        """Execute stages sequentially in topological dependency order."""
        ordered_stages = expand_stage_names(stages)
        if shard_count > 1 and TRADES_1S_STAGE in ordered_stages and len(ordered_stages) > 1:
            raise ValueError(
                "Cannot combine sharded trades_1s with downstream stages in one run; "
                "run trades_1s sharded first, then downstream stages."
            )
        summaries: list[StageRunSummary] = []

        base_scratch = scratch_root or (
            Path(self.config.storage.scratch_dir) if self.config.storage.scratch_dir else None
        )
        with tempfile.TemporaryDirectory(prefix="dmd_run_cache_", dir=base_scratch) as cache_tmp:
            shared_cache = Path(cache_tmp)
            for stage in ordered_stages:
                if cancel_event is not None and cancel_event.is_set():
                    break
                stage_dates = list(dates)
                if stage == TRADES_1S_STAGE and include_warmup and dates:
                    warmup_days = prior_trading_days(
                        min(dates),
                        self.config.universe.warmup_td,
                        exclude_early_close=False,
                    )
                    stage_dates = sorted(set(stage_dates) | set(warmup_days))

                summary = self.run_stage(
                    stage,
                    stage_dates,
                    shard_index=shard_index,
                    shard_count=shard_count,
                    force=force,
                    dry_run=dry_run,
                    cancel_event=cancel_event,
                    scratch_root=scratch_root,
                    rollup_cache_dir=shared_cache,
                )
                summaries.append(summary)
                if summary.failed > 0 or summary.cancelled:
                    break

        return summaries

    def _check_companion_rollups(
        self,
        stage: str,
        day: dt.date,
        rollup_sizes: dict[str, int] | None,
    ) -> tuple[bool, str]:
        """Verify companion rollup files exist and match receipt byte sizes when recorded."""
        rth_rel = rth_daily_summary_rel_path(day)
        tod_rel = tod_10s_daily_rel_path(day)
        rth_sz = rollup_sizes.get(rth_rel, 0) if rollup_sizes is not None else 0
        tod_sz = rollup_sizes.get(tod_rel, 0) if rollup_sizes is not None else 0
        if rth_sz <= 0 or tod_sz <= 0:
            return True, "missing_companion_rollup"

        raw_receipt = self.derived_storage.read_text(receipt_rel_path(stage, day))
        extra: dict[str, object] = {}
        if raw_receipt:
            try:
                parsed = json.loads(raw_receipt)
                if isinstance(parsed, dict) and isinstance(parsed.get("extra"), dict):
                    extra = parsed["extra"]
            except (json.JSONDecodeError, TypeError):
                return True, "corrupted_receipt_json"

        exp_rth_sz = extra.get("rth_daily_summary_size_bytes")
        exp_tod_sz = extra.get("tod_10s_daily_size_bytes")
        if (isinstance(exp_rth_sz, int | float) and rth_sz != int(exp_rth_sz)) or (
            isinstance(exp_tod_sz, int | float) and tod_sz != int(exp_tod_sz)
        ):
            return True, "companion_rollup_size_mismatch"
        return False, "up_to_date"

