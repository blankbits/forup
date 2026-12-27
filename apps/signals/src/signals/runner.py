"""Detector runner with contiguous Cloud Run Job date-block sharding and idempotency."""

from __future__ import annotations

import datetime as dt
import logging
import tempfile
import threading
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

from forup_lake.calendar import is_trading_day, trading_days_in_range
from forup_lake.manifest import StageManifest, hash_input_fingerprints
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import StorageBackend, create_storage_backend

from signals.config import SignalsConfig
from signals.detectors import register_builtin_detectors as _ensure_builtins  # noqa: F401
from signals.registry import DEFAULT_REGISTRY, DetectorContext, DetectorRegistry

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class DetectorRunSummary:
    detector: str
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


def parse_trading_dates(
    *,
    dates: list[str] | None = None,
    start: dt.date | None = None,
    end: dt.date | None = None,
) -> list[dt.date]:
    """Resolve date tokens/ranges (`YYYY-MM-DD` or `A..B`) into sorted NYSE trading days."""
    resolved: set[dt.date] = set()
    if dates:
        for token in dates:
            for part in str(token).split(","):
                item = part.strip()
                if not item:
                    continue
                if ".." in item:
                    lo_s, hi_s = item.split("..", 1)
                    lo = dt.date.fromisoformat(lo_s.strip())
                    hi = dt.date.fromisoformat(hi_s.strip())
                    resolved.update(trading_days_in_range(lo, hi))
                else:
                    d = dt.date.fromisoformat(item)
                    if is_trading_day(d):
                        resolved.add(d)

    if start is not None or end is not None:
        if start is None or end is None:
            raise ValueError("Both --start and --end must be specified together.")
        resolved.update(trading_days_in_range(start, end))

    if not resolved:
        raise ValueError("No valid NYSE trading dates resolved from arguments.")
    return sorted(resolved)


class SignalsRunner:
    """Coordinator for idempotent, shardable signal/feature detector plugins."""

    def __init__(
        self,
        config: SignalsConfig,
        *,
        registry: DetectorRegistry | None = None,
        massive_storage: StorageBackend | None = None,
        refdata_storage: StorageBackend | None = None,
        derived_storage: StorageBackend | None = None,
        signals_storage: StorageBackend | None = None,
    ) -> None:
        self.config = config
        self.registry = registry if registry is not None else DEFAULT_REGISTRY
        self.massive_storage = massive_storage or create_storage_backend(
            config.storage.resolved_massive_uri()
        )
        self.refdata_storage = refdata_storage or create_storage_backend(
            config.storage.resolved_refdata_uri()
        )
        self.derived_storage = derived_storage or create_storage_backend(
            config.storage.resolved_derived_uri()
        )
        self.signals_storage = signals_storage or create_storage_backend(
            config.storage.resolved_signals_uri()
        )
        self._refdata_cache: RefdataSnapshot | None = None

    def refdata(self, *, require_splits: bool = False) -> RefdataSnapshot:
        if self._refdata_cache is None or (require_splits and not self._refdata_cache.splits):
            self._refdata_cache = RefdataSnapshot.load(
                self.refdata_storage,
                universe_id=self.config.universe.universe_id,
                require_splits=require_splits,
            )
        return self._refdata_cache

    def run_detector(
        self,
        detector_name: str,
        dates: list[dt.date],
        *,
        shard_index: int = 0,
        shard_count: int = 1,
        force: bool = False,
        dry_run: bool = False,
        cancel_event: threading.Event | None = None,
        scratch_root: Path | None = None,
        rollup_cache_dir: Path | None = None,
    ) -> DetectorRunSummary:
        """Execute one detector across `dates` with contiguous date-block sharding."""
        if shard_count < 1 or not (0 <= shard_index < shard_count):
            raise ValueError(
                f"Invalid shard ({shard_index}/{shard_count}); expected 0 <= index < count"
            )

        detector = self.registry.get(detector_name)
        ordered_dates = sorted(set(dates))
        # Balanced contiguous date slice maximizes rolling 60td rollup cache hits across days.
        q, rem = divmod(len(ordered_dates), shard_count)
        start_idx = shard_index * q + min(shard_index, rem)
        end_idx = start_idx + q + (1 if shard_index < rem else 0)
        shard_dates = ordered_dates[start_idx:end_idx]

        manifest = StageManifest.load(detector.name, self.signals_storage)
        output_sizes = self.signals_storage.list_files_with_sizes(
            detector.output_prefix(self.config)
        )
        derived_sizes: dict[str, int] | None = None
        if detector.uses_rollup_cache:
            derived_sizes = {
                **self.derived_storage.list_files_with_sizes("bars/"),
                **self.derived_storage.list_files_with_sizes("rollups/"),
            }

        cfg_hash = detector.config_hash(self.config)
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
        owns_cache = rollup_cache_dir is None and detector.uses_rollup_cache
        temp_cache_ctx = (
            tempfile.TemporaryDirectory(prefix="sig_rollup_cache_", dir=base_scratch)
            if owns_cache
            else None
        )
        active_cache_dir = (
            Path(temp_cache_ctx.name) if temp_cache_ctx is not None else rollup_cache_dir
        )

        ctx = DetectorContext(
            config=self.config,
            massive_storage=self.massive_storage,
            refdata_storage=self.refdata_storage,
            derived_storage=self.derived_storage,
            signals_storage=self.signals_storage,
            refdata_loader=lambda req: self.refdata(require_splits=req),
            known_derived_sizes=derived_sizes,
            rollup_cache_dir=active_cache_dir,
            scratch_root=scratch_root,
        )

        try:
            for day in shard_dates:
                if cancel_event is not None and cancel_event.is_set():
                    cancelled = True
                    break

                out_rel = detector.output_rel_path(day, self.config)
                inputs_hash = hash_input_fingerprints(detector.input_fingerprints(day, ctx))
                should_build, reason = manifest.check_existing(
                    day,
                    schema_version=detector.schema_version,
                    config_hash=cfg_hash,
                    inputs_hash=inputs_hash,
                    output_rel_path=out_rel,
                    output_sizes=output_sizes,
                    force=force,
                )
                if not should_build:
                    skipped += 1
                    LOGGER.debug("Skipping %s %s (%s)", detector.name, day.isoformat(), reason)
                    continue

                if dry_run:
                    LOGGER.info(
                        "[dry-run] Would build %s %s (%s)", detector.name, day.isoformat(), reason
                    )
                    built += 1
                    continue

                try:
                    res = detector.build_date(day, ctx)
                    manifest.save_receipt(res.receipt)
                    output_sizes[out_rel] = res.output_size_bytes
                    built += 1
                    total_rows += res.row_count
                    total_bytes += res.output_size_bytes
                    LOGGER.info(
                        "Built %s %s: rows=%d instruments=%d size=%dB",
                        detector.name,
                        day.isoformat(),
                        res.row_count,
                        res.distinct_instruments,
                        res.output_size_bytes,
                    )
                except Exception as exc:  # noqa: BLE001
                    failed += 1
                    msg = f"{detector.name} {day.isoformat()}: {type(exc).__name__}: {exc}"
                    failures.append(msg)
                    LOGGER.error("Failed %s", msg)
        finally:
            if temp_cache_ctx is not None:
                temp_cache_ctx.cleanup()

        return DetectorRunSummary(
            detector=detector.name,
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

    def run_detectors(
        self,
        detector_tokens: Iterable[str] | None,
        dates: list[dt.date],
        *,
        include_dependencies: bool = False,
        shard_index: int = 0,
        shard_count: int = 1,
        force: bool = False,
        dry_run: bool = False,
        cancel_event: threading.Event | None = None,
        scratch_root: Path | None = None,
    ) -> list[DetectorRunSummary]:
        """Execute resolved detectors sequentially in topological dependency order."""
        selected = self.registry.resolve(
            detector_tokens,
            include_dependencies=include_dependencies,
        )
        summaries: list[DetectorRunSummary] = []

        base_scratch = scratch_root or (
            Path(self.config.storage.scratch_dir) if self.config.storage.scratch_dir else None
        )
        with tempfile.TemporaryDirectory(prefix="sig_run_cache_", dir=base_scratch) as cache_tmp:
            shared_cache = Path(cache_tmp)
            for det in selected:
                if cancel_event is not None and cancel_event.is_set():
                    break
                summary = self.run_detector(
                    det.name,
                    dates,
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
