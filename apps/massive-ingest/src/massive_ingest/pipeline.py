"""Daily sync and parallel sharded historical backfill orchestrator (Full US Equities Market).

Flow per trading day file:
1. List Massive S3 prefix for the date window (skips weekends/holidays naturally) and
   filter to explicit dates when provided.
2. Bulk-verify actual Silver Parquet objects + per-day receipts: skip valid full-market
   files with matching ETag/schema; automatically upgrade legacy filtered files.
3. Round-robin shard pending `(trading_date, dataset)` work across Cloud Run Job tasks.
4. Support cooperative pause/cancel checkpoints via `RunShardTracker` and signals.
5. Download `.csv.gz` (or stream huge files via DuckDB `httpfs` with automatic fallback).
6. Convert to lossless ZSTD Parquet (sorted for files <= `sort_max_source_bytes`, streamed
   in native order for multi-GB files like full-market `quotes_v1` to avoid OOM).
7. Immediately unlink `.csv.gz` to protect `/tmp` tmpfs and overlap async Silver upload
   when running sequential shards.
8. Run an end-of-shard retry pass for any transiently failed items.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import shutil
import tempfile
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from forup_lake.catalog import validate_parquet_schema
from forup_lake.paths import (
    massive_bronze_rel_path as bronze_relative_path,
)
from forup_lake.paths import (
    massive_dataset_rel_path as silver_relative_path,
)
from forup_lake.storage import StorageBackend, verify_local_parquet

from massive_ingest.config import PipelineConfig
from massive_ingest.convert import (
    ConversionCancelledError,
    ConversionStats,
    convert_csv_gz_to_parquet,
    convert_s3_csv_gz_to_parquet,
    scale_memory_limit,
)
from massive_ingest.datasets import DatasetSpec, get_dataset_spec
from massive_ingest.manifest import DatasetManifest, ManifestEntry
from massive_ingest.massive_s3 import MassiveS3Client, MassiveSource, RemoteFlatFile
from massive_ingest.reference import is_reference_dataset, sync_reference_dataset
from massive_ingest.runs_backends import STORAGE_ERRORS

if TYPE_CHECKING:
    from massive_ingest.runs import RunShardTracker

logger = logging.getLogger(__name__)
MARKET_TZ = ZoneInfo("America/New_York")
_GZIP_MAGIC = b"\x1f\x8b"
_MASSIVE_CATALOG_IDS: dict[str, str] = {
    "us_stocks_sip/trades_v1": "massive.silver.trades_v1",
    "us_stocks_sip/quotes_v1": "massive.silver.quotes_v1",
    "us_stocks_sip/minute_aggs_v1": "massive.silver.minute_aggs_v1",
    "us_stocks_sip/day_aggs_v1": "massive.silver.day_aggs_v1",
}


class RunCancelledError(RuntimeError):
    """Raised when an in-flight download, conversion, or upload is cancelled."""


def _make_cancel_checker(
    cancel_event: threading.Event | None,
    run_tracker: RunShardTracker | None,
    *,
    poll_interval_s: float = 2.0,
) -> Callable[[], bool]:
    """Build a thread-safe cancellation check that throttles remote control-flag reads."""
    lock = threading.Lock()
    cancelled = False
    last_poll = 0.0

    def _should_cancel() -> bool:
        nonlocal cancelled, last_poll
        if cancel_event is not None and cancel_event.is_set():
            return True
        if run_tracker is None:
            return False
        with lock:
            if cancelled:
                return True
            now = time.monotonic()
            if (now - last_poll) < poll_interval_s:
                return False
            last_poll = now
        if run_tracker.check_control() == "cancel":
            with lock:
                cancelled = True
            return True
        return False

    return _should_cancel


@dataclass
class SyncSummary:
    datasets: list[str]
    start_date: dt.date
    end_date: dt.date
    shard_index: int = 0
    shard_count: int = 1
    discovered: int = 0
    pending_total: int = 0
    shard_planned: int = 0
    ingested: int = 0
    skipped: int = 0
    failed: int = 0
    paused: bool = False
    cancelled: bool = False
    total_rows: int = 0
    total_silver_bytes: int = 0
    failures: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class _WorkItem:
    spec: DatasetSpec
    remote: RemoteFlatFile
    reason: str
    manifest: DatasetManifest


class IngestionPipeline:
    """Coordinates full-market Massive flat-file ingestion into lossless Silver Parquet."""

    def __init__(
        self,
        config: PipelineConfig,
        source: MassiveSource | None,
        storage: StorageBackend,
    ) -> None:
        self._config = config
        self._source = source
        self._storage = storage

    def sync_recent(
        self,
        *,
        datasets: list[str] | None = None,
        lookback_days: int | None = None,
        as_of_date: dt.date | None = None,
        shard_index: int = 0,
        shard_count: int = 1,
        workers: int | None = None,
        force: bool = False,
        dry_run: bool = False,
        keep_bronze: bool | None = None,
        run_tracker: RunShardTracker | None = None,
        cancel_event: threading.Event | None = None,
    ) -> SyncSummary:
        """Daily target: sync all newly published or restated files in the trailing lookback."""
        end_date = as_of_date or dt.datetime.now(MARKET_TZ).date()
        days = lookback_days if lookback_days is not None else self._config.sync.lookback_days
        start_date = end_date - dt.timedelta(days=max(days, 0))
        return self.sync_range(
            start_date=start_date,
            end_date=end_date,
            datasets=datasets,
            shard_index=shard_index,
            shard_count=shard_count,
            workers=workers,
            force=force,
            dry_run=dry_run,
            keep_bronze=keep_bronze,
            run_tracker=run_tracker,
            cancel_event=cancel_event,
        )

    def sync_range(
        self,
        start_date: dt.date,
        end_date: dt.date,
        *,
        datasets: list[str] | None = None,
        explicit_dates: frozenset[dt.date] | None = None,
        shard_index: int = 0,
        shard_count: int = 1,
        workers: int | None = None,
        force: bool = False,
        dry_run: bool = False,
        keep_bronze: bool | None = None,
        run_tracker: RunShardTracker | None = None,
        cancel_event: threading.Event | None = None,
    ) -> SyncSummary:
        """Ingest published files across `[start_date, end_date]` (or `explicit_dates`)."""
        if shard_count < 1:
            raise ValueError(f"shard_count must be >= 1, got {shard_count}")
        if not (0 <= shard_index < shard_count):
            raise ValueError(
                f"shard_index must satisfy 0 <= shard_index < shard_count "
                f"(got shard_index={shard_index}, shard_count={shard_count})"
            )

        target_datasets = datasets or self._config.sync.datasets
        effective_workers = max(
            1,
            int(workers if workers is not None else self._config.sync.workers),
        )
        effective_keep_bronze = (
            self._config.storage.keep_bronze if keep_bronze is None else keep_bronze
        )
        should_cancel = _make_cancel_checker(cancel_event, run_tracker)

        summary = SyncSummary(
            datasets=list(target_datasets),
            start_date=start_date,
            end_date=end_date,
            shard_index=shard_index,
            shard_count=shard_count,
        )

        ref_datasets = [d for d in target_datasets if is_reference_dataset(d)]
        s3_datasets = [d for d in target_datasets if not is_reference_dataset(d)]

        if s3_datasets and self._source is None:
            raise RuntimeError("MassiveS3Client source is required for flat-file datasets.")

        shard_items, ref_planned = self._discover_and_shard_items(
            s3_datasets=s3_datasets,
            ref_datasets=ref_datasets,
            start_date=start_date,
            end_date=end_date,
            explicit_dates=explicit_dates,
            shard_index=shard_index,
            shard_count=shard_count,
            force=force,
            dry_run=dry_run,
            summary=summary,
        )
        summary.shard_planned = len(shard_items) + ref_planned

        logger.info(
            "Planned ingestion work | shard=%d/%d discovered=%d pending_total=%d "
            "shard_items=%d ref_items=%d skipped=%d workers=%d",
            shard_index,
            shard_count,
            summary.discovered,
            summary.pending_total,
            summary.shard_planned,
            ref_planned,
            summary.skipped,
            effective_workers,
        )
        if run_tracker is not None:
            run_tracker.set_plan(
                discovered=summary.discovered,
                pending_total=summary.pending_total,
                planned=summary.shard_planned,
                skipped=summary.skipped,
            )

        if dry_run:
            if shard_index == 0:
                for ref_ds in ref_datasets:
                    logger.info("[DRY RUN] Would sync reference dataset | dataset=%s", ref_ds)
                    summary.ingested += 1
            for item in shard_items:
                logger.info(
                    "[DRY RUN] Would ingest | dataset=%s date=%s reason=%s size=%d",
                    item.spec.prefix,
                    item.remote.trading_date,
                    item.reason,
                    item.remote.size_bytes,
                )
                summary.ingested += 1
            if run_tracker is not None:
                run_tracker.finish(status="completed")
            return summary

        if shard_index == 0 and ref_datasets:
            self._sync_reference_datasets(
                ref_datasets=ref_datasets,
                summary=summary,
                run_tracker=run_tracker,
                cancel_event=cancel_event,
                should_cancel=should_cancel,
            )

        duckdb_threads_per_worker = max(1, self._config.parquet.duckdb_threads // effective_workers)
        duckdb_memory_per_worker = scale_memory_limit(
            self._config.parquet.duckdb_memory_limit, effective_workers
        )
        manifest_lock = threading.Lock()
        max_passes = 1 + max(0, int(self._config.sync.end_of_run_retries))

        def _commit_upload(
            item: _WorkItem,
            local_parquet: Path,
            work_dir: Path,
            entry_partial: ManifestEntry,
            upload_metadata: dict[str, str],
            read_mode: str,
            sort_mode: str,
            download_s: float,
            convert_s: float,
        ) -> ManifestEntry:
            try:
                if should_cancel() or (
                    run_tracker is not None and run_tracker.check_control() == "cancel"
                ):
                    raise RunCancelledError("Upload aborted: run cancelled")

                ok, v_reason = verify_local_parquet(
                    local_parquet,
                    expected_size=entry_partial.silver_size_bytes,
                )
                if not ok:
                    raise OSError(f"Refusing to upload invalid Parquet ({v_reason})")

                catalog_id = _MASSIVE_CATALOG_IDS.get(item.spec.prefix)
                if catalog_id is not None:
                    schema_errs = validate_parquet_schema(local_parquet, catalog_id)
                    if schema_errs:
                        raise RuntimeError(
                            f"Refusing to upload {catalog_id} with catalog schema mismatches: "
                            f"{schema_errs}"
                        )

                silver_rel = silver_relative_path(item.spec.prefix, item.remote.trading_date)
                had_committed_receipt = (
                    item.remote.trading_date.isoformat() in item.manifest.fingerprints
                )
                t_up = time.monotonic()
                silver_uri = self._storage.upload_file(
                    local_parquet,
                    silver_rel,
                    metadata=upload_metadata,
                )
                upload_s = time.monotonic() - t_up
                entry = ManifestEntry(
                    trading_date=entry_partial.trading_date,
                    dataset=entry_partial.dataset,
                    source_key=entry_partial.source_key,
                    source_etag=entry_partial.source_etag,
                    source_size_bytes=entry_partial.source_size_bytes,
                    source_last_modified=entry_partial.source_last_modified,
                    bronze_uri=entry_partial.bronze_uri,
                    silver_uri=silver_uri,
                    silver_size_bytes=entry_partial.silver_size_bytes,
                    row_count=entry_partial.row_count,
                    distinct_tickers=entry_partial.distinct_tickers,
                    schema_version=entry_partial.schema_version,
                    ingested_at_utc=dt.datetime.now(dt.UTC).isoformat(),
                    full_market=True,
                )
                try:
                    with manifest_lock:
                        item.manifest.save_entry(entry)
                except Exception:
                    if not had_committed_receipt:
                        try:
                            self._storage.delete_file(silver_rel)
                            logger.warning(
                                "Rolled back uncommitted Silver object after receipt failure | "
                                "path=%s",
                                silver_rel,
                            )
                        except STORAGE_ERRORS as del_exc:
                            logger.warning(
                                "Failed rolling back uncommitted Silver object %s: %s",
                                silver_rel,
                                del_exc,
                            )
                    raise

                logger.info(
                    "Ingested Silver Parquet | dataset=%s date=%s mode=%s sort=%s rows=%d "
                    "tickers=%s silver_bytes=%d download_s=%.1f convert_s=%.1f upload_s=%.1f",
                    item.spec.prefix,
                    item.remote.trading_date,
                    read_mode,
                    sort_mode,
                    entry.row_count,
                    entry.distinct_tickers,
                    entry.silver_size_bytes,
                    download_s,
                    convert_s,
                    upload_s,
                )
                return entry
            finally:
                shutil.rmtree(work_dir, ignore_errors=True)

        remaining = list(shard_items)
        for pass_idx in range(max_passes):
            if not remaining:
                break
            failed_this_pass: list[_WorkItem] = []

            if effective_workers == 1 or len(remaining) <= 1:
                # Overlap Silver upload with downloading/converting next item.
                in_flight: tuple[_WorkItem, Future[ManifestEntry]] | None = None

                def _drain_upload(
                    pair: tuple[_WorkItem, Future[ManifestEntry]] | None,
                    *,
                    _pass_idx: int = pass_idx,
                    _failed: list[_WorkItem] = failed_this_pass,
                ) -> None:
                    if pair is None:
                        return
                    prev_item, fut = pair
                    try:
                        entry = fut.result()
                    except RunCancelledError:
                        summary.cancelled = True
                        logger.info(
                            "Upload cancelled cleanly | dataset=%s date=%s",
                            prev_item.spec.prefix,
                            prev_item.remote.trading_date,
                        )
                        return
                    except Exception as exc:  # noqa: BLE001
                        msg = f"{prev_item.spec.prefix} {prev_item.remote.trading_date}: {exc}"
                        logger.exception("Failed uploading %s", msg)
                        if _pass_idx + 1 < max_passes:
                            _failed.append(prev_item)
                        else:
                            summary.failed += 1
                            summary.failures.append(msg)
                            if run_tracker is not None:
                                run_tracker.record_failed(
                                    dataset=prev_item.spec.prefix,
                                    trading_date=prev_item.remote.trading_date.isoformat(),
                                    error=str(exc),
                                )
                        return
                    summary.ingested += 1
                    summary.total_rows += entry.row_count
                    summary.total_silver_bytes += entry.silver_size_bytes
                    if run_tracker is not None:
                        run_tracker.record_ingested(
                            dataset=prev_item.spec.prefix,
                            trading_date=prev_item.remote.trading_date.isoformat(),
                            reason=prev_item.reason,
                            rows=entry.row_count,
                            silver_bytes=entry.silver_size_bytes,
                        )

                with ThreadPoolExecutor(max_workers=1) as upload_pool:
                    for item in remaining:
                        if cancel_event is not None and cancel_event.is_set():
                            summary.cancelled = True
                            break
                        if run_tracker is not None:
                            ctrl = run_tracker.check_control()
                            if ctrl == "pause":
                                summary.paused = True
                                break
                            if ctrl == "cancel":
                                summary.cancelled = True
                                break
                            if pass_idx > 0:
                                run_tracker.record_retry(
                                    dataset=item.spec.prefix,
                                    trading_date=item.remote.trading_date.isoformat(),
                                    attempt=pass_idx,
                                )
                        try:
                            prepared = self._prepare_silver_parquet(
                                remote=item.remote,
                                spec=item.spec,
                                reason=item.reason,
                                duckdb_threads=duckdb_threads_per_worker,
                                duckdb_memory_limit=duckdb_memory_per_worker,
                                keep_bronze=effective_keep_bronze,
                                run_tracker=run_tracker,
                                should_cancel=should_cancel,
                            )
                        except RunCancelledError:
                            with manifest_lock:
                                summary.cancelled = True
                            logger.info(
                                "Cancelled file cleanly | dataset=%s date=%s",
                                item.spec.prefix,
                                item.remote.trading_date,
                            )
                            break
                        except Exception as exc:  # noqa: BLE001
                            msg = f"{item.spec.prefix} {item.remote.trading_date}: {exc}"
                            logger.exception("Failed ingesting %s", msg)
                            if pass_idx + 1 < max_passes:
                                failed_this_pass.append(item)
                            else:
                                summary.failed += 1
                                summary.failures.append(msg)
                                if run_tracker is not None:
                                    run_tracker.record_failed(
                                        dataset=item.spec.prefix,
                                        trading_date=item.remote.trading_date.isoformat(),
                                        error=str(exc),
                                    )
                            continue

                        # Drain previous upload first (at most 1 Parquet in /tmp).
                        _drain_upload(in_flight)
                        in_flight = None
                        with manifest_lock:
                            stop_now = summary.cancelled or summary.paused
                        if stop_now:
                            shutil.rmtree(prepared[1], ignore_errors=True)
                            break
                        if run_tracker is not None:
                            run_tracker.set_phase(
                                item.spec.prefix,
                                item.remote.trading_date.isoformat(),
                                "uploading",
                            )
                        (
                            local_pq,
                            work_dir,
                            entry_partial,
                            up_meta,
                            read_mode,
                            sort_mode,
                            dl_s,
                            conv_s,
                        ) = prepared
                        fut = upload_pool.submit(
                            _commit_upload,
                            item,
                            local_pq,
                            work_dir,
                            entry_partial,
                            up_meta,
                            read_mode,
                            sort_mode,
                            dl_s,
                            conv_s,
                        )
                        in_flight = (item, fut)
                    _drain_upload(in_flight)
            else:
                def _run_item(
                    item: _WorkItem,
                    *,
                    _pass_idx: int = pass_idx,
                ) -> ManifestEntry | None:
                    if cancel_event is not None and cancel_event.is_set():
                        with manifest_lock:
                            summary.cancelled = True
                        return None
                    if run_tracker is not None:
                        ctrl = run_tracker.check_control()
                        if ctrl == "pause":
                            with manifest_lock:
                                summary.paused = True
                            return None
                        if ctrl == "cancel":
                            with manifest_lock:
                                summary.cancelled = True
                            return None
                        if _pass_idx > 0:
                            run_tracker.record_retry(
                                dataset=item.spec.prefix,
                                trading_date=item.remote.trading_date.isoformat(),
                                attempt=_pass_idx,
                            )
                    prepared = self._prepare_silver_parquet(
                        remote=item.remote,
                        spec=item.spec,
                        reason=item.reason,
                        duckdb_threads=duckdb_threads_per_worker,
                        duckdb_memory_limit=duckdb_memory_per_worker,
                        keep_bronze=effective_keep_bronze,
                        run_tracker=run_tracker,
                        should_cancel=should_cancel,
                    )
                    if run_tracker is not None:
                        run_tracker.set_phase(
                            item.spec.prefix,
                            item.remote.trading_date.isoformat(),
                            "uploading",
                        )
                    (
                        local_pq,
                        work_dir,
                        entry_partial,
                        up_meta,
                        read_mode,
                        sort_mode,
                        dl_s,
                        conv_s,
                    ) = prepared
                    return _commit_upload(
                        item,
                        local_pq,
                        work_dir,
                        entry_partial,
                        up_meta,
                        read_mode,
                        sort_mode,
                        dl_s,
                        conv_s,
                    )

                with ThreadPoolExecutor(max_workers=effective_workers) as pool:
                    future_to_item = {pool.submit(_run_item, item): item for item in remaining}
                    for future in as_completed(future_to_item):
                        item = future_to_item[future]
                        try:
                            entry = future.result()
                        except RunCancelledError:
                            summary.cancelled = True
                            logger.info(
                                "Cancelled file cleanly | dataset=%s date=%s",
                                item.spec.prefix,
                                item.remote.trading_date,
                            )
                            continue
                        except Exception as exc:  # noqa: BLE001
                            msg = f"{item.spec.prefix} {item.remote.trading_date}: {exc}"
                            logger.exception("Failed ingesting %s", msg)
                            if pass_idx + 1 < max_passes:
                                failed_this_pass.append(item)
                            else:
                                summary.failed += 1
                                summary.failures.append(msg)
                                if run_tracker is not None:
                                    run_tracker.record_failed(
                                        dataset=item.spec.prefix,
                                        trading_date=item.remote.trading_date.isoformat(),
                                        error=str(exc),
                                    )
                            continue
                        if entry is None:
                            continue
                        summary.ingested += 1
                        summary.total_rows += entry.row_count
                        summary.total_silver_bytes += entry.silver_size_bytes
                        if run_tracker is not None:
                            run_tracker.record_ingested(
                                dataset=item.spec.prefix,
                                trading_date=item.remote.trading_date.isoformat(),
                                reason=item.reason,
                                rows=entry.row_count,
                                silver_bytes=entry.silver_size_bytes,
                            )

            if summary.paused or summary.cancelled:
                break
            remaining = failed_this_pass

        if run_tracker is not None:
            if summary.cancelled:
                run_tracker.finish(status="cancelled")
            elif summary.paused:
                run_tracker.finish(status="paused")
            elif summary.failed > 0:
                run_tracker.finish(status="failed", error=summary.failures[0])
            else:
                run_tracker.finish(status="completed")

        return summary

    def _discover_and_shard_items(
        self,
        *,
        s3_datasets: list[str],
        ref_datasets: list[str],
        start_date: dt.date,
        end_date: dt.date,
        explicit_dates: frozenset[dt.date] | None,
        shard_index: int,
        shard_count: int,
        force: bool,
        dry_run: bool,
        summary: SyncSummary,
    ) -> tuple[list[_WorkItem], int]:
        discovered_items: list[
            tuple[DatasetSpec, RemoteFlatFile, DatasetManifest, dict[str, int]]
        ] = []

        for dataset_name in s3_datasets:
            assert self._source is not None
            spec = get_dataset_spec(dataset_name)
            manifest = DatasetManifest.load(spec.prefix, self._storage)
            silver_sizes = self._storage.list_files_with_sizes(f"silver/{spec.prefix}/")

            logger.info(
                "Listing Massive files | dataset=%s start=%s end=%s",
                spec.prefix,
                start_date,
                end_date,
            )
            remote_files = self._source.list_files(spec.prefix, start_date, end_date)
            if explicit_dates is not None:
                remote_files = [rf for rf in remote_files if rf.trading_date in explicit_dates]
            for remote in remote_files:
                discovered_items.append((spec, remote, manifest, silver_sizes))

        # Shard on the immutable discovered set so staggered task starts never skip
        # or duplicate files when an earlier shard commits receipts before a later shard boots.
        discovered_items.sort(key=lambda entry: (entry[1].trading_date, entry[0].prefix))
        ref_planned = len(ref_datasets) if shard_index == 0 else 0
        summary.discovered = len(discovered_items) + len(ref_datasets)
        summary.pending_total += len(ref_datasets)

        shard_items: list[_WorkItem] = []
        for idx, (spec, remote, manifest, silver_sizes) in enumerate(discovered_items):
            silver_rel = silver_relative_path(spec.prefix, remote.trading_date)
            should_ingest, reason = manifest.check_existing(
                trading_date=remote.trading_date,
                source_etag=remote.etag,
                schema_version=spec.schema_version,
                silver_rel_path=silver_rel,
                silver_sizes=silver_sizes,
                force=force,
            )
            if not should_ingest:
                logger.debug(
                    "Skipping verified file | dataset=%s date=%s reason=%s",
                    spec.prefix,
                    remote.trading_date,
                    reason,
                )
                summary.skipped += 1
                continue

            summary.pending_total += 1
            if idx % shard_count != shard_index:
                continue

            if not dry_run:
                if reason in {"empty_silver", "corrupt_parquet", "size_mismatch"}:
                    if self._storage.delete_file(silver_rel):
                        logger.warning(
                            "Removed corrupt/partial Silver file before re-ingest | "
                            "path=%s reason=%s",
                            silver_rel,
                            reason,
                        )
                elif reason == "new" and silver_rel in silver_sizes:
                    ok, v_reason = self._storage.verify_parquet_file(silver_rel)
                    if not ok and v_reason != "io_error" and self._storage.delete_file(silver_rel):
                        logger.warning(
                            "Removed corrupt unreceipted Silver file before re-ingest | "
                            "path=%s reason=%s",
                            silver_rel,
                            v_reason,
                        )

            shard_items.append(
                _WorkItem(
                    spec=spec,
                    remote=remote,
                    reason=reason,
                    manifest=manifest,
                )
            )

        return shard_items, ref_planned

    def _sync_reference_datasets(
        self,
        *,
        ref_datasets: list[str],
        summary: SyncSummary,
        run_tracker: RunShardTracker | None,
        cancel_event: threading.Event | None,
        should_cancel: Callable[[], bool],
    ) -> None:
        for ref_ds in ref_datasets:
            if cancel_event is not None and cancel_event.is_set():
                summary.cancelled = True
                break
            if run_tracker is not None:
                ctrl = run_tracker.check_control()
                if ctrl == "pause":
                    summary.paused = True
                    break
                if ctrl == "cancel":
                    summary.cancelled = True
                    break
                run_tracker.set_phase(ref_ds, "reference", "syncing_reference")
            try:
                res = sync_reference_dataset(
                    ref_ds,
                    self._storage,
                    cancel_event=cancel_event,
                )
            except Exception as exc:  # noqa: BLE001
                if should_cancel():
                    summary.cancelled = True
                    break
                msg = f"{ref_ds}: {exc}"
                logger.exception("Failed syncing reference dataset %s", msg)
                summary.failed += 1
                summary.failures.append(msg)
                if run_tracker is not None:
                    run_tracker.record_failed(
                        dataset=ref_ds,
                        trading_date="reference",
                        error=str(exc),
                    )
                continue
            summary.ingested += 1
            summary.total_rows += res.record_count
            summary.total_silver_bytes += res.bronze_size_bytes
            if run_tracker is not None:
                run_tracker.record_ingested(
                    dataset=ref_ds,
                    trading_date="reference",
                    reason="reference_sync",
                    rows=res.record_count,
                    silver_bytes=res.bronze_size_bytes,
                )

    def _should_stream_s3(self, remote: RemoteFlatFile, *, keep_bronze: bool) -> bool:
        if keep_bronze:
            return False
        if not isinstance(self._source, MassiveS3Client) and not (
            hasattr(self._source, "s3_credentials_for_duckdb")
            and hasattr(self._source, "read_gzip_header")
        ):
            return False
        mode = self._config.sync.s3_read_mode
        if mode == "stream":
            return True
        if mode == "auto":
            return remote.size_bytes > self._config.sync.stream_threshold_bytes
        return False

    def _prepare_silver_parquet(
        self,
        remote: RemoteFlatFile,
        spec: DatasetSpec,
        reason: str,
        duckdb_threads: int,
        keep_bronze: bool,
        run_tracker: RunShardTracker | None,
        should_cancel: Callable[[], bool] | None = None,
        duckdb_memory_limit: str | None = None,
    ) -> tuple[Path, Path, ManifestEntry, dict[str, str], str, str, float, float]:
        """Download (or stream) and convert full-market file to local Silver Parquet."""
        if should_cancel is not None and should_cancel():
            raise RunCancelledError("Ingestion cancelled before file start")

        is_nbbo_1s = spec.sampling_mode == "nbbo_1s"
        skip_sort = (
            False
            if is_nbbo_1s
            else (remote.size_bytes > self._config.parquet.sort_max_source_bytes)
        )
        sort_mode = (
            "nbbo_1s_sorted"
            if is_nbbo_1s
            else ("stream_order" if skip_sort else "sorted")
        )
        logger.info(
            "Ingesting file | dataset=%s date=%s reason=%s remote_bytes=%d sort=%s",
            spec.prefix,
            remote.trading_date,
            reason,
            remote.size_bytes,
            sort_mode,
        )
        base_scratch = self._config.storage.scratch_dir
        if base_scratch:
            Path(base_scratch).mkdir(parents=True, exist_ok=True)
        work_dir = Path(tempfile.mkdtemp(prefix="forup_", dir=base_scratch))
        cleanup_on_error = True

        try:
            local_csv_gz = work_dir / f"{remote.trading_date:%Y-%m-%d}.csv.gz"
            local_parquet = work_dir / "data.parquet"
            local_parquet_tmp = local_parquet.with_name(f"{local_parquet.name}.tmp")
            duckdb_tmp = work_dir / "duckdb_tmp"

            bronze_uri: str | None = None
            download_s = 0.0
            convert_s = 0.0
            read_mode = "download"
            stats: ConversionStats | None = None

            if self._should_stream_s3(remote, keep_bronze=keep_bronze):
                try:
                    if run_tracker is not None:
                        run_tracker.set_phase(
                            spec.prefix, remote.trading_date.isoformat(), "streaming"
                        )
                    t_hdr = time.monotonic()
                    header = self._source.read_gzip_header(remote.key)  # type: ignore[attr-defined]
                    s3_creds = self._source.s3_credentials_for_duckdb()  # type: ignore[attr-defined]
                    download_s = time.monotonic() - t_hdr

                    t_conv = time.monotonic()
                    stats = convert_s3_csv_gz_to_parquet(
                        s3_key=remote.key,
                        header=header,
                        s3_creds=s3_creds,
                        parquet_path=local_parquet,
                        spec=spec,
                        parquet_config=self._config.parquet,
                        temp_dir=duckdb_tmp,
                        duckdb_threads=duckdb_threads,
                        duckdb_memory_limit=duckdb_memory_limit,
                        skip_sort=skip_sort,
                        should_cancel=should_cancel,
                    )
                    convert_s = time.monotonic() - t_conv
                    read_mode = "stream"
                except ConversionCancelledError as exc:
                    raise RunCancelledError(str(exc)) from exc
                except RunCancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    if self._config.sync.s3_read_mode == "stream":
                        raise
                    local_parquet.unlink(missing_ok=True)
                    local_parquet_tmp.unlink(missing_ok=True)
                    shutil.rmtree(duckdb_tmp, ignore_errors=True)
                    logger.warning(
                        "DuckDB httpfs stream failed for %s (%s); falling back to download",
                        remote.key,
                        exc,
                    )
                    stats = None

            if stats is None:
                if should_cancel is not None and should_cancel():
                    raise RunCancelledError("Ingestion cancelled before download")
                if run_tracker is not None:
                    run_tracker.set_phase(
                        spec.prefix, remote.trading_date.isoformat(), "downloading"
                    )
                t_dl = time.monotonic()
                self._download_with_retries(
                    remote,
                    local_csv_gz,
                    should_cancel=should_cancel,
                )
                download_s = time.monotonic() - t_dl

                if should_cancel is not None and should_cancel():
                    raise RunCancelledError("Ingestion cancelled before conversion")
                if run_tracker is not None:
                    run_tracker.set_phase(
                        spec.prefix, remote.trading_date.isoformat(), "converting"
                    )
                t_conv = time.monotonic()
                try:
                    stats = convert_csv_gz_to_parquet(
                        csv_gz_path=local_csv_gz,
                        parquet_path=local_parquet,
                        spec=spec,
                        parquet_config=self._config.parquet,
                        temp_dir=duckdb_tmp,
                        duckdb_threads=duckdb_threads,
                        duckdb_memory_limit=duckdb_memory_limit,
                        skip_sort=skip_sort,
                        should_cancel=should_cancel,
                    )
                except ConversionCancelledError as exc:
                    raise RunCancelledError(str(exc)) from exc
                convert_s = time.monotonic() - t_conv

                if keep_bronze:
                    if should_cancel is not None and should_cancel():
                        raise RunCancelledError("Ingestion cancelled before Bronze upload")
                    bronze_rel = bronze_relative_path(spec.prefix, remote.trading_date)
                    bronze_uri = self._storage.upload_file(local_csv_gz, bronze_rel)
                    logger.info("Uploaded Bronze raw archive | uri=%s", bronze_uri)

                # Free `/tmp` tmpfs immediately before uploading Parquet.
                local_csv_gz.unlink(missing_ok=True)
                read_mode = "download"

            upload_metadata: dict[str, str] = {
                "trading_date": remote.trading_date.isoformat(),
                "source_etag": remote.etag,
                "schema_version": str(spec.schema_version),
                "full_market": "true",
            }
            entry_partial = ManifestEntry(
                trading_date=remote.trading_date.isoformat(),
                dataset=spec.prefix,
                source_key=remote.key,
                source_etag=remote.etag,
                source_size_bytes=remote.size_bytes,
                source_last_modified=remote.last_modified,
                bronze_uri=bronze_uri,
                silver_uri="",
                silver_size_bytes=stats.parquet_size_bytes,
                row_count=stats.row_count,
                distinct_tickers=stats.distinct_tickers,
                schema_version=spec.schema_version,
                ingested_at_utc="",
                full_market=True,
            )
            cleanup_on_error = False
            return (
                local_parquet,
                work_dir,
                entry_partial,
                upload_metadata,
                read_mode,
                sort_mode,
                download_s,
                convert_s,
            )
        finally:
            if cleanup_on_error:
                shutil.rmtree(work_dir, ignore_errors=True)

    def _download_with_retries(
        self,
        remote: RemoteFlatFile,
        destination: Path,
        *,
        should_cancel: Callable[[], bool] | None = None,
    ) -> None:
        max_retries = max(self._config.sync.max_retries, 1)
        backoff = self._config.sync.retry_backoff_seconds
        part_path = destination.with_name(f"{destination.name}.part")
        last_exc: Exception | None = None

        def _check_cancel_cb(_bytes_transferred: int) -> None:
            if should_cancel is not None and should_cancel():
                raise RunCancelledError("Download cancelled")

        for attempt in range(1, max_retries + 1):
            part_path.unlink(missing_ok=True)
            destination.unlink(missing_ok=True)
            if should_cancel is not None and should_cancel():
                raise RunCancelledError("Download cancelled")
            try:
                source = self._source
                if source is None:
                    raise RuntimeError("S3 source client is not configured")
                if isinstance(source, MassiveS3Client) and should_cancel is not None:
                    source.download_file(
                        remote.key,
                        part_path,
                        callback=_check_cancel_cb,
                    )
                else:
                    source.download_file(remote.key, part_path)

                if not part_path.is_file():
                    raise OSError(f"Download produced no file for {remote.key}")
                actual_size = part_path.stat().st_size
                if actual_size <= 0:
                    raise OSError(f"Downloaded empty file for {remote.key}")
                if remote.size_bytes > 0 and actual_size != remote.size_bytes:
                    raise OSError(
                        f"Incomplete download for {remote.key}: "
                        f"got {actual_size} bytes, expected {remote.size_bytes}"
                    )
                with part_path.open("rb") as fh:
                    magic = fh.read(2)
                if magic != _GZIP_MAGIC:
                    raise OSError(f"Invalid gzip header for {remote.key}")

                os.replace(part_path, destination)
                return
            except RunCancelledError:
                part_path.unlink(missing_ok=True)
                destination.unlink(missing_ok=True)
                raise
            except Exception as exc:  # noqa: BLE001
                part_path.unlink(missing_ok=True)
                destination.unlink(missing_ok=True)
                last_exc = exc
                if attempt == max_retries:
                    break
                sleep_s = backoff * (2 ** (attempt - 1))
                logger.warning(
                    "Download failed (attempt %d/%d) for %s: %s; retrying in %.1fs",
                    attempt,
                    max_retries,
                    remote.key,
                    exc,
                    sleep_s,
                )
                deadline = time.monotonic() + sleep_s
                while True:
                    if should_cancel is not None and should_cancel():
                        raise RunCancelledError("Download retry cancelled") from None
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    time.sleep(min(0.25, remaining))

        assert last_exc is not None
        raise last_exc


