"""Daily sync and parallel sharded historical backfill orchestrator.

Flow per trading day file:
1. List Massive S3 prefix for the date window (skips weekends/holidays naturally) and
   filter to explicit dates when provided.
2. Resolve point-in-time index constituents from `market-metadata` and/or explicit symbols.
3. Bulk-verify actual Silver Parquet objects + per-day receipts: skip valid files that
   already cover the requested symbols; union-expand symbols so existing tickers are never lost.
4. Round-robin shard pending `(trading_date, dataset)` work across Cloud Run Job tasks.
5. Support cooperative pause/cancel checkpoints via `RunShardTracker`.
6. Download `.csv.gz` (or stream huge files via DuckDB `httpfs` with automatic download fallback).
7. Filter to target tickers and sort out-of-core via DuckDB into lossless ZSTD Parquet.
8. Immediately unlink `.csv.gz` to protect `/tmp` tmpfs and overlap async Silver upload (from reup)
   when running sequential shards.
9. Run an end-of-shard retry pass (from reup) for any transiently failed items.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import shutil
import tempfile
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from massive_ingest.config import PipelineConfig, StorageConfig, resolve_refdata_uri
from massive_ingest.convert import (
    ConversionCancelledError,
    ConversionStats,
    convert_csv_gz_to_parquet,
    convert_s3_csv_gz_to_parquet,
)
from massive_ingest.datasets import DatasetSpec, get_dataset_spec
from massive_ingest.manifest import DatasetManifest, ManifestEntry
from massive_ingest.massive_s3 import MassiveS3Client, MassiveSource, RemoteFlatFile
from massive_ingest.storage import StorageBackend, verify_local_parquet
from massive_ingest.universe import (
    ResolvedUniverse,
    UniverseCatalog,
    compute_universe_hash,
    normalize_symbols,
    normalize_universe_names,
    resolve_symbols_for_date,
)

if TYPE_CHECKING:
    from massive_ingest.runs import RunShardTracker

logger = logging.getLogger(__name__)
MARKET_TZ = ZoneInfo("America/New_York")
_GZIP_MAGIC = b"\x1f\x8b"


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
    state: dict[str, object] = {"cancelled": False, "last_poll": 0.0}

    def _should_cancel() -> bool:
        if cancel_event is not None and cancel_event.is_set():
            return True
        if run_tracker is None:
            return False
        with lock:
            if state["cancelled"]:
                return True
            now = time.monotonic()
            if (now - float(state["last_poll"])) < poll_interval_s:
                return False
            state["last_poll"] = now
        if run_tracker.check_control() == "cancel":
            with lock:
                state["cancelled"] = True
            return True
        return False

    return _should_cancel


@dataclass
class SyncSummary:
    datasets: list[str]
    start_date: dt.date
    end_date: dt.date
    universes: list[str] = field(default_factory=list)
    symbols: list[str] = field(default_factory=list)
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
    resolved_universe: ResolvedUniverse | None
    manifest: DatasetManifest


def bronze_relative_path(dataset: str, trading_date: dt.date) -> str:
    clean = dataset.strip("/")
    return (
        f"bronze/{clean}/{trading_date:%Y}/{trading_date:%m}/"
        f"{trading_date:%Y-%m-%d}.csv.gz"
    )


def silver_relative_path(dataset: str, trading_date: dt.date) -> str:
    clean = dataset.strip("/")
    return (
        f"silver/{clean}/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


class IngestionPipeline:
    """Coordinates Massive flat-file ingestion into point-in-time filtered Silver Parquet."""

    def __init__(
        self,
        config: PipelineConfig,
        source: MassiveSource,
        storage: StorageBackend,
        *,
        universe_catalog: UniverseCatalog | None = None,
    ) -> None:
        self._config = config
        self._source = source
        self._storage = storage
        self._universe_catalog = universe_catalog

    def _get_universe_catalog(self) -> UniverseCatalog:
        if self._universe_catalog is None:
            refdata_uri = resolve_refdata_uri(
                self._storage.root_uri,
                self._config.universe.refdata_uri,
            )
            self._universe_catalog = UniverseCatalog.load(refdata_uri)
        return self._universe_catalog

    def sync_recent(
        self,
        *,
        datasets: list[str] | None = None,
        universes: Sequence[str] | None = None,
        symbols: Sequence[str] | None = None,
        lookback_days: int | None = None,
        as_of_date: dt.date | None = None,
        shard_index: int = 0,
        shard_count: int = 1,
        workers: int | None = None,
        carry_forward_latest: bool | None = None,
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
            universes=universes,
            symbols=symbols,
            shard_index=shard_index,
            shard_count=shard_count,
            workers=workers,
            carry_forward_latest=carry_forward_latest,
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
        universes: Sequence[str] | None = None,
        symbols: Sequence[str] | None = None,
        explicit_dates: frozenset[dt.date] | None = None,
        shard_index: int = 0,
        shard_count: int = 1,
        workers: int | None = None,
        carry_forward_latest: bool | None = None,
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
        raw_universes = self._config.universe.names if universes is None else universes
        target_universes = normalize_universe_names(raw_universes)
        target_symbols = normalize_symbols(symbols)
        allow_carry_forward = (
            self._config.universe.carry_forward_latest
            if carry_forward_latest is None
            else carry_forward_latest
        )
        effective_workers = max(
            1,
            int(workers if workers is not None else self._config.sync.workers),
        )
        effective_keep_bronze = (
            self._config.storage.keep_bronze if keep_bronze is None else keep_bronze
        )
        should_cancel = _make_cancel_checker(cancel_event, run_tracker)

        catalog: UniverseCatalog | None = None
        if target_universes:
            catalog = self._get_universe_catalog()

        summary = SyncSummary(
            datasets=list(target_datasets),
            start_date=start_date,
            end_date=end_date,
            universes=list(target_universes),
            symbols=list(target_symbols),
            shard_index=shard_index,
            shard_count=shard_count,
        )

        universe_cache: dict[dt.date, ResolvedUniverse | None] = {}
        pending_items: list[_WorkItem] = []

        for dataset_name in target_datasets:
            spec = get_dataset_spec(dataset_name)
            manifest = DatasetManifest.load(spec.prefix, self._storage)
            silver_sizes = self._storage.list_files_with_sizes(f"silver/{spec.prefix}/")

            logger.info(
                "Listing Massive files | dataset=%s start=%s end=%s universes=%s symbols=%d",
                spec.prefix,
                start_date,
                end_date,
                ",".join(target_universes) if target_universes else "NONE",
                len(target_symbols),
            )
            remote_files = self._source.list_files(spec.prefix, start_date, end_date)
            if explicit_dates is not None:
                remote_files = [rf for rf in remote_files if rf.trading_date in explicit_dates]
            summary.discovered += len(remote_files)

            for remote in remote_files:
                if remote.trading_date not in universe_cache:
                    universe_cache[remote.trading_date] = resolve_symbols_for_date(
                        remote.trading_date,
                        universes=target_universes,
                        explicit_symbols=target_symbols,
                        catalog=catalog,
                        carry_forward_latest=allow_carry_forward,
                    )
                resolved = universe_cache[remote.trading_date]
                silver_rel = silver_relative_path(spec.prefix, remote.trading_date)

                should_ingest, reason, merged_symbols = manifest.check_existing(
                    trading_date=remote.trading_date,
                    source_etag=remote.etag,
                    schema_version=spec.schema_version,
                    silver_rel_path=silver_rel,
                    silver_sizes=silver_sizes,
                    target_universe=resolved,
                    catalog=catalog,
                    catalog_loader=self._get_universe_catalog,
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
                        if not ok and self._storage.delete_file(silver_rel):
                            logger.warning(
                                "Removed corrupt unreceipted Silver file before re-ingest | "
                                "path=%s reason=%s",
                                silver_rel,
                                v_reason,
                            )

                if merged_symbols is not None and resolved is not None:
                    resolved = ResolvedUniverse(
                        universes=resolved.universes,
                        symbols=merged_symbols,
                        universe_hash=compute_universe_hash(resolved.universes, merged_symbols),
                        carried_forward=resolved.carried_forward,
                        explicit_symbols=resolved.explicit_symbols,
                    )

                pending_items.append(
                    _WorkItem(
                        spec=spec,
                        remote=remote,
                        reason=reason,
                        resolved_universe=resolved,
                        manifest=manifest,
                    )
                )

        # Deterministic ordering ensures every parallel shard agrees on item indices.
        pending_items.sort(key=lambda item: (item.remote.trading_date, item.spec.prefix))
        summary.pending_total = len(pending_items)
        shard_items = [
            item for idx, item in enumerate(pending_items) if idx % shard_count == shard_index
        ]
        summary.shard_planned = len(shard_items)

        logger.info(
            "Planned ingestion work | shard=%d/%d discovered=%d pending_total=%d "
            "shard_items=%d skipped=%d workers=%d",
            shard_index,
            shard_count,
            summary.discovered,
            summary.pending_total,
            summary.shard_planned,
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
            for item in shard_items:
                u_label = (
                    f"{','.join(item.resolved_universe.universes) or 'SYMBOLS'} "
                    f"({len(item.resolved_universe.symbols)} tickers)"
                    if item.resolved_universe is not None
                    else "ALL"
                )
                logger.info(
                    "[DRY RUN] Would ingest | dataset=%s date=%s reason=%s "
                    "size=%d universe=%s",
                    item.spec.prefix,
                    item.remote.trading_date,
                    item.reason,
                    item.remote.size_bytes,
                    u_label,
                )
                summary.ingested += 1
            if run_tracker is not None:
                run_tracker.finish(status="completed")
            return summary

        duckdb_threads_per_worker = max(1, self._config.parquet.duckdb_threads // effective_workers)
        manifest_lock = threading.Lock()
        max_passes = 1 + max(0, int(self._config.sync.end_of_run_retries))

        def _commit_upload(
            item: _WorkItem,
            local_parquet: Path,
            work_dir: Path,
            entry_partial: ManifestEntry,
            upload_metadata: dict[str, str],
            read_mode: str,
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
                    universes=entry_partial.universes,
                    universe_hash=entry_partial.universe_hash,
                    expected_tickers=entry_partial.expected_tickers,
                    missing_tickers=entry_partial.missing_tickers,
                    universe_carried_forward=entry_partial.universe_carried_forward,
                    explicit_symbols=entry_partial.explicit_symbols,
                    covered_symbols=entry_partial.covered_symbols,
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
                        except Exception as del_exc:  # noqa: BLE001
                            logger.warning(
                                "Failed rolling back uncommitted Silver object %s: %s",
                                silver_rel,
                                del_exc,
                            )
                    raise

                ticker_info = (
                    f"{entry.distinct_tickers}/{entry.expected_tickers}"
                    if entry.expected_tickers is not None
                    else str(entry.distinct_tickers)
                )
                logger.info(
                    "Ingested Silver Parquet | dataset=%s date=%s mode=%s rows=%d "
                    "tickers=%s silver_bytes=%d download_s=%.1f convert_s=%.1f upload_s=%.1f",
                    item.spec.prefix,
                    item.remote.trading_date,
                    read_mode,
                    entry.row_count,
                    ticker_info,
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
                # Overlap Silver upload with downloading/converting next item (borrowed from reup).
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
                                resolved_universe=item.resolved_universe,
                                duckdb_threads=duckdb_threads_per_worker,
                                keep_bronze=effective_keep_bronze,
                                run_tracker=run_tracker,
                                should_cancel=should_cancel,
                            )
                        except RunCancelledError:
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
                        if summary.cancelled or summary.paused:
                            shutil.rmtree(prepared[1], ignore_errors=True)
                            break
                        if run_tracker is not None:
                            run_tracker.set_phase(
                                item.spec.prefix,
                                item.remote.trading_date.isoformat(),
                                "uploading",
                            )
                        local_pq, work_dir, entry_partial, up_meta, read_mode, dl_s, conv_s = (
                            prepared
                        )
                        fut = upload_pool.submit(
                            _commit_upload,
                            item,
                            local_pq,
                            work_dir,
                            entry_partial,
                            up_meta,
                            read_mode,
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
                        summary.cancelled = True
                        return None
                    if run_tracker is not None:
                        ctrl = run_tracker.check_control()
                        if ctrl == "pause":
                            summary.paused = True
                            return None
                        if ctrl == "cancel":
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
                        resolved_universe=item.resolved_universe,
                        duckdb_threads=duckdb_threads_per_worker,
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
                    local_pq, work_dir, entry_partial, up_meta, read_mode, dl_s, conv_s = prepared
                    return _commit_upload(
                        item, local_pq, work_dir, entry_partial, up_meta, read_mode, dl_s, conv_s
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
        resolved_universe: ResolvedUniverse | None,
        duckdb_threads: int,
        keep_bronze: bool,
        run_tracker: RunShardTracker | None,
        should_cancel: Callable[[], bool] | None = None,
    ) -> tuple[Path, Path, ManifestEntry, dict[str, str], str, float, float]:
        """Download (or stream) and convert/filter to local Silver Parquet."""
        if should_cancel is not None and should_cancel():
            raise RunCancelledError("Ingestion cancelled before file start")

        universes_label = (
            ",".join(resolved_universe.universes) or "SYMBOLS"
            if resolved_universe is not None
            else "ALL"
        )
        logger.info(
            "Ingesting file | dataset=%s date=%s reason=%s remote_bytes=%d scope=%s",
            spec.prefix,
            remote.trading_date,
            reason,
            remote.size_bytes,
            universes_label,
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
            allowed_tickers = (
                resolved_universe.symbols if resolved_universe is not None else None
            )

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
                        allowed_tickers=allowed_tickers,
                        duckdb_threads=duckdb_threads,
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
                        allowed_tickers=allowed_tickers,
                        duckdb_threads=duckdb_threads,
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

            if stats.missing_tickers:
                sample = ", ".join(stats.missing_tickers[:10])
                extra = (
                    f" (+{len(stats.missing_tickers) - 10} more)"
                    if len(stats.missing_tickers) > 10
                    else ""
                )
                logger.warning(
                    "Missing %d expected universe ticker(s) | dataset=%s date=%s sample=%s%s",
                    len(stats.missing_tickers),
                    spec.prefix,
                    remote.trading_date,
                    sample,
                    extra,
                )

            upload_metadata: dict[str, str] = {
                "trading_date": remote.trading_date.isoformat(),
                "source_etag": remote.etag,
                "schema_version": str(spec.schema_version),
                "universes": (
                    ",".join(resolved_universe.universes)
                    if resolved_universe is not None
                    else ""
                ),
                "universe_hash": (
                    resolved_universe.universe_hash if resolved_universe is not None else ""
                ),
            }
            covered_symbols = (
                resolved_universe.symbols if resolved_universe is not None else ()
            )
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
                universes=resolved_universe.universes if resolved_universe is not None else (),
                universe_hash=(
                    resolved_universe.universe_hash if resolved_universe is not None else ""
                ),
                expected_tickers=stats.expected_tickers,
                missing_tickers=stats.missing_tickers,
                universe_carried_forward=(
                    resolved_universe.carried_forward if resolved_universe is not None else False
                ),
                explicit_symbols=(
                    resolved_universe.explicit_symbols if resolved_universe is not None else ()
                ),
                covered_symbols=covered_symbols,
            )
            cleanup_on_error = False
            return (
                local_parquet,
                work_dir,
                entry_partial,
                upload_metadata,
                read_mode,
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
                if isinstance(self._source, MassiveS3Client) and should_cancel is not None:
                    self._source.download_file(
                        remote.key,
                        part_path,
                        callback=_check_cancel_cb,
                    )
                else:
                    self._source.download_file(remote.key, part_path)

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
                time.sleep(sleep_s)

        assert last_exc is not None
        raise last_exc


# Ensure unused imports check stays clean if StorageConfig is referenced elsewhere.
_STORAGE_CONFIG_TYPE = StorageConfig
