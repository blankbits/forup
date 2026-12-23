"""Daily sync and parallel sharded historical backfill orchestrator.

Flow per trading day file:
1. List Massive S3 prefix for the date window (skips weekends/holidays naturally).
2. Resolve point-in-time index constituents from `market-metadata` (when configured).
3. Check per-dataset per-day receipt index (skip if ETag, schema_version, and universe_hash match).
4. Round-robin shard pending `(trading_date, dataset)` work across Cloud Run Job tasks.
5. Download `.csv.gz` (or stream huge files via DuckDB `httpfs`) with retries.
6. Optionally archive raw `.csv.gz` to Bronze storage (disabled by default).
7. Filter to point-in-time universe tickers and sort out-of-core via DuckDB into ZSTD Parquet.
8. Delete local `.csv.gz` immediately to protect `/tmp` tmpfs before uploading Parquet.
9. Upload Parquet to Silver Hive-partitioned storage.
10. Write concurrency-safe per-day receipt immediately and clean up scratch directory.
"""

from __future__ import annotations

import datetime as dt
import logging
import shutil
import tempfile
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from zoneinfo import ZoneInfo

from massive_ingest.config import PipelineConfig, resolve_refdata_uri
from massive_ingest.convert import (
    ConversionStats,
    convert_csv_gz_to_parquet,
    convert_s3_csv_gz_to_parquet,
)
from massive_ingest.datasets import DatasetSpec, get_dataset_spec
from massive_ingest.manifest import DatasetManifest, ManifestEntry
from massive_ingest.massive_s3 import MassiveS3Client, MassiveSource, RemoteFlatFile
from massive_ingest.storage import StorageBackend
from massive_ingest.universe import (
    ResolvedUniverse,
    UniverseCatalog,
    normalize_universe_names,
)

logger = logging.getLogger(__name__)
MARKET_TZ = ZoneInfo("America/New_York")


@dataclass
class SyncSummary:
    datasets: list[str]
    start_date: dt.date
    end_date: dt.date
    universes: list[str] = field(default_factory=list)
    shard_index: int = 0
    shard_count: int = 1
    discovered: int = 0
    pending_total: int = 0
    shard_planned: int = 0
    ingested: int = 0
    skipped: int = 0
    failed: int = 0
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
        lookback_days: int | None = None,
        as_of_date: dt.date | None = None,
        shard_index: int = 0,
        shard_count: int = 1,
        workers: int | None = None,
        carry_forward_latest: bool | None = None,
        force: bool = False,
        dry_run: bool = False,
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
            shard_index=shard_index,
            shard_count=shard_count,
            workers=workers,
            carry_forward_latest=carry_forward_latest,
            force=force,
            dry_run=dry_run,
        )

    def sync_range(
        self,
        start_date: dt.date,
        end_date: dt.date,
        *,
        datasets: list[str] | None = None,
        universes: Sequence[str] | None = None,
        shard_index: int = 0,
        shard_count: int = 1,
        workers: int | None = None,
        carry_forward_latest: bool | None = None,
        force: bool = False,
        dry_run: bool = False,
    ) -> SyncSummary:
        """Ingest all published files for configured datasets across `[start_date, end_date]`."""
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
        allow_carry_forward = (
            self._config.universe.carry_forward_latest
            if carry_forward_latest is None
            else carry_forward_latest
        )
        effective_workers = max(
            1,
            int(workers if workers is not None else self._config.sync.workers),
        )

        catalog: UniverseCatalog | None = None
        if target_universes:
            catalog = self._get_universe_catalog()

        summary = SyncSummary(
            datasets=list(target_datasets),
            start_date=start_date,
            end_date=end_date,
            universes=list(target_universes),
            shard_index=shard_index,
            shard_count=shard_count,
        )

        universe_cache: dict[dt.date, ResolvedUniverse] = {}
        pending_items: list[_WorkItem] = []

        for dataset_name in target_datasets:
            spec = get_dataset_spec(dataset_name)
            manifest = DatasetManifest.load(spec.prefix, self._storage)

            logger.info(
                "Listing Massive files | dataset=%s start=%s end=%s universes=%s",
                spec.prefix,
                start_date,
                end_date,
                ",".join(target_universes) if target_universes else "ALL",
            )
            remote_files = self._source.list_files(spec.prefix, start_date, end_date)
            summary.discovered += len(remote_files)

            for remote in remote_files:
                resolved: ResolvedUniverse | None = None
                if catalog is not None and target_universes:
                    resolved = universe_cache.get(remote.trading_date)
                    if resolved is None:
                        resolved = catalog.resolve(
                            remote.trading_date,
                            target_universes,
                            carry_forward_latest=allow_carry_forward,
                        )
                        universe_cache[remote.trading_date] = resolved

                should_ingest, reason = manifest.needs_ingest(
                    trading_date=remote.trading_date,
                    source_etag=remote.etag,
                    schema_version=spec.schema_version,
                    universe_hash=resolved.universe_hash if resolved is not None else "",
                    force=force,
                )
                if not should_ingest:
                    logger.debug(
                        "Skipping up-to-date file | dataset=%s date=%s etag=%s",
                        spec.prefix,
                        remote.trading_date,
                        remote.etag,
                    )
                    summary.skipped += 1
                    continue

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

        if dry_run:
            for item in shard_items:
                u_label = (
                    f"{','.join(item.resolved_universe.universes)} "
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
            return summary

        duckdb_threads_per_worker = max(1, self._config.parquet.duckdb_threads // effective_workers)
        manifest_lock = threading.Lock()

        def _process(item: _WorkItem) -> ManifestEntry:
            entry = self._ingest_single_file(
                remote=item.remote,
                spec=item.spec,
                reason=item.reason,
                resolved_universe=item.resolved_universe,
                duckdb_threads=duckdb_threads_per_worker,
            )
            with manifest_lock:
                item.manifest.save_entry(entry)
            return entry

        if effective_workers == 1 or len(shard_items) <= 1:
            for item in shard_items:
                try:
                    entry = _process(item)
                except Exception as exc:  # noqa: BLE001
                    msg = f"{item.spec.prefix} {item.remote.trading_date}: {exc}"
                    logger.exception("Failed ingesting %s", msg)
                    summary.failed += 1
                    summary.failures.append(msg)
                    continue
                summary.ingested += 1
                summary.total_rows += entry.row_count
                summary.total_silver_bytes += entry.silver_size_bytes
        else:
            with ThreadPoolExecutor(max_workers=effective_workers) as pool:
                future_to_item = {pool.submit(_process, item): item for item in shard_items}
                for future in as_completed(future_to_item):
                    item = future_to_item[future]
                    try:
                        entry = future.result()
                    except Exception as exc:  # noqa: BLE001
                        msg = f"{item.spec.prefix} {item.remote.trading_date}: {exc}"
                        logger.exception("Failed ingesting %s", msg)
                        summary.failed += 1
                        summary.failures.append(msg)
                        continue
                    summary.ingested += 1
                    summary.total_rows += entry.row_count
                    summary.total_silver_bytes += entry.silver_size_bytes

        return summary

    def _should_stream_s3(self, remote: RemoteFlatFile) -> bool:
        if self._config.storage.keep_bronze:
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

    def _ingest_single_file(
        self,
        remote: RemoteFlatFile,
        spec: DatasetSpec,
        reason: str,
        resolved_universe: ResolvedUniverse | None,
        duckdb_threads: int,
    ) -> ManifestEntry:
        """Download (or stream), convert/filter to Silver Parquet, upload, and return receipt."""
        universes_label = (
            ",".join(resolved_universe.universes) if resolved_universe is not None else "ALL"
        )
        logger.info(
            "Ingesting file | dataset=%s date=%s reason=%s remote_bytes=%d universes=%s",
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

        try:
            local_csv_gz = work_dir / f"{remote.trading_date:%Y-%m-%d}.csv.gz"
            local_parquet = work_dir / "data.parquet"
            duckdb_tmp = work_dir / "duckdb_tmp"

            bronze_uri: str | None = None
            download_s = 0.0
            allowed_tickers = (
                resolved_universe.symbols if resolved_universe is not None else None
            )

            if self._should_stream_s3(remote):
                t_hdr = time.monotonic()
                header = self._source.read_gzip_header(remote.key)  # type: ignore[attr-defined]
                s3_creds = self._source.s3_credentials_for_duckdb()  # type: ignore[attr-defined]
                download_s = time.monotonic() - t_hdr

                t_conv = time.monotonic()
                stats: ConversionStats = convert_s3_csv_gz_to_parquet(
                    s3_key=remote.key,
                    header=header,
                    s3_creds=s3_creds,
                    parquet_path=local_parquet,
                    spec=spec,
                    parquet_config=self._config.parquet,
                    temp_dir=duckdb_tmp,
                    allowed_tickers=allowed_tickers,
                    duckdb_threads=duckdb_threads,
                )
                convert_s = time.monotonic() - t_conv
                read_mode = "stream"
            else:
                t_dl = time.monotonic()
                self._download_with_retries(remote.key, local_csv_gz)
                download_s = time.monotonic() - t_dl

                if self._config.storage.keep_bronze:
                    bronze_rel = bronze_relative_path(spec.prefix, remote.trading_date)
                    bronze_uri = self._storage.upload_file(local_csv_gz, bronze_rel)
                    logger.info("Uploaded Bronze raw archive | uri=%s", bronze_uri)

                t_conv = time.monotonic()
                stats = convert_csv_gz_to_parquet(
                    csv_gz_path=local_csv_gz,
                    parquet_path=local_parquet,
                    spec=spec,
                    parquet_config=self._config.parquet,
                    temp_dir=duckdb_tmp,
                    allowed_tickers=allowed_tickers,
                    duckdb_threads=duckdb_threads,
                )
                convert_s = time.monotonic() - t_conv
                # Free `/tmp` tmpfs immediately before uploading Parquet.
                local_csv_gz.unlink(missing_ok=True)
                read_mode = "download"

            silver_rel = silver_relative_path(spec.prefix, remote.trading_date)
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
            t_up = time.monotonic()
            silver_uri = self._storage.upload_file(
                local_parquet,
                silver_rel,
                metadata=upload_metadata,
            )
            upload_s = time.monotonic() - t_up

            ticker_info = (
                f"{stats.distinct_tickers}/{stats.expected_tickers}"
                if stats.expected_tickers is not None
                else str(stats.distinct_tickers)
            )
            logger.info(
                "Ingested Silver Parquet | dataset=%s date=%s mode=%s rows=%d "
                "tickers=%s silver_bytes=%d download_s=%.1f convert_s=%.1f upload_s=%.1f",
                spec.prefix,
                remote.trading_date,
                read_mode,
                stats.row_count,
                ticker_info,
                stats.parquet_size_bytes,
                download_s,
                convert_s,
                upload_s,
            )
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

            return ManifestEntry(
                trading_date=remote.trading_date.isoformat(),
                dataset=spec.prefix,
                source_key=remote.key,
                source_etag=remote.etag,
                source_size_bytes=remote.size_bytes,
                source_last_modified=remote.last_modified,
                bronze_uri=bronze_uri,
                silver_uri=silver_uri,
                silver_size_bytes=stats.parquet_size_bytes,
                row_count=stats.row_count,
                distinct_tickers=stats.distinct_tickers,
                schema_version=spec.schema_version,
                ingested_at_utc=dt.datetime.now(dt.UTC).isoformat(),
                universes=resolved_universe.universes if resolved_universe is not None else (),
                universe_hash=(
                    resolved_universe.universe_hash if resolved_universe is not None else ""
                ),
                expected_tickers=stats.expected_tickers,
                missing_tickers=stats.missing_tickers,
                universe_carried_forward=(
                    resolved_universe.carried_forward if resolved_universe is not None else False
                ),
            )
        finally:
            shutil.rmtree(work_dir, ignore_errors=True)

    def _download_with_retries(self, key: str, destination: Path) -> None:
        max_retries = max(self._config.sync.max_retries, 1)
        backoff = self._config.sync.retry_backoff_seconds
        last_exc: Exception | None = None

        for attempt in range(1, max_retries + 1):
            try:
                self._source.download_file(key, destination)
                return
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if attempt == max_retries:
                    break
                sleep_s = backoff * (2 ** (attempt - 1))
                logger.warning(
                    "Download failed (attempt %d/%d) for %s: %s; retrying in %.1fs",
                    attempt,
                    max_retries,
                    key,
                    exc,
                    sleep_s,
                )
                time.sleep(sleep_s)

        assert last_exc is not None
        raise last_exc
