"""Daily sync and historical backfill orchestrator.

Flow per trading day file:
1. List Massive S3 prefix for the date window (skips weekends/holidays naturally).
2. Check per-dataset manifest (skip if ETag and schema_version match).
3. Download `.csv.gz` to local scratch with retries.
4. Optionally archive raw `.csv.gz` to Bronze storage.
5. Convert out-of-core via DuckDB to sorted ZSTD Parquet.
6. Upload Parquet to Silver Hive-partitioned storage.
7. Checkpoint manifest immediately and clean up scratch files.
"""

from __future__ import annotations

import datetime as dt
import logging
import shutil
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from zoneinfo import ZoneInfo

from flatfile_ingest.config import PipelineConfig
from flatfile_ingest.convert import convert_csv_gz_to_parquet
from flatfile_ingest.datasets import DatasetSpec, get_dataset_spec
from flatfile_ingest.manifest import DatasetManifest, ManifestEntry
from flatfile_ingest.massive_s3 import MassiveSource, RemoteFlatFile
from flatfile_ingest.storage import StorageBackend

logger = logging.getLogger(__name__)
MARKET_TZ = ZoneInfo("America/New_York")


@dataclass
class SyncSummary:
    datasets: list[str]
    start_date: dt.date
    end_date: dt.date
    discovered: int = 0
    ingested: int = 0
    skipped: int = 0
    failed: int = 0
    total_rows: int = 0
    total_silver_bytes: int = 0
    failures: list[str] = field(default_factory=list)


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
    """Coordinates Massive flat-file ingestion into Bronze + Silver storage."""

    def __init__(
        self,
        config: PipelineConfig,
        source: MassiveSource,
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
            force=force,
            dry_run=dry_run,
        )

    def sync_range(
        self,
        start_date: dt.date,
        end_date: dt.date,
        *,
        datasets: list[str] | None = None,
        force: bool = False,
        dry_run: bool = False,
    ) -> SyncSummary:
        """Ingest all published files for configured datasets across `[start_date, end_date]`."""
        target_datasets = datasets or self._config.sync.datasets
        summary = SyncSummary(
            datasets=list(target_datasets),
            start_date=start_date,
            end_date=end_date,
        )

        for dataset_name in target_datasets:
            spec = get_dataset_spec(dataset_name)
            manifest = DatasetManifest.load(spec.prefix, self._storage)

            logger.info(
                "Listing Massive files | dataset=%s start=%s end=%s",
                spec.prefix,
                start_date,
                end_date,
            )
            remote_files = self._source.list_files(spec.prefix, start_date, end_date)
            summary.discovered += len(remote_files)

            for remote in remote_files:
                should_ingest, reason = manifest.needs_ingest(
                    trading_date=remote.trading_date,
                    source_etag=remote.etag,
                    schema_version=spec.schema_version,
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

                if dry_run:
                    logger.info(
                        "[DRY RUN] Would ingest | dataset=%s date=%s reason=%s size=%d",
                        spec.prefix,
                        remote.trading_date,
                        reason,
                        remote.size_bytes,
                    )
                    summary.ingested += 1
                    continue

                try:
                    entry = self._ingest_single_file(remote, spec, reason)
                except Exception as exc:  # noqa: BLE001
                    msg = f"{spec.prefix} {remote.trading_date}: {exc}"
                    logger.exception("Failed ingesting %s", msg)
                    summary.failed += 1
                    summary.failures.append(msg)
                    continue

                manifest.record(entry)
                manifest.save()
                summary.ingested += 1
                summary.total_rows += entry.row_count
                summary.total_silver_bytes += entry.silver_size_bytes

        return summary

    def _ingest_single_file(
        self,
        remote: RemoteFlatFile,
        spec: DatasetSpec,
        reason: str,
    ) -> ManifestEntry:
        """Download, optionally archive Bronze, convert to Silver Parquet, and upload."""
        logger.info(
            "Ingesting file | dataset=%s date=%s reason=%s remote_bytes=%d",
            spec.prefix,
            remote.trading_date,
            reason,
            remote.size_bytes,
        )
        base_scratch = self._config.storage.scratch_dir
        if base_scratch:
            Path(base_scratch).mkdir(parents=True, exist_ok=True)
        work_dir = Path(tempfile.mkdtemp(prefix="forup_", dir=base_scratch))

        try:
            local_csv_gz = work_dir / f"{remote.trading_date:%Y-%m-%d}.csv.gz"
            local_parquet = work_dir / "data.parquet"
            duckdb_tmp = work_dir / "duckdb_tmp"

            self._download_with_retries(remote.key, local_csv_gz)

            bronze_uri: str | None = None
            if self._config.storage.keep_bronze:
                bronze_rel = bronze_relative_path(spec.prefix, remote.trading_date)
                bronze_uri = self._storage.upload_file(local_csv_gz, bronze_rel)
                logger.info("Uploaded Bronze raw archive | uri=%s", bronze_uri)

            t0 = time.monotonic()
            stats = convert_csv_gz_to_parquet(
                csv_gz_path=local_csv_gz,
                parquet_path=local_parquet,
                spec=spec,
                parquet_config=self._config.parquet,
                temp_dir=duckdb_tmp,
            )
            elapsed = time.monotonic() - t0
            logger.info(
                "Converted to Silver Parquet | dataset=%s date=%s rows=%d tickers=%s "
                "parquet_bytes=%d elapsed=%.1fs",
                spec.prefix,
                remote.trading_date,
                stats.row_count,
                stats.distinct_tickers,
                stats.parquet_size_bytes,
                elapsed,
            )

            silver_rel = silver_relative_path(spec.prefix, remote.trading_date)
            silver_uri = self._storage.upload_file(local_parquet, silver_rel)
            logger.info("Uploaded Silver Parquet | uri=%s", silver_uri)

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
