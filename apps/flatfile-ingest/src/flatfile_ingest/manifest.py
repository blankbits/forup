"""Idempotent per-dataset ingestion manifest.

Tracks every ingested trading day along with Massive's source ETag, schema
version, Bronze/Silver URIs, row count, and output file size. This enables:
- Safe daily re-runs that skip already-ingested trading days.
- Automatic re-ingestion if Massive restates a historical file (ETag changes).
- Automatic re-conversion if a dataset's `schema_version` is bumped.
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import asdict, dataclass

from flatfile_ingest.storage import StorageBackend

MANIFEST_FORMAT_VERSION = 1


@dataclass(frozen=True)
class ManifestEntry:
    trading_date: str
    dataset: str
    source_key: str
    source_etag: str
    source_size_bytes: int
    source_last_modified: str
    bronze_uri: str | None
    silver_uri: str
    silver_size_bytes: int
    row_count: int
    distinct_tickers: int | None
    schema_version: int
    ingested_at_utc: str

    @classmethod
    def from_dict(cls, data: dict) -> ManifestEntry:
        return cls(
            trading_date=str(data["trading_date"]),
            dataset=str(data["dataset"]),
            source_key=str(data["source_key"]),
            source_etag=str(data["source_etag"]),
            source_size_bytes=int(data["source_size_bytes"]),
            source_last_modified=str(data.get("source_last_modified", "")),
            bronze_uri=data.get("bronze_uri"),
            silver_uri=str(data["silver_uri"]),
            silver_size_bytes=int(data["silver_size_bytes"]),
            row_count=int(data["row_count"]),
            distinct_tickers=(
                int(data["distinct_tickers"])
                if data.get("distinct_tickers") is not None
                else None
            ),
            schema_version=int(data.get("schema_version", 1)),
            ingested_at_utc=str(data["ingested_at_utc"]),
        )


class DatasetManifest:
    """In-memory view of `_meta/{dataset}/manifest.json` backed by StorageBackend."""

    def __init__(
        self,
        dataset: str,
        storage: StorageBackend,
        entries: dict[str, ManifestEntry] | None = None,
    ) -> None:
        self.dataset = dataset.strip("/")
        self._storage = storage
        self.entries: dict[str, ManifestEntry] = entries or {}

    @property
    def relative_path(self) -> str:
        return f"_meta/{self.dataset}/manifest.json"

    @classmethod
    def load(cls, dataset: str, storage: StorageBackend) -> DatasetManifest:
        manifest = cls(dataset=dataset, storage=storage)
        raw_text = storage.read_text(manifest.relative_path)
        if not raw_text:
            return manifest
        payload = json.loads(raw_text)
        raw_entries = payload.get("entries", {})
        manifest.entries = {
            date_str: ManifestEntry.from_dict(entry_dict)
            for date_str, entry_dict in raw_entries.items()
        }
        return manifest

    def needs_ingest(
        self,
        trading_date: dt.date,
        source_etag: str,
        schema_version: int,
        force: bool = False,
    ) -> tuple[bool, str]:
        """Return `(should_ingest, reason)` for a candidate remote flat file."""
        if force:
            return True, "forced"
        existing = self.entries.get(trading_date.isoformat())
        if existing is None:
            return True, "new"
        if existing.schema_version != schema_version:
            return True, f"schema_upgraded({existing.schema_version}->{schema_version})"
        if source_etag and existing.source_etag != source_etag:
            return True, "restated_etag"
        return False, "up_to_date"

    def record(self, entry: ManifestEntry) -> None:
        self.entries[entry.trading_date] = entry

    def save(self) -> str:
        payload = {
            "format_version": MANIFEST_FORMAT_VERSION,
            "dataset": self.dataset,
            "updated_at_utc": dt.datetime.now(dt.UTC).isoformat(),
            "entries": {
                date_str: asdict(self.entries[date_str])
                for date_str in sorted(self.entries)
            },
        }
        return self._storage.write_text(
            self.relative_path,
            json.dumps(payload, indent=2, sort_keys=False) + "\n",
        )
