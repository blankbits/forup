"""Concurrency-safe per-day ingestion receipts, integrity checks, and legacy manifest reader.

Stores one immutable JSON receipt per ingested `(dataset, trading_date)` at:
    _meta/{dataset}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json

On GCS, compact fingerprint fields are also attached as object custom metadata so
`DatasetManifest.load()` can plan thousands of pending days in a handful of
`list_blobs` calls without downloading individual JSON receipts.

Also reads legacy single-file `_meta/{dataset}/manifest.json` entries for
backward compatibility when upgrading existing lakes.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from dataclasses import dataclass

from massive_ingest.storage import StorageBackend
from massive_ingest.universe import ResolvedUniverse, UniverseCatalog

MANIFEST_FORMAT_VERSION = 2


def receipt_relative_path(dataset: str, trading_date: dt.date | str) -> str:
    clean = dataset.strip("/")
    day = trading_date if isinstance(trading_date, dt.date) else dt.date.fromisoformat(trading_date)
    return f"_meta/{clean}/days/{day:%Y}/{day:%m}/{day:%Y-%m-%d}.json"


def _parse_int_or_none(value: object) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def _parse_str_tuple(value: object) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        return tuple(item.strip() for item in value.split(",") if item.strip())
    if isinstance(value, (list, tuple)):
        return tuple(str(item).strip() for item in value if str(item).strip())
    return ()


@dataclass(frozen=True)
class ManifestFingerprint:
    """Compact metadata fingerprint used for fast pending-work planning."""

    trading_date: str
    source_etag: str
    schema_version: int
    universe_hash: str = ""
    universes: tuple[str, ...] = ()
    row_count: int = 0
    silver_size_bytes: int = 0
    distinct_tickers: int | None = None
    expected_tickers: int | None = None
    ingested_at_utc: str = ""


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
    universes: tuple[str, ...] = ()
    universe_hash: str = ""
    expected_tickers: int | None = None
    missing_tickers: tuple[str, ...] = ()
    universe_carried_forward: bool = False
    explicit_symbols: tuple[str, ...] = ()
    covered_symbols: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {
            "format_version": MANIFEST_FORMAT_VERSION,
            "trading_date": self.trading_date,
            "dataset": self.dataset,
            "source_key": self.source_key,
            "source_etag": self.source_etag,
            "source_size_bytes": self.source_size_bytes,
            "source_last_modified": self.source_last_modified,
            "bronze_uri": self.bronze_uri,
            "silver_uri": self.silver_uri,
            "silver_size_bytes": self.silver_size_bytes,
            "row_count": self.row_count,
            "distinct_tickers": self.distinct_tickers,
            "schema_version": self.schema_version,
            "ingested_at_utc": self.ingested_at_utc,
            "universes": list(self.universes),
            "universe_hash": self.universe_hash,
            "expected_tickers": self.expected_tickers,
            "missing_tickers": list(self.missing_tickers),
            "universe_carried_forward": self.universe_carried_forward,
            "explicit_symbols": list(self.explicit_symbols),
            "covered_symbols": list(self.covered_symbols),
        }

    def to_blob_metadata(self) -> dict[str, str]:
        meta = {
            "trading_date": self.trading_date,
            "source_etag": self.source_etag,
            "schema_version": str(self.schema_version),
            "universe_hash": self.universe_hash,
            "universes": ",".join(self.universes),
            "row_count": str(self.row_count),
            "silver_size_bytes": str(self.silver_size_bytes),
            "ingested_at_utc": self.ingested_at_utc,
        }
        if self.distinct_tickers is not None:
            meta["distinct_tickers"] = str(self.distinct_tickers)
        if self.expected_tickers is not None:
            meta["expected_tickers"] = str(self.expected_tickers)
        return meta

    def to_fingerprint(self) -> ManifestFingerprint:
        return ManifestFingerprint(
            trading_date=self.trading_date,
            source_etag=self.source_etag,
            schema_version=self.schema_version,
            universe_hash=self.universe_hash,
            universes=self.universes,
            row_count=self.row_count,
            silver_size_bytes=self.silver_size_bytes,
            distinct_tickers=self.distinct_tickers,
            expected_tickers=self.expected_tickers,
            ingested_at_utc=self.ingested_at_utc,
        )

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
            distinct_tickers=_parse_int_or_none(data.get("distinct_tickers")),
            schema_version=int(data.get("schema_version", 1)),
            ingested_at_utc=str(data["ingested_at_utc"]),
            universes=_parse_str_tuple(data.get("universes")),
            universe_hash=str(data.get("universe_hash", "")),
            expected_tickers=_parse_int_or_none(data.get("expected_tickers")),
            missing_tickers=_parse_str_tuple(data.get("missing_tickers")),
            universe_carried_forward=bool(data.get("universe_carried_forward", False)),
            explicit_symbols=_parse_str_tuple(data.get("explicit_symbols")),
            covered_symbols=_parse_str_tuple(data.get("covered_symbols")),
        )


def _fingerprint_from_blob_metadata(meta: dict[str, str]) -> ManifestFingerprint | None:
    trading_date = meta.get("trading_date", "").strip()
    if not trading_date or "source_etag" not in meta or "schema_version" not in meta:
        return None
    return ManifestFingerprint(
        trading_date=trading_date,
        source_etag=str(meta["source_etag"]),
        schema_version=int(meta["schema_version"]),
        universe_hash=str(meta.get("universe_hash", "")),
        universes=_parse_str_tuple(meta.get("universes")),
        row_count=int(meta.get("row_count", 0) or 0),
        silver_size_bytes=int(meta.get("silver_size_bytes", 0) or 0),
        distinct_tickers=_parse_int_or_none(meta.get("distinct_tickers")),
        expected_tickers=_parse_int_or_none(meta.get("expected_tickers")),
        ingested_at_utc=str(meta.get("ingested_at_utc", "")),
    )


class DatasetManifest:
    """In-memory view of `_meta/{dataset}/days/...` receipts backed by StorageBackend."""

    def __init__(
        self,
        dataset: str,
        storage: StorageBackend,
        entries: dict[str, ManifestEntry] | None = None,
        fingerprints: dict[str, ManifestFingerprint] | None = None,
    ) -> None:
        self.dataset = dataset.strip("/")
        self._storage = storage
        self.entries: dict[str, ManifestEntry] = entries or {}
        self.fingerprints: dict[str, ManifestFingerprint] = fingerprints or {
            date_str: entry.to_fingerprint() for date_str, entry in self.entries.items()
        }

    @property
    def legacy_relative_path(self) -> str:
        return f"_meta/{self.dataset}/manifest.json"

    @property
    def relative_path(self) -> str:
        return self.legacy_relative_path

    @property
    def days_prefix(self) -> str:
        return f"_meta/{self.dataset}/days/"

    @classmethod
    def load(cls, dataset: str, storage: StorageBackend) -> DatasetManifest:
        manifest = cls(dataset=dataset, storage=storage)

        # 1. Fast scan of per-day receipt objects.
        listed = storage.list_metadata(manifest.days_prefix)
        for rel_path, blob_meta in listed.items():
            if not rel_path.endswith(".json"):
                continue
            fp = _fingerprint_from_blob_metadata(blob_meta)
            if fp is not None:
                manifest.fingerprints[fp.trading_date] = fp
                continue
            raw_text = storage.read_text(rel_path)
            if not raw_text:
                continue
            payload = json.loads(raw_text)
            entry = ManifestEntry.from_dict(payload)
            manifest.entries[entry.trading_date] = entry
            manifest.fingerprints[entry.trading_date] = entry.to_fingerprint()

        # 2. Merge legacy single-file manifest entries not already superseded by per-day receipts.
        legacy_raw = storage.read_text(manifest.legacy_relative_path)
        if legacy_raw:
            payload = json.loads(legacy_raw)
            for date_str, entry_dict in (payload.get("entries", {}) or {}).items():
                if date_str in manifest.fingerprints:
                    continue
                entry = ManifestEntry.from_dict(entry_dict)
                manifest.entries[date_str] = entry
                manifest.fingerprints[date_str] = entry.to_fingerprint()

        return manifest

    def read_entry(self, trading_date: dt.date | str) -> ManifestEntry | None:
        """Load the full `ManifestEntry` JSON for `trading_date`, caching it in memory."""
        date_str = trading_date.isoformat() if isinstance(trading_date, dt.date) else trading_date
        if date_str in self.entries:
            return self.entries[date_str]
        raw_text = self._storage.read_text(receipt_relative_path(self.dataset, date_str))
        if not raw_text:
            return None
        entry = ManifestEntry.from_dict(json.loads(raw_text))
        self.entries[date_str] = entry
        self.fingerprints[date_str] = entry.to_fingerprint()
        return entry

    def _existing_symbols_for_entry(
        self,
        trading_date: dt.date,
        entry: ManifestEntry | None,
        catalog: UniverseCatalog | None,
        catalog_loader: Callable[[], UniverseCatalog] | None = None,
    ) -> set[str] | None:
        if entry is None:
            return None
        if entry.covered_symbols:
            return set(entry.covered_symbols)
        result: set[str] = set(entry.explicit_symbols)
        if entry.universes:
            active_catalog = catalog
            if active_catalog is None and catalog_loader is not None:
                try:
                    active_catalog = catalog_loader()
                except Exception:  # noqa: BLE001
                    return None
            if active_catalog is not None:
                try:
                    resolved = active_catalog.resolve(
                        trading_date,
                        entry.universes,
                        carry_forward_latest=True,
                    )
                    result.update(resolved.symbols)
                except Exception:  # noqa: BLE001
                    return None
        if not result and entry.universes:
            return None
        return result

    def check_existing(
        self,
        trading_date: dt.date,
        source_etag: str,
        schema_version: int,
        *,
        silver_rel_path: str,
        silver_sizes: dict[str, int] | None = None,
        target_universe: ResolvedUniverse | None = None,
        catalog: UniverseCatalog | None = None,
        catalog_loader: Callable[[], UniverseCatalog] | None = None,
        force: bool = False,
    ) -> tuple[bool, str, tuple[str, ...] | None]:
        """Verify receipt + actual Silver object integrity and avoid clobbering symbols.

        Returns `(should_ingest, reason, merged_symbols)` where `merged_symbols` is set
        when expanding an existing filtered day so previously ingested symbols are kept.
        """
        if force:
            return True, "forced", None

        existing = self.fingerprints.get(trading_date.isoformat())
        if existing is None:
            return True, "new", None

        # Verify actual Silver Parquet object on storage (borrowed from reup).
        if silver_sizes is not None:
            actual_size = silver_sizes.get(silver_rel_path)
            if actual_size is None:
                return True, "missing_silver", None
            if actual_size <= 0:
                return True, "empty_silver", None
            if existing.silver_size_bytes > 0 and actual_size != existing.silver_size_bytes:
                return True, "size_mismatch", None
            if not self._storage.root_uri.startswith("gs://"):
                ok, v_reason = self._storage.verify_parquet_file(
                    silver_rel_path,
                    expected_size=existing.silver_size_bytes or None,
                )
                if not ok:
                    return True, v_reason, None
        else:
            ok, v_reason = self._storage.verify_parquet_file(
                silver_rel_path,
                expected_size=existing.silver_size_bytes or None,
            )
            if not ok:
                return True, v_reason, None

        if existing.row_count == 0 and (existing.expected_tickers or 0) > 0:
            return True, "empty_rows", None
        if existing.schema_version != schema_version:
            return True, f"schema_upgraded({existing.schema_version}->{schema_version})", None
        if source_etag and existing.source_etag != source_etag:
            return True, "restated_etag", None

        # Target is unfiltered full market.
        if target_universe is None:
            if existing.universe_hash == "" and not existing.universes:
                return False, "up_to_date", None
            return True, "expanding_to_all", None

        # Target is filtered: fast hash match.
        if existing.universe_hash == target_universe.universe_hash:
            return False, "up_to_date", None

        # Existing file is unfiltered full market -> covers any requested symbols!
        if existing.universe_hash == "" and not existing.universes:
            return False, "already_covered_all", None

        # Check superset coverage or union-expand so existing symbols are never lost.
        entry = self.read_entry(trading_date)
        existing_symbols = self._existing_symbols_for_entry(
            trading_date,
            entry,
            catalog,
            catalog_loader=catalog_loader,
        )
        target_set = set(target_universe.symbols)
        if existing_symbols is not None:
            if target_set.issubset(existing_symbols):
                return False, "already_covered", None
            merged = tuple(sorted(existing_symbols | target_set))
            return True, "expanding_symbols", merged

        return True, "universe_changed", None

    def needs_ingest(
        self,
        trading_date: dt.date,
        source_etag: str,
        schema_version: int,
        *,
        universe_hash: str = "",
        force: bool = False,
    ) -> tuple[bool, str]:
        """Return `(should_ingest, reason)` for a candidate remote flat file."""
        if force:
            return True, "forced"
        existing = self.fingerprints.get(trading_date.isoformat())
        if existing is None:
            return True, "new"
        if existing.schema_version != schema_version:
            return True, f"schema_upgraded({existing.schema_version}->{schema_version})"
        if existing.universe_hash != universe_hash:
            return True, "universe_changed"
        if source_etag and existing.source_etag != source_etag:
            return True, "restated_etag"
        return False, "up_to_date"

    def record(self, entry: ManifestEntry) -> None:
        self.entries[entry.trading_date] = entry
        self.fingerprints[entry.trading_date] = entry.to_fingerprint()

    def save_entry(self, entry: ManifestEntry) -> str:
        """Atomically persist a single per-day receipt (safe across parallel shards/workers)."""
        self.record(entry)
        rel_path = receipt_relative_path(self.dataset, entry.trading_date)
        return self._storage.write_text(
            rel_path,
            json.dumps(entry.to_dict(), indent=2, sort_keys=False) + "\n",
            metadata=entry.to_blob_metadata(),
        )

    def save(self) -> list[str]:
        """Persist per-day receipts for all full `ManifestEntry` records held in memory."""
        written: list[str] = []
        for date_str in sorted(self.entries):
            written.append(self.save_entry(self.entries[date_str]))
        return written
