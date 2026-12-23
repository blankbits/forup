"""Tests for per-day receipts, Parquet integrity verification, and legacy filtered upgrades."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import asdict
from pathlib import Path

from massive_ingest.manifest import DatasetManifest, ManifestEntry, receipt_relative_path
from massive_ingest.storage import LocalStorage


def _write_fake_parquet(
    storage: LocalStorage,
    rel_path: str,
    payload: bytes = b"PAR1dataPAR1",
) -> int:
    target = Path(storage.uri_for(rel_path))
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload)
    return len(payload)


def _sample_entry(
    dataset: str,
    trading_date: str = "2026-12-19",
    *,
    etag: str = "etag-v1",
    silver_size_bytes: int = 12,
    distinct_tickers: int = 10500,
    row_count: int = 42,
    full_market: bool = True,
) -> ManifestEntry:
    return ManifestEntry(
        trading_date=trading_date,
        dataset=dataset,
        source_key=f"{dataset}/{trading_date[:4]}/{trading_date[5:7]}/{trading_date}.csv.gz",
        source_etag=etag,
        source_size_bytes=1234,
        source_last_modified="2026-12-20T16:00:00+00:00",
        bronze_uri=None,
        silver_uri="/tmp/silver.parquet",
        silver_size_bytes=silver_size_bytes,
        row_count=row_count,
        distinct_tickers=distinct_tickers,
        schema_version=1,
        ingested_at_utc="2026-12-20T17:30:00+00:00",
        full_market=full_market,
    )


def test_per_day_receipt_roundtrip_and_invalidation(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    dataset = "us_stocks_sip/trades_v1"

    manifest = DatasetManifest.load(dataset, storage)
    d1 = dt.date(2026, 12, 19)

    assert manifest.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=1,
    ) == (True, "new")

    entry = _sample_entry(dataset)
    manifest.save_entry(entry)
    assert storage.exists(receipt_relative_path(dataset, d1))

    reloaded = DatasetManifest.load(dataset, storage)
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=1,
    ) == (False, "up_to_date")
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v2",
        schema_version=1,
    ) == (True, "restated_etag")
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=2,
    ) == (True, "schema_upgraded(1->2)")
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=1,
        force=True,
    ) == (True, "forced")


def test_check_existing_verifies_parquet_integrity(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    dataset = "us_stocks_sip/quotes_v1"
    d1 = dt.date(2026, 12, 22)
    rel = f"silver/{dataset}/year=2026/month=12/date=2026-12-22/data.parquet"

    m = DatasetManifest.load(dataset, storage)
    m.save_entry(
        _sample_entry(
            dataset,
            "2026-12-22",
            etag="q-v1",
            silver_size_bytes=12,
        )
    )

    # Missing actual Parquet file triggers re-ingest even though receipt exists.
    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes={},
    ) == (True, "missing_silver")

    # Corrupt Parquet file triggers re-ingest.
    corrupt_size = _write_fake_parquet(storage, rel, b"NOT_PARQUET!")
    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes={rel: corrupt_size},
    ) == (True, "corrupt_parquet")

    # Size mismatch triggers re-ingest.
    actual_size = _write_fake_parquet(storage, rel, b"PAR1validdataPAR1")
    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes={rel: actual_size},
    ) == (True, "size_mismatch")

    # Update receipt to match valid Parquet size.
    m.save_entry(
        _sample_entry(
            dataset,
            "2026-12-22",
            etag="q-v1",
            silver_size_bytes=actual_size,
        )
    )
    sizes = {rel: actual_size}

    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes=sizes,
    ) == (False, "up_to_date")


def test_legacy_filtered_receipt_triggers_upgrade_to_full_market(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    dataset = "us_stocks_sip/trades_v1"
    d1 = dt.date(2026, 12, 22)
    rel = f"silver/{dataset}/year=2026/month=12/date=2026-12-22/data.parquet"
    actual_size = _write_fake_parquet(storage, rel, b"PAR1validdataPAR1")

    legacy_v2_receipt = {
        "format_version": 2,
        "trading_date": "2026-12-22",
        "dataset": dataset,
        "source_key": f"{dataset}/2026/12/2026-12-22.csv.gz",
        "source_etag": "t-v1",
        "source_size_bytes": 1234,
        "source_last_modified": "2026-12-23T01:00:00+00:00",
        "bronze_uri": None,
        "silver_uri": storage.uri_for(rel),
        "silver_size_bytes": actual_size,
        "row_count": 5000,
        "distinct_tickers": 503,
        "schema_version": 1,
        "ingested_at_utc": "2026-12-23T02:00:00+00:00",
        "universes": ["SP500"],
        "universe_hash": "hash-sp500-v1",
        "covered_symbols": ["AAPL", "MSFT"],
    }
    storage.write_text(receipt_relative_path(dataset, d1), json.dumps(legacy_v2_receipt))

    m = DatasetManifest.load(dataset, storage)
    assert m.fingerprints["2026-12-22"].full_market is False
    assert m.check_existing(
        d1,
        source_etag="t-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes={rel: actual_size},
    ) == (True, "legacy_filtered")


def test_legacy_manifest_compatibility_and_fast_blob_metadata(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    dataset = "us_stocks_sip/day_aggs_v1"

    legacy_entry = asdict(_sample_entry(dataset, "2026-12-18", etag="legacy-v1"))
    legacy_payload = {
        "format_version": 1,
        "dataset": dataset,
        "entries": {"2026-12-18": legacy_entry},
    }
    storage.write_text(f"_meta/{dataset}/manifest.json", json.dumps(legacy_payload))

    m = DatasetManifest.load(dataset, storage)
    assert "2026-12-18" in m.fingerprints
    assert m.needs_ingest(dt.date(2026, 12, 18), source_etag="legacy-v1", schema_version=1) == (
        False,
        "up_to_date",
    )
    m.save_entry(_sample_entry(dataset, "2026-12-19", etag="day-v1"))

    reloaded = DatasetManifest.load(dataset, storage)
    assert sorted(reloaded.fingerprints) == ["2026-12-18", "2026-12-19"]


class _MetadataOnlyStorage(LocalStorage):
    """Simulates GCS fast path where blob metadata satisfies load() without reading JSON."""

    def __init__(self, root_dir: Path, meta_map: dict[str, dict[str, str]]) -> None:
        super().__init__(root_dir)
        self._meta_map = meta_map
        self.read_calls: list[str] = []

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]:
        return {k: v for k, v in self._meta_map.items() if k.startswith(relative_prefix)}

    def read_text(self, relative_path: str) -> str | None:
        self.read_calls.append(relative_path)
        return super().read_text(relative_path)


def test_load_uses_blob_metadata_fast_path(tmp_path: Path) -> None:
    dataset = "us_stocks_sip/trades_v1"
    entry = _sample_entry(dataset, "2026-12-21", etag="fast-etag")
    rel = receipt_relative_path(dataset, "2026-12-21")
    storage = _MetadataOnlyStorage(tmp_path, {rel: entry.to_blob_metadata()})

    loaded = DatasetManifest.load(dataset, storage)
    assert loaded.needs_ingest(
        dt.date(2026, 12, 21),
        source_etag="fast-etag",
        schema_version=1,
    ) == (False, "up_to_date")
    assert storage.read_calls == [f"_meta/{dataset}/manifest.json"]
