"""Tests for per-day receipts, Parquet integrity verification, and superset/union checks."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import asdict
from pathlib import Path

from massive_ingest.manifest import DatasetManifest, ManifestEntry, receipt_relative_path
from massive_ingest.storage import LocalStorage
from massive_ingest.universe import ResolvedUniverse, compute_universe_hash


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
    universe_hash: str = "hash-sp500-v1",
    silver_size_bytes: int = 12,
    covered_symbols: tuple[str, ...] = ("AAPL", "MSFT", "NVDA"),
    universes: tuple[str, ...] = ("SP500",),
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
        row_count=42,
        distinct_tickers=len(covered_symbols),
        schema_version=1,
        ingested_at_utc="2026-12-20T17:30:00+00:00",
        universes=universes,
        universe_hash=universe_hash,
        expected_tickers=len(covered_symbols),
        missing_tickers=(),
        universe_carried_forward=False,
        covered_symbols=covered_symbols,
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
        universe_hash="hash-sp500-v1",
    ) == (True, "new")

    entry = _sample_entry(dataset)
    manifest.save_entry(entry)
    assert storage.exists(receipt_relative_path(dataset, d1))

    reloaded = DatasetManifest.load(dataset, storage)
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=1,
        universe_hash="hash-sp500-v1",
    ) == (False, "up_to_date")
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v2",
        schema_version=1,
        universe_hash="hash-sp500-v1",
    ) == (True, "restated_etag")
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=1,
        universe_hash="hash-sp500-v2",
    ) == (True, "universe_changed")
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=2,
        universe_hash="hash-sp500-v1",
    ) == (True, "schema_upgraded(1->2)")
    assert reloaded.needs_ingest(
        d1,
        source_etag="etag-v1",
        schema_version=1,
        universe_hash="hash-sp500-v1",
        force=True,
    ) == (True, "forced")


def test_check_existing_verifies_parquet_and_handles_superset_and_union(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    dataset = "us_stocks_sip/quotes_v1"
    d1 = dt.date(2026, 12, 22)
    rel = f"silver/{dataset}/year=2026/month=12/date=2026-12-22/data.parquet"

    covered = ("AAPL", "MSFT", "NVDA")
    u_hash = compute_universe_hash(("SP500",), covered)
    m = DatasetManifest.load(dataset, storage)
    m.save_entry(
        _sample_entry(
            dataset,
            "2026-12-22",
            etag="q-v1",
            universe_hash=u_hash,
            silver_size_bytes=12,
            covered_symbols=covered,
        )
    )

    # Missing actual Parquet file triggers re-ingest even though receipt exists.
    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes={},
    ) == (True, "missing_silver", None)

    # Corrupt Parquet file triggers re-ingest.
    corrupt_size = _write_fake_parquet(storage, rel, b"NOT_PARQUET!")
    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes={rel: corrupt_size},
    ) == (True, "corrupt_parquet", None)

    # Size mismatch triggers re-ingest.
    actual_size = _write_fake_parquet(storage, rel, b"PAR1validdataPAR1")
    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes={rel: actual_size},
    ) == (True, "size_mismatch", None)

    # Update receipt to match valid Parquet size.
    m.save_entry(
        _sample_entry(
            dataset,
            "2026-12-22",
            etag="q-v1",
            universe_hash=u_hash,
            silver_size_bytes=actual_size,
            covered_symbols=covered,
        )
    )
    sizes = {rel: actual_size}

    # Subset request (AAPL, MSFT) is skipped cleanly without overwriting!
    subset_u = ResolvedUniverse(
        universes=(),
        symbols=("AAPL", "MSFT"),
        universe_hash=compute_universe_hash((), ("AAPL", "MSFT")),
        explicit_symbols=("AAPL", "MSFT"),
    )
    assert m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes=sizes,
        target_universe=subset_u,
    ) == (False, "already_covered", None)

    # Expanding request (AAPL, TSLA) returns union of existing + new symbols!
    expand_u = ResolvedUniverse(
        universes=(),
        symbols=("AAPL", "TSLA"),
        universe_hash=compute_universe_hash((), ("AAPL", "TSLA")),
        explicit_symbols=("AAPL", "TSLA"),
    )
    should, reason, merged = m.check_existing(
        d1,
        source_etag="q-v1",
        schema_version=1,
        silver_rel_path=rel,
        silver_sizes=sizes,
        target_universe=expand_u,
    )
    assert (should, reason) == (True, "expanding_symbols")
    assert merged == ("AAPL", "MSFT", "NVDA", "TSLA")


def test_legacy_manifest_compatibility_and_fast_blob_metadata(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    dataset = "us_stocks_sip/day_aggs_v1"

    legacy_entry = asdict(_sample_entry(dataset, "2026-12-18", etag="legacy-v1", universe_hash=""))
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
    m.save_entry(_sample_entry(dataset, "2026-12-19", etag="day-v1", universe_hash="u1"))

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
    entry = _sample_entry(dataset, "2026-12-21", etag="fast-etag", universe_hash="fast-hash")
    rel = receipt_relative_path(dataset, "2026-12-21")
    storage = _MetadataOnlyStorage(tmp_path, {rel: entry.to_blob_metadata()})

    loaded = DatasetManifest.load(dataset, storage)
    assert loaded.needs_ingest(
        dt.date(2026, 12, 21),
        source_etag="fast-etag",
        schema_version=1,
        universe_hash="fast-hash",
    ) == (False, "up_to_date")
    assert rel not in storage.read_calls
