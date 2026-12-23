"""Tests for idempotent manifest loading, saving, and restatement detection."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

from flatfile_ingest.manifest import DatasetManifest, ManifestEntry
from flatfile_ingest.storage import LocalStorage


def test_manifest_roundtrip_and_restatement_detection(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    dataset = "us_stocks_sip/trades_v1"

    manifest = DatasetManifest.load(dataset, storage)
    d1 = dt.date(2026, 12, 19)

    assert manifest.needs_ingest(d1, source_etag="etag-v1", schema_version=1) == (True, "new")

    manifest.record(
        ManifestEntry(
            trading_date="2026-12-19",
            dataset=dataset,
            source_key="us_stocks_sip/trades_v1/2026/12/2026-12-19.csv.gz",
            source_etag="etag-v1",
            source_size_bytes=1234,
            source_last_modified="2026-12-20T16:00:00+00:00",
            bronze_uri="/tmp/bronze.csv.gz",
            silver_uri="/tmp/silver.parquet",
            silver_size_bytes=567,
            row_count=42,
            distinct_tickers=5,
            schema_version=1,
            ingested_at_utc="2026-12-20T17:30:00+00:00",
        )
    )
    manifest.save()

    reloaded = DatasetManifest.load(dataset, storage)
    assert reloaded.needs_ingest(d1, source_etag="etag-v1", schema_version=1) == (
        False,
        "up_to_date",
    )
    assert reloaded.needs_ingest(d1, source_etag="etag-v2", schema_version=1) == (
        True,
        "restated_etag",
    )
    assert reloaded.needs_ingest(d1, source_etag="etag-v1", schema_version=2) == (
        True,
        "schema_upgraded(1->2)",
    )
    assert reloaded.needs_ingest(d1, source_etag="etag-v1", schema_version=1, force=True) == (
        True,
        "forced",
    )
