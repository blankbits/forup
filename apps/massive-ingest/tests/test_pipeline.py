"""End-to-end tests for full-market daily sync, sharded backfill, query joins, and CLI."""

from __future__ import annotations

import datetime as dt
import gzip
import json
from pathlib import Path

import duckdb
from forup_lake.storage import LocalStorage

from massive_ingest.cli import build_parser
from massive_ingest.config import (
    ParquetConfig,
    PipelineConfig,
    StorageConfig,
    SyncConfig,
)
from massive_ingest.massive_s3 import RemoteFlatFile, iter_year_months, parse_date_from_key
from massive_ingest.pipeline import IngestionPipeline, bronze_relative_path, silver_relative_path
from massive_ingest.query import (
    asof_join_trades_to_quotes,
    connect_research,
    query_ticker_ticks,
    query_universe_ticks,
)


def write_test_refdata(refdata_dir: Path) -> Path:
    """Create a minimal refdata Parquet + manifest layout with SP500 and NDX."""
    silver_dir = refdata_dir / "silver"
    meta_dir = refdata_dir / "_meta"
    silver_dir.mkdir(parents=True, exist_ok=True)
    meta_dir.mkdir(parents=True, exist_ok=True)

    parquet_path = silver_dir / "universe_memberships.parquet"
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            """
            CREATE TABLE universe_memberships (
                universe_id VARCHAR NOT NULL,
                ticker VARCHAR NOT NULL,
                valid_from DATE NOT NULL,
                valid_to DATE,
                name VARCHAR NOT NULL,
                composite_figi VARCHAR,
                share_class_figi VARCHAR,
                cik VARCHAR
            )
            """
        )
        rows = [
            ("SP500", "AAPL", dt.date(2026, 12, 1), None, "Apple Inc.", None, None, None),
            (
                "SP500",
                "OLD",
                dt.date(2026, 12, 1),
                dt.date(2026, 12, 21),
                "Old Co",
                None,
                None,
                None,
            ),
            ("SP500", "NEW", dt.date(2026, 12, 21), None, "New Co", None, None, None),
            ("NDX", "AAPL", dt.date(2026, 12, 1), None, "Apple Inc.", None, None, None),
            ("NDX", "QQQX", dt.date(2026, 12, 1), None, "QQQX Corp", None, None, None),
        ]
        con.executemany("INSERT INTO universe_memberships VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(
            f"COPY universe_memberships TO '{parquet_path}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    finally:
        con.close()

    manifest = {
        "format_version": 2,
        "schema_version": 1,
        "tables": {"universe_memberships": "silver/universe_memberships.parquet"},
        "universes": {
            "SP500": {"coverage_start": "2026-12-01", "coverage_end": "2026-12-22"},
            "NDX": {"coverage_start": "2026-12-01", "coverage_end": "2026-12-22"},
        },
    }
    (meta_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return refdata_dir


class FakeMassiveSource:
    """In-memory fake of Massive's S3 Flat Files bucket for deterministic tests."""

    def __init__(self) -> None:
        self._objects: dict[str, tuple[RemoteFlatFile, bytes]] = {}

    def put_csv(
        self,
        dataset: str,
        trading_date: dt.date,
        csv_text: str,
        etag: str,
    ) -> None:
        key = f"{dataset}/{trading_date:%Y}/{trading_date:%m}/{trading_date:%Y-%m-%d}.csv.gz"
        gz_bytes = gzip.compress(csv_text.encode("utf-8"))
        meta = RemoteFlatFile(
            dataset=dataset,
            trading_date=trading_date,
            key=key,
            etag=etag,
            size_bytes=len(gz_bytes),
            last_modified="2026-12-22T16:00:00+00:00",
        )
        self._objects[key] = (meta, gz_bytes)

    def list_files(
        self,
        dataset: str,
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[RemoteFlatFile]:
        prefix = dataset.strip("/")
        results = [
            meta
            for meta, _ in self._objects.values()
            if meta.dataset == prefix and start_date <= meta.trading_date <= end_date
        ]
        results.sort(key=lambda item: item.trading_date)
        return results

    def download_file(self, key: str, destination: Path) -> None:
        _, gz_bytes = self._objects[key]
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(gz_bytes)


def test_date_helpers() -> None:
    assert iter_year_months(dt.date(2025, 11, 28), dt.date(2026, 2, 2)) == [
        (2025, 11),
        (2025, 12),
        (2026, 1),
        (2026, 2),
    ]
    assert parse_date_from_key("us_stocks_sip/trades_v1/2026/12/2026-12-21.csv.gz") == dt.date(
        2026, 12, 21
    )
    assert parse_date_from_key("us_stocks_sip/trades_v1/README.txt") is None


def test_daily_sync_idempotency_restatement_and_asof_query(tmp_path: Path) -> None:
    trades_ds = "us_stocks_sip/trades_v1"
    quotes_ds = "us_stocks_sip/quotes_v1"
    d1 = dt.date(2026, 12, 18)
    d2 = dt.date(2026, 12, 21)

    source = FakeMassiveSource()
    source.put_csv(
        trades_ds,
        d1,
        (
            "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
            "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
            "AAPL,37,,12,t1,1766068200000000100,250.50,1,1766068200000000200,100,3,,\n"
            "NVDA,12,,4,t2,1766068200000000150,140.00,1,1766068200000000250,200,3,,\n"
        ),
        etag="trades-d1-v1",
    )
    source.put_csv(
        quotes_ds,
        d1,
        (
            "ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,"
            "conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,"
            "tape,trf_timestamp\n"
            # Prior second (bucket_end_ts = 1766068200000000000): valid for trades at .0000002/.4
            "AAPL,12,250.60,5,11,250.40,7,1,,1766068199450000000,1,1766068199500000000,3,\n"
            # Same second (bucket_end_ts = 1766068201000000000): MUST NOT leak back into trades!
            "AAPL,12,260.20,5,11,260.00,7,1,,1766068200450000000,2,1766068200500000000,3,\n"
        ),
        etag="quotes-d1-v1",
    )

    storage = LocalStorage(tmp_path / "lake")
    config = PipelineConfig(
        storage=StorageConfig(root_uri=storage.root_uri, keep_bronze=True),
        sync=SyncConfig(lookback_days=7, datasets=[trades_ds, quotes_ds], max_retries=2),
        parquet=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=2),
    )
    pipeline = IngestionPipeline(config=config, source=source, storage=storage)

    # 1. Dry-run sees 2 files but writes nothing.
    dry = pipeline.sync_recent(as_of_date=dt.date(2026, 12, 22), dry_run=True)
    assert dry.discovered == 2
    assert dry.ingested == 2
    assert not storage.exists(silver_relative_path(trades_ds, d1))

    # 2. First real daily run ingests both Bronze and Silver.
    first = pipeline.sync_recent(as_of_date=dt.date(2026, 12, 22))
    assert first.ingested == 2
    assert first.skipped == 0
    assert first.failed == 0
    assert storage.exists(bronze_relative_path(trades_ds, d1))
    assert storage.exists(silver_relative_path(trades_ds, d1))
    assert storage.exists(silver_relative_path(quotes_ds, d1))

    # 3. Second daily run is completely idempotent (skips unchanged ETags).
    second = pipeline.sync_recent(as_of_date=dt.date(2026, 12, 22))
    assert second.discovered == 2
    assert second.ingested == 0
    assert second.skipped == 2

    # 4. Vendor publishes next day (d2) and restates d1 trades (new ETag).
    source.put_csv(
        trades_ds,
        d1,
        (
            "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
            "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
            "AAPL,37,,12,t1,1766068200000000100,250.55,1,1766068200000000200,100,3,,\n"
            "AAPL,37,,12,t3,1766068200000000300,250.60,2,1766068200000000400,50,3,,\n"
            "NVDA,12,,4,t2,1766068200000000150,140.00,1,1766068200000000250,200,3,,\n"
        ),
        etag="trades-d1-v2",
    )
    source.put_csv(
        trades_ds,
        d2,
        (
            "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
            "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
            "AAPL,37,,12,t9,1766327400000000100,252.00,1,1766327400000000200,300,3,,\n"
        ),
        etag="trades-d2-v1",
    )

    third = pipeline.sync_recent(as_of_date=dt.date(2026, 12, 22))
    assert third.discovered == 3
    assert third.ingested == 2  # restated d1 trades + new d2 trades
    assert third.skipped == 1  # unchanged d1 quotes

    # 5. Verify Hive-partitioned query & causal trade-to-1s-NBBO ASOF JOIN (no look-ahead).
    con = connect_research(threads=2)
    try:
        aapl_rows = query_ticker_ticks(
            con, storage.root_uri, trades_ds, "AAPL", d1, d2
        ).fetchall()
        assert len(aapl_rows) == 3

        rel = asof_join_trades_to_quotes(con, storage.root_uri, "AAPL", d1)
        cols = rel.columns
        joined = [dict(zip(cols, r, strict=True)) for r in rel.fetchall()]
        assert len(joined) == 2
        for rec in joined:
            assert rec["quote_bucket_end_ts"] == 1766068200000000000
            assert rec["bid_price"] == 250.40
            assert rec["ask_price"] == 250.60
            assert rec["mid_price"] == 250.50
        assert joined[0]["price"] == 250.55
        assert joined[1]["price"] == 250.60
    finally:
        con.close()


def test_full_market_sharded_backfill_and_query_time_universe_join(tmp_path: Path) -> None:
    refdata_dir = write_test_refdata(tmp_path / "refdata")
    day_ds = "us_stocks_sip/day_aggs_v1"
    min_ds = "us_stocks_sip/minute_aggs_v1"

    d1 = dt.date(2026, 12, 18)  # SP500={AAPL, OLD}, NDX={AAPL, QQQX}
    d2 = dt.date(2026, 12, 21)  # SP500={AAPL, NEW}, NDX={AAPL, QQQX}

    source = FakeMassiveSource()
    csv_body = (
        "ticker,volume,open,close,high,low,window_start,transactions\n"
        "AAPL,1000,250.0,251.0,252.0,249.0,1766068200000000000,50\n"
        "OLD,500,50.0,51.0,52.0,49.0,1766068200000000000,10\n"
        "NEW,600,60.0,61.0,62.0,59.0,1766068200000000000,12\n"
        "QQQX,700,70.0,71.0,72.0,69.0,1766068200000000000,15\n"
        "JUNK,900,1.0,1.1,1.2,0.9,1766068200000000000,20\n"
    )
    for ds in (day_ds, min_ds):
        for d in (d1, d2):
            source.put_csv(ds, d, csv_body, etag=f"{ds}-{d}-v1")

    storage = LocalStorage(tmp_path / "lake")
    config = PipelineConfig(
        storage=StorageConfig(root_uri=storage.root_uri, keep_bronze=False),
        sync=SyncConfig(datasets=[day_ds, min_ds], workers=2),
        parquet=ParquetConfig(duckdb_memory_limit="512MB", duckdb_threads=4),
    )
    pipeline = IngestionPipeline(config=config, source=source, storage=storage)

    # Dry-run checks the simultaneous shard plan seen by Cloud Run tasks starting together.
    dry_plans = [
        pipeline.sync_range(
            d1,
            d2,
            shard_index=idx,
            shard_count=3,
            dry_run=True,
        )
        for idx in range(3)
    ]
    assert [s.pending_total for s in dry_plans] == [4, 4, 4]
    assert [s.shard_planned for s in dry_plans] == [2, 1, 1]

    # Run all 3 shards concurrently against a shared StorageBackend (zero receipt clobbering).
    import threading
    from concurrent.futures import ThreadPoolExecutor

    barrier = threading.Barrier(3)

    class _BarrierStorage(LocalStorage):
        def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]:
            res = super().list_metadata(relative_prefix)
            if relative_prefix.endswith("/days/") and "minute_aggs_v1" in relative_prefix:
                barrier.wait(timeout=10)
            return res

    barrier_storage = _BarrierStorage(tmp_path / "lake")
    barrier_pipeline = IngestionPipeline(config=config, source=source, storage=barrier_storage)
    with ThreadPoolExecutor(max_workers=3) as pool:
        summaries = list(
            pool.map(
                lambda idx: barrier_pipeline.sync_range(
                    d1,
                    d2,
                    shard_index=idx,
                    shard_count=3,
                    workers=2,
                ),
                range(3),
            )
        )
    assert [s.shard_planned for s in summaries] == [2, 1, 1]
    assert sum(s.ingested for s in summaries) == 4
    assert sum(s.failed for s in summaries) == 0

    # No Bronze raw .csv.gz files uploaded when keep_bronze=False.
    assert not storage.exists(bronze_relative_path(day_ds, d1))

    # Full market Silver Parquet stores ALL tickers losslessly.
    con = duckdb.connect(":memory:")
    try:
        p1 = storage.uri_for(silver_relative_path(day_ds, d1))
        d1_tickers = [
            row[0] for row in con.execute(f"SELECT ticker FROM read_parquet('{p1}')").fetchall()
        ]
        assert d1_tickers == ["AAPL", "JUNK", "NEW", "OLD", "QQQX"]

        # Query-time point-in-time join against refdata filters SP500 accurately.
        rel = query_universe_ticks(
            con,
            storage.root_uri,
            day_ds,
            "SP500",
            d1,
            d2,
            refdata_uri=refdata_dir,
        )
        cols = rel.columns
        ticker_idx = cols.index("ticker")
        date_idx = cols.index("date")
        by_date: dict[str, set[str]] = {}
        for row in rel.fetchall():
            by_date.setdefault(str(row[date_idx]), set()).add(row[ticker_idx])
        assert by_date["2026-12-18"] == {"AAPL", "OLD"}
        assert by_date["2026-12-21"] == {"AAPL", "NEW"}
    finally:
        con.close()

    # Re-running the same range is fully idempotent across all 4 items.
    rerun = pipeline.sync_range(d1, d2)
    assert rerun.discovered == 4
    assert rerun.pending_total == 0
    assert rerun.ingested == 0
    assert rerun.skipped == 4


def test_cli_accepts_config_after_subcommand_and_backfill_flags() -> None:
    parser = build_parser()

    sync_args = parser.parse_args(["sync", "--config", "/app/config/pipeline.yaml"])
    assert sync_args.command == "sync"
    assert sync_args.config == Path("/app/config/pipeline.yaml")

    bf_args = parser.parse_args(
        [
            "backfill",
            "--start",
            "2020-01-01",
            "--end",
            "2026-12-22",
            "--shard-index",
            "2",
            "--shard-count",
            "8",
            "--workers",
            "3",
        ]
    )
    assert bf_args.command == "backfill"
    assert bf_args.start == dt.date(2020, 1, 1)
    assert bf_args.end == dt.date(2026, 12, 22)
    assert bf_args.shard_index == 2
    assert bf_args.shard_count == 8
    assert bf_args.workers == 3


def test_explicit_dates_skip_pause_and_retry(tmp_path: Path) -> None:
    from massive_ingest.runs import RunShardTracker

    trades_ds = "us_stocks_sip/trades_v1"
    quotes_ds = "us_stocks_sip/quotes_v1"
    d1 = dt.date(2026, 12, 18)
    d2 = dt.date(2026, 12, 21)
    d3 = dt.date(2026, 12, 22)

    class _FlakySource(FakeMassiveSource):
        def __init__(self) -> None:
            super().__init__()
            self.fail_once_keys: set[str] = set()

        def download_file(self, key: str, destination: Path) -> None:
            if key in self.fail_once_keys:
                self.fail_once_keys.remove(key)
                raise RuntimeError("transient network drop")
            super().download_file(key, destination)

    source = _FlakySource()
    trades_csv = (
        "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
        "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
        "AAPL,37,,12,t1,1766068200000000100,250.5,1,1766068200000000200,100,3,,\n"
        "MSFT,37,,12,t2,1766068200000000150,450.0,1,1766068200000000250,100,3,,\n"
        "TSLA,37,,12,t3,1766068200000000180,350.0,1,1766068200000000280,100,3,,\n"
    )
    quotes_csv = (
        "ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,"
        "conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,"
        "tape,trf_timestamp\n"
        "AAPL,12,250.6,5,11,250.4,7,1,,1766068200000000050,1,1766068200000000100,3,\n"
        "MSFT,12,450.1,4,11,449.9,6,1,,1766068200000000060,1,1766068200000000110,3,\n"
        "TSLA,12,350.2,3,11,349.8,2,1,,1766068200000000070,1,1766068200000000120,3,\n"
    )
    for d in (d1, d2, d3):
        source.put_csv(trades_ds, d, trades_csv, etag=f"t-{d}")
        source.put_csv(quotes_ds, d, quotes_csv, etag=f"q-{d}")

    # Inject transient failure on d3 quotes to verify end-of-run retry pass recovers it.
    source.fail_once_keys.add(f"{quotes_ds}/2026/12/2026-12-22.csv.gz")

    storage = LocalStorage(tmp_path / "lake")
    config = PipelineConfig(
        storage=StorageConfig(root_uri=storage.root_uri, keep_bronze=False),
        sync=SyncConfig(
            datasets=[trades_ds, quotes_ds],
            max_retries=1,
            end_of_run_retries=1,
            workers=1,
        ),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
    )
    pipeline = IngestionPipeline(config=config, source=source, storage=storage)

    # 1. Explicit dates (skip d2!) -> recovers transient error.
    s1 = pipeline.sync_range(d1, d3, explicit_dates=frozenset({d1, d3}))
    assert s1.discovered == 4
    assert s1.ingested == 4
    assert s1.failed == 0
    assert not storage.exists(silver_relative_path(trades_ds, d2))

    # 2. Re-running skips all 4 valid files safely.
    s2 = pipeline.sync_range(d1, d3, explicit_dates=frozenset({d1, d3}))
    assert s2.ingested == 0
    assert s2.skipped == 4

    # 3. Cooperative pause stops cleanly before starting new items.
    storage.write_text(
        "_meta/_runs/run-pause-test/run.json",
        '{"run_id":"run-pause-test","control":"pause","status":"pausing","generation":1}',
    )
    tracker = RunShardTracker(storage, "run-pause-test", shard_index=0, shard_count=1)
    s3 = pipeline.sync_range(
        d2,
        d2,
        datasets=[trades_ds, quotes_ds],
        run_tracker=tracker,
    )
    assert s3.paused is True
    assert s3.ingested == 0
    assert tracker.progress.status == "paused"


def test_truncated_download_rejected_and_cleaned_up(tmp_path: Path) -> None:
    trades_ds = "us_stocks_sip/trades_v1"
    d1 = dt.date(2026, 12, 18)
    trades_csv = (
        "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
        "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
        "AAPL,37,,12,t1,1766068200000000100,250.5,1,1766068200000000200,100,3,,\n"
    )

    class _TruncatingSource(FakeMassiveSource):
        def __init__(self) -> None:
            super().__init__()
            self.attempts = 0
            self.fail_first = True

        def download_file(self, key: str, destination: Path) -> None:
            self.attempts += 1
            _, gz_bytes = self._objects[key]
            destination.parent.mkdir(parents=True, exist_ok=True)
            if self.fail_first and self.attempts == 1:
                destination.write_bytes(gz_bytes[: max(1, len(gz_bytes) // 2)])
                return
            destination.write_bytes(gz_bytes)

    source = _TruncatingSource()
    source.put_csv(trades_ds, d1, trades_csv, etag="etag-trunc")

    # 1. With max_retries=1 and keep_bronze=True, truncated file is rejected & never stored.
    storage = LocalStorage(tmp_path / "lake1")
    cfg_fail = PipelineConfig(
        storage=StorageConfig(root_uri=storage.root_uri, keep_bronze=True),
        sync=SyncConfig(datasets=[trades_ds], max_retries=1, end_of_run_retries=0, workers=1),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
    )
    res_fail = IngestionPipeline(cfg_fail, source, storage).sync_range(d1, d1)
    assert res_fail.failed == 1
    assert res_fail.ingested == 0
    assert not storage.exists(silver_relative_path(trades_ds, d1))
    assert not storage.exists(bronze_relative_path(trades_ds, d1))
    assert storage.list_files_with_sizes("_meta/") == {}
    assert list((tmp_path / "lake1").rglob("*.part")) == []

    # 2. With retry enabled, truncated first attempt is discarded and retry succeeds cleanly.
    source2 = _TruncatingSource()
    source2.put_csv(trades_ds, d1, trades_csv, etag="etag-trunc-ok")
    storage2 = LocalStorage(tmp_path / "lake2")
    cfg_retry = PipelineConfig(
        storage=StorageConfig(root_uri=storage2.root_uri, keep_bronze=True),
        sync=SyncConfig(
            datasets=[trades_ds],
            max_retries=2,
            retry_backoff_seconds=0.0,
            end_of_run_retries=0,
            workers=1,
        ),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
    )
    res_ok = IngestionPipeline(cfg_retry, source2, storage2).sync_range(d1, d1)
    assert source2.attempts == 2
    assert res_ok.failed == 0
    assert res_ok.ingested == 1
    assert storage2.exists(silver_relative_path(trades_ds, d1))
    assert storage2.exists(bronze_relative_path(trades_ds, d1))


def test_cancel_deleted_run_rollback_and_corrupt_silver_cleanup(tmp_path: Path) -> None:
    import threading

    from massive_ingest.runs import RunShardTracker

    trades_ds = "us_stocks_sip/trades_v1"
    d1 = dt.date(2026, 12, 18)
    trades_csv = (
        "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
        "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp\n"
        "AAPL,37,,12,t1,1766068200000000100,250.5,1,1766068200000000200,100,3,,\n"
    )
    source = FakeMassiveSource()
    source.put_csv(trades_ds, d1, trades_csv, etag="etag-c1")

    # 1. Deleted run.json: tracker returns "cancel" and never creates an orphan shard file.
    storage = LocalStorage(tmp_path / "lake")
    orphan_tracker = RunShardTracker(storage, "run-already-deleted", shard_index=0, shard_count=1)
    assert orphan_tracker.check_control() == "cancel"
    assert not storage.exists("_meta/_runs/run-already-deleted/shards/shard-0000.json")

    # 2. cancel_event triggered during download aborts cleanly without storing anything.
    cancel_ev = threading.Event()

    class _CancelMidDownloadSource(FakeMassiveSource):
        def download_file(self, key: str, destination: Path) -> None:
            super().download_file(key, destination)
            cancel_ev.set()

    c_source = _CancelMidDownloadSource()
    c_source.put_csv(trades_ds, d1, trades_csv, etag="etag-c1")
    cfg = PipelineConfig(
        storage=StorageConfig(root_uri=storage.root_uri, keep_bronze=True),
        sync=SyncConfig(datasets=[trades_ds], max_retries=2, end_of_run_retries=1, workers=1),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
    )
    res_cancel = IngestionPipeline(cfg, c_source, storage).sync_range(
        d1,
        d1,
        cancel_event=cancel_ev,
    )
    assert res_cancel.cancelled is True
    assert res_cancel.failed == 0
    assert res_cancel.ingested == 0
    assert not storage.exists(silver_relative_path(trades_ds, d1))
    assert not storage.exists(bronze_relative_path(trades_ds, d1))

    # 3. Receipt write failure rolls back uncommitted Silver object.
    class _FailReceiptStorage(LocalStorage):
        def write_text(
            self,
            relative_path: str,
            content: str,
            metadata: dict[str, str] | None = None,
        ) -> str:
            if "/days/" in relative_path:
                raise OSError("simulated receipt write failure")
            return super().write_text(relative_path, content, metadata=metadata)

    rb_storage = _FailReceiptStorage(tmp_path / "lake_rb")
    cfg_rb = PipelineConfig(
        storage=StorageConfig(root_uri=rb_storage.root_uri, keep_bronze=False),
        sync=SyncConfig(datasets=[trades_ds], max_retries=1, end_of_run_retries=0, workers=1),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
    )
    res_rb = IngestionPipeline(cfg_rb, source, rb_storage).sync_range(d1, d1)
    assert res_rb.failed == 1
    assert not rb_storage.exists(silver_relative_path(trades_ds, d1))

    # 4. Corrupt unreceipted Silver file is removed during planning and replaced cleanly.
    silver_rel = silver_relative_path(trades_ds, d1)
    corrupt_path = Path(storage.uri_for(silver_rel))
    corrupt_path.parent.mkdir(parents=True, exist_ok=True)
    corrupt_path.write_bytes(b"NOT_PARQUET")
    assert corrupt_path.is_file()

    # Cancel immediately after planning -> corrupt file should already be deleted.
    pre_cancel = threading.Event()
    pre_cancel.set()
    res_pre = IngestionPipeline(cfg, source, storage).sync_range(d1, d1, cancel_event=pre_cancel)
    assert res_pre.cancelled is True
    assert not corrupt_path.exists()

    # Full run afterwards writes valid Parquet.
    res_final = IngestionPipeline(cfg, source, storage).sync_range(d1, d1)
    assert res_final.ingested == 1
    ok, _reason = storage.verify_parquet_file(silver_rel)
    assert ok is True


def test_staggered_shards_never_skip_or_duplicate_work(tmp_path: Path) -> None:
    day_ds = "us_stocks_sip/day_aggs_v1"
    min_ds = "us_stocks_sip/minute_aggs_v1"
    d1 = dt.date(2025, 1, 2)
    d2 = dt.date(2025, 1, 3)

    csv_body = (
        "ticker,volume,open,close,high,low,window_start,transactions\n"
        "AAPL,1000,250.0,251.0,252.0,249.0,1735828200000000000,50\n"
    )
    source = FakeMassiveSource()
    for ds in (day_ds, min_ds):
        for d in (d1, d2):
            source.put_csv(ds, d, csv_body, etag=f"{ds}-{d}-v1")

    storage = LocalStorage(tmp_path / "lake")
    cfg = PipelineConfig(
        storage=StorageConfig(root_uri=storage.root_uri, keep_bronze=False),
        sync=SyncConfig(datasets=[day_ds, min_ds], workers=1),
        parquet=ParquetConfig(duckdb_memory_limit="256MB", duckdb_threads=1),
    )
    pipeline = IngestionPipeline(cfg, source, storage)

    # Simulate worst-case staggered boot: shard 0 finishes completely before shard 1 starts.
    s0 = pipeline.sync_range(d1, d2, shard_index=0, shard_count=2)
    s1 = pipeline.sync_range(d1, d2, shard_index=1, shard_count=2)

    assert s0.ingested == 2
    assert s1.ingested == 2
    assert s0.failed == 0
    assert s1.failed == 0
    for ds in (day_ds, min_ds):
        for d in (d1, d2):
            assert storage.exists(silver_relative_path(ds, d))


def test_asof_join_trades_to_quotes_handles_mixed_v3_v4_lake(tmp_path: Path) -> None:
    import duckdb

    from massive_ingest.query import asof_join_trades_to_quotes

    # Day 1 (alphabetically first): legacy v3 quotes_v1 WITHOUT is_valid_nbbo.
    q_v3 = (
        tmp_path
        / "silver"
        / "us_stocks_sip"
        / "quotes_v1"
        / "year=2023"
        / "month=01"
        / "date=2023-01-03"
        / "data.parquet"
    )
    q_v3.parent.mkdir(parents=True, exist_ok=True)
    # Day 2: v4 quotes_v1 WITH is_valid_nbbo + matching trades_v1.
    q_v4 = (
        tmp_path
        / "silver"
        / "us_stocks_sip"
        / "quotes_v1"
        / "year=2024"
        / "month=06"
        / "date=2024-06-14"
        / "data.parquet"
    )
    q_v4.parent.mkdir(parents=True, exist_ok=True)
    t_v4 = (
        tmp_path
        / "silver"
        / "us_stocks_sip"
        / "trades_v1"
        / "year=2024"
        / "month=06"
        / "date=2024-06-14"
        / "data.parquet"
    )
    t_v4.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT 'AAPL'::VARCHAR AS ticker, 100::BIGINT AS bucket_end_ts,
                       90::BIGINT AS last_sip_timestamp, 100.0::DOUBLE AS bid_price,
                       10::UINTEGER AS bid_size, 100.1::DOUBLE AS ask_price,
                       10::UINTEGER AS ask_size, 1::UINTEGER AS quote_updates,
                       false AS is_locked
            ) TO '{q_v3}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT 'AAPL'::VARCHAR AS ticker, 1000::BIGINT AS bucket_end_ts,
                       990::BIGINT AS last_sip_timestamp, 200.0::DOUBLE AS bid_price,
                       10::UINTEGER AS bid_size, 200.1::DOUBLE AS ask_price,
                       10::UINTEGER AS ask_size, 1::UINTEGER AS quote_updates,
                       false AS is_locked, true AS is_valid_nbbo
            ) TO '{q_v4}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT 'AAPL'::VARCHAR AS ticker, 1050::BIGINT AS sip_timestamp,
                       1045::BIGINT AS participant_timestamp, 200.05::DOUBLE AS price,
                       100::DOUBLE AS size, 1::SMALLINT AS exchange,
                       ''::VARCHAR AS conditions, 0::SMALLINT AS correction
            ) TO '{t_v4}' (FORMAT PARQUET)
            """
        )
        rows = asof_join_trades_to_quotes(
            con, tmp_path, "AAPL", dt.date(2024, 6, 14)
        ).fetchall()
        assert len(rows) == 1
        assert rows[0][-1] is True
    finally:
        con.close()
