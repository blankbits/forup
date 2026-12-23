"""End-to-end tests for daily sync, restatement re-ingestion, and research queries."""

from __future__ import annotations

import datetime as dt
import gzip
from pathlib import Path

from flatfile_ingest.config import ParquetConfig, PipelineConfig, StorageConfig, SyncConfig
from flatfile_ingest.massive_s3 import RemoteFlatFile, iter_year_months, parse_date_from_key
from flatfile_ingest.pipeline import IngestionPipeline, bronze_relative_path, silver_relative_path
from flatfile_ingest.query import asof_join_trades_to_quotes, connect_research, query_ticker_ticks
from flatfile_ingest.storage import LocalStorage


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
            "AAPL,12,250.60,5,11,250.40,7,1,,1766068200000000050,1,1766068200000000100,3,\n"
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

    # 5. Verify Hive-partitioned query & trade-to-NBBO ASOF JOIN.
    con = connect_research(threads=2)
    try:
        aapl_rows = query_ticker_ticks(
            con, storage.root_uri, trades_ds, "AAPL", d1, d2
        ).fetchall()
        assert len(aapl_rows) == 3

        joined = asof_join_trades_to_quotes(con, storage.root_uri, "AAPL", d1).fetchall()
        assert len(joined) == 2
        # Columns: ticker, sip_ts, part_ts, price, size, exchange, conditions,
        #          quote_sip_ts, bid_price, bid_size, ask_price, ask_size, mid_price
        assert joined[0][3] == 250.55
        assert joined[0][8] == 250.40
        assert joined[0][10] == 250.60
        assert joined[0][12] == 250.50
    finally:
        con.close()
