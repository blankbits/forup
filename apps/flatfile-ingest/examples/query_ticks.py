"""Example: querying Silver Parquet ticks with DuckDB."""

from __future__ import annotations

import argparse
import datetime as dt

from flatfile_ingest.query import connect_research, query_ticker_ticks


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect ingested Silver Parquet ticks.")
    parser.add_argument("--storage", default="./data", help="Local data root or gs:// prefix.")
    parser.add_argument("--dataset", default="us_stocks_sip/trades_v1")
    parser.add_argument("--ticker", default="AAPL")
    parser.add_argument("--start", required=True, help="Start date YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="End date YYYY-MM-DD")
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()

    con = connect_research()
    rel = query_ticker_ticks(
        con=con,
        storage_root=args.storage,
        dataset=args.dataset,
        ticker=args.ticker,
        start_date=dt.date.fromisoformat(args.start),
        end_date=dt.date.fromisoformat(args.end),
    )
    rel.limit(args.limit).show()


if __name__ == "__main__":
    main()
