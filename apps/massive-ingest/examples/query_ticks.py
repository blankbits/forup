"""Example: querying Silver Parquet ticks with DuckDB."""

from __future__ import annotations

import argparse
import datetime as dt

from massive_ingest.query import connect_research, query_ticker_ticks, query_universe_ticks


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect full-market Silver Parquet ticks.")
    parser.add_argument("--storage", default="./data", help="Local data root or gs:// prefix.")
    parser.add_argument("--dataset", default="us_stocks_sip/trades_v1")
    parser.add_argument("--ticker", default="AAPL")
    parser.add_argument("--universe", default=None, help="Optional market-metadata universe ID.")
    parser.add_argument("--refdata", default=None, help="Optional market-metadata refdata URI.")
    parser.add_argument("--start", required=True, help="Start date YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="End date YYYY-MM-DD")
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()

    con = connect_research()
    if args.universe:
        rel = query_universe_ticks(
            con=con,
            storage_root=args.storage,
            dataset=args.dataset,
            universe_id=args.universe,
            start_date=dt.date.fromisoformat(args.start),
            end_date=dt.date.fromisoformat(args.end),
            refdata_uri=args.refdata,
        )
    else:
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
