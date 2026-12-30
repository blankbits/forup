"""DuckDB query helpers for Silver Hive-partitioned Parquet tick datasets.

Because Silver files are partitioned by `year=/month=/date=` and sorted inside
each file by `(ticker, sip_timestamp, ...)`, filtering on `date` and `ticker`
automatically triggers both Hive partition pruning and Parquet row-group pruning.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.paths import refdata_memberships_rel_path

from massive_ingest.config import resolve_refdata_uri

MEMBERSHIPS_REL_PATH = refdata_memberships_rel_path()


def silver_glob(storage_root: str | Path, dataset: str) -> str:
    """Return the Hive-partitioned Parquet glob for `dataset`."""
    root = str(storage_root).rstrip("/")
    clean_dataset = dataset.strip("/")
    return f"{root}/silver/{clean_dataset}/year=*/month=*/date=*/*.parquet"


def connect_research(threads: int | None = None) -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection ready for Parquet research."""
    con = duckdb.connect(database=":memory:")
    if threads is not None:
        con.execute(f"SET threads = {int(threads)}")
    return con


def query_ticker_ticks(
    con: duckdb.DuckDBPyConnection,
    storage_root: str | Path,
    dataset: str,
    ticker: str,
    start_date: dt.date,
    end_date: dt.date,
) -> duckdb.DuckDBPyRelation:
    """Return a lazy DuckDB relation for a single ticker over `[start_date, end_date]`."""
    glob_path = silver_glob(storage_root, dataset)
    return con.sql(
        """
        SELECT *
        FROM read_parquet($glob, hive_partitioning=true, union_by_name=true)
        WHERE date BETWEEN $start_date AND $end_date
          AND ticker = $ticker
        """,
        params={
            "glob": glob_path,
            "start_date": start_date,
            "end_date": end_date,
            "ticker": ticker,
        },
    )


def query_universe_ticks(
    con: duckdb.DuckDBPyConnection,
    storage_root: str | Path,
    dataset: str,
    universe_id: str,
    start_date: dt.date,
    end_date: dt.date,
    *,
    refdata_uri: str | Path | None = None,
) -> duckdb.DuckDBPyRelation:
    """Filter full-market Silver Parquet to point-in-time `refdata` constituents."""
    glob_path = silver_glob(storage_root, dataset)
    resolved_refdata = resolve_refdata_uri(
        str(storage_root),
        str(refdata_uri) if refdata_uri is not None else None,
    )
    memberships_path = f"{resolved_refdata}/{MEMBERSHIPS_REL_PATH}"
    return con.sql(
        """
        SELECT t.*
        FROM read_parquet($glob, hive_partitioning=true, union_by_name=true) AS t
        SEMI JOIN (
            SELECT ticker, valid_from, valid_to
            FROM read_parquet($memberships_path)
            WHERE upper(universe_id) = $universe_id
        ) AS m
          ON t.ticker = m.ticker
         AND CAST(t.date AS DATE) >= CAST(m.valid_from AS DATE)
         AND (m.valid_to IS NULL OR CAST(t.date AS DATE) < CAST(m.valid_to AS DATE))
        WHERE t.date BETWEEN $start_date AND $end_date
        """,
        params={
            "glob": glob_path,
            "memberships_path": memberships_path,
            "universe_id": universe_id.strip().upper(),
            "start_date": start_date,
            "end_date": end_date,
        },
    )


def asof_join_trades_to_quotes(
    con: duckdb.DuckDBPyConnection,
    storage_root: str | Path,
    ticker: str,
    trading_date: dt.date,
    *,
    trades_dataset: str = "us_stocks_sip/trades_v1",
    quotes_dataset: str = "us_stocks_sip/quotes_v1",
) -> duckdb.DuckDBPyRelation:
    """Align each trade causally with the latest completed 1s NBBO snapshot."""
    root = str(storage_root).rstrip("/")
    clean_trades = trades_dataset.strip("/")
    clean_quotes = quotes_dataset.strip("/")
    day_trades_glob = (
        f"{root}/silver/{clean_trades}/"
        f"year={trading_date:%Y}/month={trading_date:%m}/date={trading_date:%Y-%m-%d}/*.parquet"
    )
    day_quotes_glob = (
        f"{root}/silver/{clean_quotes}/"
        f"year={trading_date:%Y}/month={trading_date:%m}/date={trading_date:%Y-%m-%d}/*.parquet"
    )
    try:
        q_cols = {
            str(r[0])
            for r in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet({_quote_sql_str(day_quotes_glob)}) LIMIT 0"
            ).fetchall()
        }
    except duckdb.IOException:
        q_cols = set()
    valid_col = "is_valid_nbbo" if "is_valid_nbbo" in q_cols else "TRUE AS is_valid_nbbo"
    return con.sql(
        f"""
        WITH t AS (
            SELECT ticker, sip_timestamp, participant_timestamp, price, size,
                   exchange, conditions, correction
            FROM read_parquet($day_trades_glob, hive_partitioning=true)
            WHERE ticker = $ticker
        ),
        q AS (
            SELECT ticker,
                   bucket_end_ts AS quote_bucket_end_ts,
                   last_sip_timestamp AS quote_sip_timestamp,
                   bid_price, bid_size, ask_price, ask_size,
                   quote_updates, is_locked, {valid_col}
            FROM read_parquet($day_quotes_glob, hive_partitioning=true)
            WHERE ticker = $ticker
        )
        SELECT
            t.*,
            q.quote_bucket_end_ts,
            q.quote_sip_timestamp,
            q.bid_price,
            q.bid_size,
            q.ask_price,
            q.ask_size,
            (q.bid_price + q.ask_price) / 2.0 AS mid_price,
            q.quote_updates,
            q.is_locked,
            q.is_valid_nbbo
        FROM t
        ASOF LEFT JOIN q
          ON t.ticker = q.ticker
         AND t.sip_timestamp >= q.quote_bucket_end_ts
        ORDER BY t.sip_timestamp
        """,
        params={
            "day_trades_glob": day_trades_glob,
            "day_quotes_glob": day_quotes_glob,
            "ticker": ticker,
        },
    )
