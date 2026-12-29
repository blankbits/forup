"""Shared synthetic local lake fixtures (strictly 2024 research dates + 1 negative 2025 stub)."""

from __future__ import annotations

import datetime as dt
import math
from pathlib import Path
from typing import Any

import duckdb
import pytest
from forup_lake.calendar import NS_PER_SECOND, session_info
from forup_lake.paths import (
    ew_benchmark_rel_path,
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
    trades_1s_rel_path,
)

from backtest_engine.config import EngineConfig, StorageConfig


def write_parquet(path: Path, ddl: str, rows: list[tuple[Any, ...]], col_types: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(f"CREATE TEMP TABLE t ({ddl})")
        if rows:
            cols_data = [[r[i] for r in rows] for i in range(len(col_types))]
            exprs = ", ".join(f"unnest(?::{dtype}[])" for dtype in col_types)
            con.execute(f"INSERT INTO t SELECT {exprs}", cols_data)
        escaped = str(path).replace("'", "''")
        con.execute(f"COPY t TO '{escaped}' (FORMAT PARQUET)")
    finally:
        con.close()


def populate_synthetic_day(
    lake_root: Path,
    trading_date: dt.date,
    *,
    candidates: list[dict[str, Any]],
    nbbo_rows: list[tuple[Any, ...]] | None = None,
    quote_rows: list[tuple[Any, ...]] | None = None,
    trades_1s_rows: list[tuple[Any, ...]] | None = None,
    bench_ret_per_s: float = 0.0,
) -> None:
    """Populate minimal Parquet partitions matching derived, signals, and massive layers."""
    massive_root = lake_root / "massive"
    derived_root = lake_root / "derived"
    signals_root = lake_root / "signals"
    sess = session_info(trading_date)

    # 1. level_touches/v=1
    c_ddl = (
        "event_id VARCHAR, trading_date DATE, composite_figi VARCHAR, ticker VARCHAR, "
        "signal_ts_ns BIGINT, sec_since_open INTEGER, level_side VARCHAR, "
        "approach_side VARCHAR, avg_range_pct_20td DOUBLE, has_later_corrected_trade BOOLEAN"
    )
    c_types = [
        "VARCHAR",
        "DATE",
        "VARCHAR",
        "VARCHAR",
        "BIGINT",
        "INTEGER",
        "VARCHAR",
        "VARCHAR",
        "DOUBLE",
        "BOOLEAN",
    ]
    c_rows = [
        (
            str(c["event_id"]),
            trading_date,
            str(c["composite_figi"]),
            str(c["ticker"]),
            int(c["signal_ts_ns"]),
            int(c["sec_since_open"]),
            str(c.get("level_side", "high")),
            str(c.get("approach_side", "from_below")),
            float(c.get("avg_range_pct_20td", 0.02)),
            bool(c.get("has_later_corrected_trade", False)),
        )
        for c in candidates
    ]
    write_parquet(
        signals_root / level_touches_rel_path(trading_date, version=1), c_ddl, c_rows, c_types
    )

    # 2. level_touches_nbbo/v=1
    if nbbo_rows is None:
        nbbo_rows = [
            (
                str(c["event_id"]),
                int(c["signal_ts_ns"]),
                int(c["signal_ts_ns"]),
                0.0,
                False,
                99.98,
                100.02,
                100.0,
                100,
                100,
                4.0,
                0.0,
                0.0,
                0.0,
                1,
                False,
            )
            for c in candidates
        ]
    n_ddl = (
        "event_id VARCHAR, quote_bucket_end_ts BIGINT, quote_last_sip_ts BIGINT, "
        "quote_age_ms DOUBLE, is_stale_quote BOOLEAN, bid_price DOUBLE, ask_price DOUBLE, "
        "mid_price DOUBLE, bid_size UINTEGER, ask_size UINTEGER, spread_bps DOUBLE, "
        "bid_ask_imbalance DOUBLE, trade_vs_mid_bps DOUBLE, level_vs_mid_bps DOUBLE, "
        "quote_updates UINTEGER, is_locked BOOLEAN"
    )
    n_types = [
        "VARCHAR",
        "BIGINT",
        "BIGINT",
        "DOUBLE",
        "BOOLEAN",
        "DOUBLE",
        "DOUBLE",
        "DOUBLE",
        "UINTEGER",
        "UINTEGER",
        "DOUBLE",
        "DOUBLE",
        "DOUBLE",
        "DOUBLE",
        "UINTEGER",
        "BOOLEAN",
    ]
    write_parquet(
        signals_root / nbbo_features_rel_path(trading_date, version=1), n_ddl, nbbo_rows, n_types
    )

    # 3. massive/silver/us_stocks_sip/quotes_v1
    q_ddl = (
        "ticker VARCHAR, bucket_end_ts BIGINT, last_sip_timestamp BIGINT, "
        "bid_price DOUBLE, ask_price DOUBLE, bid_size UINTEGER, ask_size UINTEGER, "
        "is_locked BOOLEAN"
    )
    q_types = [
        "VARCHAR",
        "BIGINT",
        "BIGINT",
        "DOUBLE",
        "DOUBLE",
        "UINTEGER",
        "UINTEGER",
        "BOOLEAN",
    ]
    if quote_rows is None:
        quote_rows = []
        for c in candidates:
            tkr = str(c["ticker"])
            sig_ts = int(c["signal_ts_ns"])
            e_ts = sig_ts + NS_PER_SECOND
            x_ts = min(e_ts + 60 * NS_PER_SECOND, sess.eod_cutoff_ts_ns(300))
            quote_rows.append((tkr, e_ts, e_ts, 99.98, 100.02, 100, 100, False))
            quote_rows.append((tkr, x_ts, x_ts, 100.48, 100.52, 100, 100, False))
    write_parquet(
        massive_root / massive_dataset_rel_path("us_stocks_sip/quotes_v1", trading_date),
        q_ddl,
        quote_rows,
        q_types,
    )

    # 4. bars_1s/trades_1s
    if trades_1s_rows is not None:
        t_ddl = (
            "composite_figi VARCHAR, sec_since_open INTEGER, high DOUBLE, low DOUBLE, "
            "close DOUBLE, volume BIGINT, dollar_volume DOUBLE, is_rth BOOLEAN, "
            "settled_high_override DOUBLE, settled_low_override DOUBLE, "
            "settled_close_override DOUBLE, settled_volume_override BIGINT, "
            "settled_dollar_volume_override DOUBLE, has_later_corrected_trade BOOLEAN"
        )
        t_types = [
            "VARCHAR",
            "INTEGER",
            "DOUBLE",
            "DOUBLE",
            "DOUBLE",
            "BIGINT",
            "DOUBLE",
            "BOOLEAN",
            "DOUBLE",
            "DOUBLE",
            "DOUBLE",
            "BIGINT",
            "DOUBLE",
            "BOOLEAN",
        ]
        norm_rows: list[tuple[Any, ...]] = []
        for row in trades_1s_rows:
            if len(row) == 4:
                figi, sec, px, is_rth = row
                px_f = float(px)
                norm_rows.append(
                    (
                        figi,
                        sec,
                        px_f,
                        px_f,
                        px_f,
                        100,
                        px_f * 100.0,
                        is_rth,
                        None,
                        None,
                        None,
                        None,
                        None,
                        False,
                    )
                )
            else:
                norm_rows.append(row)
        write_parquet(derived_root / trades_1s_rel_path(trading_date), t_ddl, norm_rows, t_types)

    # 5. benchmarks/ew_sp500_1s
    d = sess.session_duration_s
    b_ddl = (
        "sec_since_open INTEGER, ew_ret_1s DOUBLE, ew_index DOUBLE, ew_cum_log_ret DOUBLE, "
        "corrected_constituents UINTEGER, outlier_step_constituents UINTEGER, "
        "max_constituent_abs_ret_1s DOUBLE"
    )
    b_types = ["INTEGER", "DOUBLE", "DOUBLE", "DOUBLE", "UINTEGER", "UINTEGER", "DOUBLE"]
    step_log = math.log1p(bench_ret_per_s)
    b_rows = [
        (s, bench_ret_per_s, math.exp(step_log * s), step_log * s, 0, 0, abs(bench_ret_per_s))
        for s in range(1, d + 1)
    ]
    write_parquet(
        derived_root / ew_benchmark_rel_path(trading_date, universe_id="SP500"),
        b_ddl,
        b_rows,
        b_types,
    )


@pytest.fixture
def synthetic_lake(tmp_path: Path) -> tuple[Path, EngineConfig]:
    """Create a 2-day 2024 synthetic lake plus a 2025-01-02 lockbox guard fixture."""
    lake_root = tmp_path / "lake"
    days = [dt.date(2024, 1, 2), dt.date(2024, 1, 3)]
    for day_idx, day in enumerate(days):
        sess = session_info(day)
        cands = [
            {
                "event_id": f"{day.isoformat()}-AAA-1",
                "composite_figi": "BBG000AAA",
                "ticker": "AAA",
                "signal_ts_ns": sess.rth_open_ts_ns + 600 * NS_PER_SECOND,
                "sec_since_open": 600,
                "level_side": "high",
                "has_later_corrected_trade": (day_idx == 1),
            },
            {
                "event_id": f"{day.isoformat()}-BBB-1",
                "composite_figi": "BBG000BBB",
                "ticker": "BBB",
                "signal_ts_ns": sess.rth_open_ts_ns + 900 * NS_PER_SECOND,
                "sec_since_open": 900,
                "level_side": "low",
                "has_later_corrected_trade": False,
            },
        ]
        populate_synthetic_day(lake_root, day, candidates=cands, bench_ret_per_s=0.00001)

    # Synthetic 2025-01-02 fixture used strictly to verify the lockbox blocks access.
    day_2025 = dt.date(2025, 1, 2)
    sess_2025 = session_info(day_2025)
    populate_synthetic_day(
        lake_root,
        day_2025,
        candidates=[
            {
                "event_id": "2025-01-02-AAA-1",
                "composite_figi": "BBG000AAA",
                "ticker": "AAA",
                "signal_ts_ns": sess_2025.rth_open_ts_ns + 600 * NS_PER_SECOND,
                "sec_since_open": 600,
                "level_side": "high",
            }
        ],
    )

    cfg = EngineConfig(
        storage=StorageConfig(
            root_uri=str(lake_root),
            massive_uri=str(lake_root / "massive"),
            derived_uri=str(lake_root / "derived"),
            signals_uri=str(lake_root / "signals"),
            experiments_uri=str(lake_root / "experiments"),
        )
    )
    return lake_root, cfg
