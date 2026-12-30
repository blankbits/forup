"""Deterministic synthetic 2024 mini-lake builder for offline tests.

Strictly uses 5 trading days in June 2024 (`2024-06-10` .. `2024-06-14`) and 3 synthetic
tickers (`AAA`, `BBB`, `CCC`). Never touches 2025.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from forup_lake.duckdb_utils import parquet_copy_options, quote_sql_str
from forup_lake.paths import (
    ew_benchmark_rel_path,
    level_touches_rel_path,
    nbbo_features_rel_path,
    refdata_memberships_rel_path,
    refdata_splits_rel_path,
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)

MINI_LAKE_DATES: tuple[dt.date, ...] = (
    dt.date(2024, 6, 10),
    dt.date(2024, 6, 11),
    dt.date(2024, 6, 12),
    dt.date(2024, 6, 13),
    dt.date(2024, 6, 14),
)

MINI_LAKE_SYMBOLS: tuple[tuple[str, str], ...] = (
    ("BBG000000001", "AAA"),
    ("BBG000000002", "BBB"),
    ("BBG000000003", "CCC"),
)

_NS_PER_SEC = 1_000_000_000


def _rth_open_ns(day: dt.date) -> int:
    # 09:30 EDT = 13:30 UTC in June
    ts = dt.datetime(day.year, day.month, day.day, 13, 30, tzinfo=dt.UTC)
    return int(ts.timestamp()) * _NS_PER_SEC


def build_mini_lake(root_dir: Path | str) -> Path:
    """Create a valid, catalog-compliant synthetic mini-lake under `root_dir`."""
    import duckdb

    root = Path(root_dir).resolve()
    ref_dir = root / "refdata"
    der_dir = root / "derived"
    sig_dir = root / "signals"
    copy_opts = parquet_copy_options(compression="zstd", compression_level=1, parquet_version="v2")

    con = duckdb.connect(database=":memory:")
    try:
        # 1. Refdata: memberships + splits + manifest
        mem_path = ref_dir / refdata_memberships_rel_path()
        mem_path.parent.mkdir(parents=True, exist_ok=True)
        mem_rows = ", ".join(
            f"('SP500', '{sym}', '{figi}', NULL::VARCHAR, '0000000001', '{sym} Corp', "
            "DATE '2020-01-01', NULL::DATE)"
            for figi, sym in MINI_LAKE_SYMBOLS
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES {mem_rows})
                AS t(
                    universe_id, ticker, composite_figi, share_class_figi,
                    cik, name, valid_from, valid_to
                )
            ) TO {quote_sql_str(str(mem_path))} ({copy_opts})
            """
        )

        splits_path = ref_dir / refdata_splits_rel_path()
        splits_path.parent.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"""
            COPY (
                SELECT
                    'sp-0'::VARCHAR AS split_id,
                    'BBG000000001'::VARCHAR AS composite_figi,
                    'AAA'::VARCHAR AS ticker,
                    DATE '2024-06-12' AS execution_date,
                    1.0::DOUBLE AS split_from,
                    1.0::DOUBLE AS split_to,
                    1.0::DOUBLE AS split_ratio,
                    1.0::DOUBLE AS price_factor,
                    1.0::DOUBLE AS volume_factor,
                    'forward_split'::VARCHAR AS adjustment_type,
                    NULL::DOUBLE AS vendor_historical_adjustment_factor,
                    'exact_ticker'::VARCHAR AS figi_resolution_source,
                    'verified'::VARCHAR AS validation_status,
                    NULL::DOUBLE AS observed_price_jump_ratio,
                    'massive'::VARCHAR AS source
                WHERE FALSE
            ) TO {quote_sql_str(str(splits_path))} ({copy_opts})
            """
        )
        manifest_path = ref_dir / "_meta" / "manifest.json"
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(
            json.dumps(
                {
                    "universes": {
                        "SP500": {
                            "coverage_start": "2020-01-01",
                            "coverage_end": "2024-12-31",
                        }
                    }
                },
                indent=2,
            ),
            encoding="utf-8",
        )

        # 2. Derived tables per day (all catalog paths)
        for day_idx, day in enumerate(MINI_LAKE_DATES):
            open_ns = _rth_open_ns(day)
            base_px = 100.0 + day_idx

            # trades_1s
            t1s_path = der_dir / trades_1s_rel_path(day)
            t1s_path.parent.mkdir(parents=True, exist_ok=True)
            t_rows = []
            for sym_idx, (figi, sym) in enumerate(MINI_LAKE_SYMBOLS):
                px = base_px + sym_idx * 10.0
                for sec in (1, 2, 60, 61):
                    ts = open_ns + sec * _NS_PER_SEC
                    t_rows.append(
                        f"('{figi}', '{sym}', {ts}::BIGINT, {sec}::INTEGER, true, "
                        f"0::UINTEGER, 0::UINTEGER, {px}::DOUBLE, {px + 0.1}::DOUBLE, "
                        f"{px - 0.1}::DOUBLE, {px}::DOUBLE, 100::BIGINT, {px * 100.0}::DOUBLE, "
                        f"0::BIGINT, 1::UINTEGER, 1::UINTEGER, 0::BIGINT, 0::BIGINT, "
                        f"false, false, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, "
                        f"NULL::BIGINT, NULL::DOUBLE, false)"
                    )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES {", ".join(t_rows)})
                    AS t(
                        composite_figi, ticker, bucket_end_ts, sec_since_open, is_rth,
                        first_sip_offset_ns, last_sip_offset_ns, open, high, low, close,
                        volume, dollar_volume, stale_volume, trade_count, price_eligible_count,
                        odd_lot_volume, iso_volume, has_opening_print, has_closing_print,
                        settled_high_override, settled_low_override, settled_close_override,
                        settled_volume_override, settled_dollar_volume_override,
                        has_later_corrected_trade
                    )
                ) TO {quote_sql_str(str(t1s_path))} ({copy_opts})
                """
            )

            # rth_daily_summary
            sum_path = der_dir / rth_daily_summary_rel_path(day)
            sum_path.parent.mkdir(parents=True, exist_ok=True)
            s_rows = [
                f"(DATE '{day.isoformat()}', '{figi}', '{sym}', false, "
                f"{base_px + sym_idx * 10.0 + 1.0}::DOUBLE, "
                f"{base_px + sym_idx * 10.0 - 1.0}::DOUBLE, "
                f"{base_px + sym_idx * 10.0}::DOUBLE, 400::BIGINT, "
                f"{(base_px + sym_idx * 10.0) * 400.0}::DOUBLE, 0::BIGINT, 0.0::DOUBLE)"
                for sym_idx, (figi, sym) in enumerate(MINI_LAKE_SYMBOLS)
            ]
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES {", ".join(s_rows)})
                    AS t(
                        trading_date, composite_figi, ticker, is_early_close,
                        settled_high, settled_low, settled_close,
                        settled_rth_volume, settled_rth_dollar_volume,
                        settled_closing_auction_volume, settled_closing_auction_dollar_volume
                    )
                ) TO {quote_sql_str(str(sum_path))} ({copy_opts})
                """
            )

            # tod_10s_daily
            tod_path = der_dir / tod_10s_daily_rel_path(day)
            tod_path.parent.mkdir(parents=True, exist_ok=True)
            tod_rows = [
                f"(DATE '{day.isoformat()}', '{figi}', {bin_idx}::SMALLINT, {vol}::BIGINT)"
                for figi, _ in MINI_LAKE_SYMBOLS
                for bin_idx, vol in ((0, 200), (5, 100), (6, 100))
            ]
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES {", ".join(tod_rows)})
                    AS t(trading_date, composite_figi, bin_idx, settled_volume)
                ) TO {quote_sql_str(str(tod_path))} ({copy_opts})
                """
            )

            # ew_sp500_1s
            bm_path = der_dir / ew_benchmark_rel_path(day)
            bm_path.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"""
                COPY (
                    SELECT
                        DATE '{day.isoformat()}' AS trading_date,
                        ({open_ns}::BIGINT + s::BIGINT * {_NS_PER_SEC}::BIGINT) AS bucket_end_ts,
                        s::INTEGER AS sec_since_open,
                        3::UINTEGER AS universe_constituents,
                        3::UINTEGER AS active_constituents,
                        1::UINTEGER AS traded_constituents,
                        0::UINTEGER AS corrected_constituents,
                        0::UINTEGER AS outlier_step_constituents,
                        0.0::DOUBLE AS max_constituent_abs_ret_1s,
                        0.0::DOUBLE AS ew_ret_1s,
                        1.0::DOUBLE AS ew_index,
                        0.0::DOUBLE AS ew_cum_log_ret,
                        1000.0::DOUBLE AS ew_dollar_volume_1s
                    FROM generate_series(1, 23400) AS gs(s)
                ) TO {quote_sql_str(str(bm_path))} ({copy_opts})
                """
            )

            # session_levels
            lvl_path = der_dir / session_levels_rel_path(day)
            lvl_path.parent.mkdir(parents=True, exist_ok=True)
            prev_day = (day - dt.timedelta(days=3 if day.weekday() == 0 else 1)).isoformat()
            l_rows = [
                f"(DATE '{day.isoformat()}', '{figi}', '{sym}', {open_ns}::BIGINT, "
                f"{open_ns + 23400 * _NS_PER_SEC}::BIGINT, 23400::INTEGER, false, "
                f"{day_idx}::SMALLINT, {day_idx}::SMALLINT, {base_px - 1.0}::DOUBLE, "
                f"400.0::DOUBLE, {(base_px - 1.0) * 400.0}::DOUBLE, "
                f"{base_px + 0.5}::DOUBLE, {base_px - 0.5}::DOUBLE, "
                f"DATE '{prev_day}', DATE '{prev_day}', "
                f"{base_px + 1.0}::DOUBLE, {base_px - 1.0}::DOUBLE, "
                f"DATE '{prev_day}', DATE '{prev_day}', "
                f"{base_px + 2.0}::DOUBLE, {base_px - 2.0}::DOUBLE, "
                f"DATE '{prev_day}', DATE '{prev_day}', "
                f"{base_px + 3.0}::DOUBLE, {base_px - 3.0}::DOUBLE, "
                f"DATE '{prev_day}', DATE '{prev_day}', "
                f"NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, "
                f"{day_idx}::SMALLINT, "
                f"NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, "
                f"{day_idx}::SMALLINT, "
                f"NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, "
                f"{day_idx}::SMALLINT, "
                f"0.02::DOUBLE, false)"
                for figi, sym in MINI_LAKE_SYMBOLS
            ]
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES {", ".join(l_rows)})
                    AS t(
                        trading_date, composite_figi, ticker, rth_open_ts_ns, rth_close_ts_ns,
                        session_duration_s, is_early_close, history_td_count,
                        calendar_td_available, prev_close,
                        prev_rth_vol_1td, prev_rth_dollar_vol_1td,
                        high_1td, low_1td, high_1td_date, low_1td_date,
                        high_5td, low_5td, high_5td_date, low_5td_date,
                        high_20td, low_20td, high_20td_date, low_20td_date,
                        high_60td, low_60td, high_60td_date, low_60td_date,
                        avg_rth_vol_5td, std_rth_vol_5td,
                        avg_log_rth_vol_5td, std_log_rth_vol_5td, avg_rth_dollar_vol_5td,
                        vol_sample_days_5td,
                        avg_rth_vol_20td, std_rth_vol_20td,
                        avg_log_rth_vol_20td, std_log_rth_vol_20td, avg_rth_dollar_vol_20td,
                        vol_sample_days_20td,
                        avg_rth_vol_60td, std_rth_vol_60td,
                        avg_log_rth_vol_60td, std_log_rth_vol_60td, avg_rth_dollar_vol_60td,
                        vol_sample_days_60td,
                        avg_range_pct_20td, split_adjusted_any
                    )
                ) TO {quote_sql_str(str(lvl_path))} ({copy_opts})
                """
            )

            # level_touches (1 synthetic event per day)
            sig_ts = open_ns + 60 * _NS_PER_SEC
            eid = f"{day.isoformat()}:BBG000000001:{sig_ts}:high"
            sig_path = sig_dir / level_touches_rel_path(day)
            sig_path.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"""
                COPY (
                    SELECT
                        '{eid}'::VARCHAR AS event_id,
                        DATE '{day.isoformat()}' AS trading_date,
                        'BBG000000001'::VARCHAR AS composite_figi,
                        'AAA'::VARCHAR AS ticker,
                        {sig_ts}::BIGINT AS signal_ts_ns,
                        60::INTEGER AS sec_since_open,
                        'high'::VARCHAR AS level_side,
                        'from_below'::VARCHAR AS approach_side,
                        ['1td_high']::VARCHAR[] AS levels_touched,
                        1::TINYINT AS level_count_touched,
                        1::SMALLINT AS min_window_td,
                        1::SMALLINT AS max_window_td,
                        {base_px + 0.5}::DOUBLE AS primary_level_price,
                        DATE '{prev_day}' AS primary_level_date,
                        1::SMALLINT AS primary_level_age_td,
                        1::SMALLINT AS touch_rank,
                        '{eid}:ep1'::VARCHAR AS episode_id,
                        true AS is_first_touch_max_window,
                        {base_px + 0.4}::DOUBLE AS trigger_open,
                        {base_px + 0.55}::DOUBLE AS trigger_high,
                        {base_px + 0.4}::DOUBLE AS trigger_low,
                        {base_px + 0.5}::DOUBLE AS trigger_close,
                        {base_px + 0.48}::DOUBLE AS trigger_vwap,
                        0.0::DOUBLE AS overshoot_bps,
                        {base_px}::DOUBLE AS rth_open_price,
                        1::INTEGER AS rth_open_sec_since_open,
                        {base_px - 1.0}::DOUBLE AS prev_close,
                        100.0::DOUBLE AS overnight_gap_bps,
                        {base_px + 0.55}::DOUBLE AS intraday_high_so_far,
                        {base_px}::DOUBLE AS intraday_low_so_far,
                        {base_px + 0.2}::DOUBLE AS session_vwap_so_far,
                        30.0::DOUBLE AS dist_from_vwap_bps,
                        0.02::DOUBLE AS avg_range_pct_20td,
                        100::BIGINT AS vol_10s,
                        200::BIGINT AS vol_60s,
                        400::BIGINT AS vol_300s,
                        400::BIGINT AS cum_vol,
                        {(base_px + 0.5) * 200.0}::DOUBLE AS dollar_vol_60s,
                        {(base_px + 0.5) * 400.0}::DOUBLE AS cum_dollar_vol,
                        1::UINTEGER AS trade_count_10s,
                        2::UINTEGER AS trade_count_60s,
                        0.0::DOUBLE AS iso_vol_frac_60s,
                        0.0::DOUBLE AS odd_lot_vol_frac_60s,
                        NULL::DOUBLE AS vol_z_10s_5td,
                        NULL::DOUBLE AS vol_rz_10s_5td,
                        NULL::DOUBLE AS vol_z_60s_5td,
                        NULL::DOUBLE AS vol_rz_60s_5td,
                        NULL::DOUBLE AS vol_z_300s_5td,
                        NULL::DOUBLE AS vol_rz_300s_5td,
                        NULL::DOUBLE AS cum_vol_z_5td,
                        NULL::DOUBLE AS cum_vol_rz_5td,
                        NULL::DOUBLE AS vol_z_10s_20td,
                        NULL::DOUBLE AS vol_rz_10s_20td,
                        NULL::DOUBLE AS vol_z_60s_20td,
                        NULL::DOUBLE AS vol_rz_60s_20td,
                        NULL::DOUBLE AS vol_z_300s_20td,
                        NULL::DOUBLE AS vol_rz_300s_20td,
                        NULL::DOUBLE AS cum_vol_z_20td,
                        NULL::DOUBLE AS cum_vol_rz_20td,
                        NULL::DOUBLE AS vol_z_10s_60td,
                        NULL::DOUBLE AS vol_rz_10s_60td,
                        NULL::DOUBLE AS vol_z_60s_60td,
                        NULL::DOUBLE AS vol_rz_60s_60td,
                        NULL::DOUBLE AS vol_z_300s_60td,
                        NULL::DOUBLE AS vol_rz_300s_60td,
                        NULL::DOUBLE AS cum_vol_z_60td,
                        NULL::DOUBLE AS cum_vol_rz_60td,
                        NULL::DOUBLE AS rvol_60s_20td,
                        NULL::DOUBLE AS cum_rvol_20td,
                        NULL::DOUBLE AS local_burst_10s_vs_300s_z,
                        NULL::DOUBLE AS local_burst_60s_vs_1800s_z,
                        NULL::DOUBLE AS local_burst_60s_ratio,
                        false AS has_later_corrected_trade,
                        {day_idx}::SMALLINT AS history_td_count,
                        false AS split_adjusted_any
                ) TO {quote_sql_str(str(sig_path))} ({copy_opts})
                """
            )

            # level_touches_nbbo
            nbbo_path = sig_dir / nbbo_features_rel_path(day)
            nbbo_path.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"""
                COPY (
                    SELECT
                        '{eid}'::VARCHAR AS event_id,
                        DATE '{day.isoformat()}' AS trading_date,
                        'BBG000000001'::VARCHAR AS composite_figi,
                        'AAA'::VARCHAR AS ticker,
                        {sig_ts}::BIGINT AS signal_ts_ns,
                        {sig_ts}::BIGINT AS quote_bucket_end_ts,
                        {sig_ts - 100_000_000}::BIGINT AS quote_last_sip_ts,
                        100.0::DOUBLE AS quote_age_ms,
                        false AS is_stale_quote,
                        {base_px + 0.49}::DOUBLE AS bid_price,
                        {base_px + 0.51}::DOUBLE AS ask_price,
                        {base_px + 0.50}::DOUBLE AS mid_price,
                        10::UINTEGER AS bid_size,
                        10::UINTEGER AS ask_size,
                        3.98::DOUBLE AS spread_bps,
                        0.0::DOUBLE AS bid_ask_imbalance,
                        0.0::DOUBLE AS trade_vs_mid_bps,
                        0.0::DOUBLE AS level_vs_mid_bps,
                        5::UINTEGER AS quote_updates,
                        false AS is_locked
                ) TO {quote_sql_str(str(nbbo_path))} ({copy_opts})
                """
            )
    finally:
        con.close()

    return root
