"""Build cleaned, causal left-closed `[end-1s, end)` 1-second sparse trade bars and daily rollups.

Outputs:
- `derived/bars/trades_1s/v=3/`
- `derived/rollups/rth_daily_summary/v=1/`
- `derived/rollups/tod_10s_daily/v=1/`

Reads raw `massive/silver/us_stocks_sip/trades_v1/` (read-only) scoped to PIT universe
constituents plus warm-up symbols (`composite_figi`-keyed), applies CTA/UTP SIP condition
filtering, and writes hybrid live-tape + settled 1s bars aligned on `bucket_end_ts`
(`sip_timestamp < bucket_end_ts`) with `quotes_v1`:

- **Primary OHLCV (`open`, `high`, `low`, `close`, `volume`, `dollar_volume`,
  `trade_count`)**: True real-time tape replay. Keeps `correction IN (0, 7, 8)`, restores
  `correction = 1`'s original real-time `(price, size, conditions)` from its matching
  `correction = 12` row (`ticker, id, sequence_number`) at the original `sip_timestamp`, and
  drops late administrative messages `correction IN (10, 11, 12)`.
- **Settled override columns (`settled_high_override`, `settled_low_override`,
  `settled_close_override`, `settled_volume_override`,
  `settled_dollar_volume_override`)**: Populated strictly when
  `has_later_corrected_trade = true` using `correction IN (0, 1)` (with `corr = 1`'s final
  corrected `(price, size, conditions)` and excluding cancelled `corr IN (7, 8)`) so
  prior-day baselines (`session_levels`, `rth_daily_summary`, `tod_10s_daily`) reflect final
  settled prints while current-session triggers remain 100% live-tape realistic.
- **`has_later_corrected_trade`**: Flags buckets containing any `correction IN (1, 7, 8)`
  print for backtest sensitivity auditing.
"""

from __future__ import annotations

import datetime as dt
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

import duckdb
from forup_lake.calendar import (
    NS_PER_SECOND,
    future_trading_days,
    session_info,
)
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import (
    configure_duckdb_from_config,
    parquet_copy_options_from_config,
)
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.manifest import StageReceipt, hash_input_fingerprints
from forup_lake.paths import (
    massive_dataset_rel_path,
    rth_daily_summary_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import StorageBackend, stage_local_input, verify_local_parquet

from derived_market_data.config import DerivedMarketDataConfig

TRADES_1S_STAGE = "trades_1s"
TRADES_1S_SCHEMA_VERSION = 3
TOD_10S_ROLLUP_BIN_WIDTH_S = 10
RAW_TRADES_DATASET = "us_stocks_sip/trades_v1"

# Hard-excluded from BOTH price AND volume (non-volume duplicate auction summaries,
# non-eligible/OOB/summary markers, and cancel/correction/error condition tags).
BASE_EXCLUDED_TRADE_CONDITIONS: tuple[str, ...] = (
    "15",  # Market Center Official Close (updates_volume=false; duplicate summary)
    "16",  # Market Center Official Open (updates_volume=false; duplicate summary)
    "38",  # Corrected Consolidated Close (updates_volume=false; post-close admin)
    "42",  # NonEligible
    "43",  # NonEligible Extended
    "44",  # Cancelled
    "46",  # Correction
    "48",  # As of Correction
    "49",  # As of Cancel
    "50",  # OOB
    "51",  # Summary
    "54",  # Errored
)

# Excluded from price-setting OHLC (non-high/low-updating, stale/out-of-sequence,
# off-market, odd-lot, and multi-leg contingent prints).
PRICE_EXCLUDED_TRADE_CONDITIONS: tuple[str, ...] = (
    "2",   # Average Price Trade (VWAP/TWAP)
    "5",   # Bunched Sold Trade (late)
    "7",   # Cash Sale (non-regular settlement)
    "10",  # Derivatively Priced
    "12",  # Form T / Extended Hours
    "13",  # Extended Hours Sold Out of Sequence
    "20",  # Next Day settlement
    "21",  # Price Variation Trade
    "22",  # Prior Reference Price (>90s stale)
    "29",  # Seller's Option
    "30",  # Sold Last (late)
    "32",  # Sold Out of Sequence
    "33",  # Sold Out of Sequence & Stopped Stock
    "35",  # Stock Option (delta-neutral option leg)
    "37",  # Odd Lot Trade (does not set consolidated high/low/last)
    "52",  # Contingent Trade
    "53",  # Qualified Contingent Trade (QCT)
)

# Excluded from live/timely `volume` (prevents late/stale/contingent FINRA TRF prints
# and non-regular settlement prints from creating fake 10s/60s volume bursts; odd lots '37'
# and ISOs '14' remain included).
# Note: '12' (Form T) is excluded during RTH (`is_rth=true`) and kept during extended hours.
STALE_VOLUME_EXCLUDED_CONDITIONS_ALWAYS: tuple[str, ...] = (
    "2",   # Average Price Trade
    "5",   # Bunched Sold Trade
    "7",   # Cash Sale (non-regular settlement)
    "10",  # Derivatively Priced
    "13",  # Extended Hours Sold Out of Sequence
    "20",  # Next Day settlement
    "21",  # Price Variation Trade
    "22",  # Prior Reference Price
    "29",  # Seller's Option
    "30",  # Sold Last
    "32",  # Sold Out of Sequence
    "33",  # Sold Out of Sequence & Stopped Stock
    "35",  # Stock Option (delta-neutral option leg)
    "52",  # Contingent Trade
    "53",  # Qualified Contingent Trade (QCT)
)

# Off-exchange FINRA TRF (exchange=4) prints reported >2s after participant execution
# carry no late SIP condition code under Rule 6380A; exclude them from timely OHLC/volume.
TRF_EXCHANGE_CODE = 4
TRF_MAX_REPORTING_LAG_NS = 2 * NS_PER_SECOND


@dataclass(frozen=True)
class Trades1sBuildResult:
    trading_date: dt.date
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    receipt: StageReceipt


def _sql_in_list(codes: tuple[str, ...]) -> str:
    return ", ".join(_quote_sql_str(c) for c in codes)


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: DerivedMarketDataConfig, temp_dir: Path
) -> None:
    configure_duckdb_from_config(con, config.parquet, temp_dir, preserve_insertion_order=False)


def _parquet_copy_options(config: DerivedMarketDataConfig) -> str:
    return parquet_copy_options_from_config(config.parquet)


def _stage_trades_input(
    trading_date: dt.date,
    *,
    config: DerivedMarketDataConfig,
    massive_storage: StorageBackend,
    refdata: RefdataSnapshot,
    in_dir: Path,
) -> tuple[Path, list[tuple[str, str]], dict[str, str]]:
    """Verify raw `trades_v1` exists, resolve scoped members, and stage input locally."""
    raw_rel = massive_dataset_rel_path(RAW_TRADES_DATASET, trading_date)
    if not massive_storage.exists(raw_rel):
        raise FileNotFoundError(
            f"Raw trades_v1 not found for {trading_date.isoformat()}: "
            f"{massive_storage.uri_for(raw_rel)}"
        )

    scope_members = refdata.bars_scope_members(
        trading_date,
        warmup_td=config.universe.warmup_td,
        future_days_fn=future_trading_days,
    )
    if not scope_members:
        raise ValueError(
            f"Universe {refdata.universe_id} has zero scoped members on {trading_date.isoformat()}"
        )

    raw_size = massive_storage.file_size(raw_rel) or 0
    input_fps = {
        "trades_v1_size": str(raw_size),
        "memberships_sha256": refdata.memberships_sha256[:16],
    }
    raw_local = stage_local_input(massive_storage, raw_rel, in_dir)
    return raw_local, scope_members, input_fps


def _build_trades_1s_sql(
    raw_sql: str,
    col_names: set[str],
    rth_open_ts_ns: int,
    rth_close_ts_ns: int,
) -> str:
    """Assemble live-tape replay + settled-override DuckDB SQL for `trades_1s`."""
    base_excl = _sql_in_list(BASE_EXCLUDED_TRADE_CONDITIONS)
    price_excl = _sql_in_list(PRICE_EXCLUDED_TRADE_CONDITIONS)
    stale_vol_excl = _sql_in_list(STALE_VOLUME_EXCLUDED_CONDITIONS_ALWAYS)

    has_corr = "correction" in col_names
    has_cond = "conditions" in col_names
    has_id = "id" in col_names
    has_seq = "sequence_number" in col_names
    has_exch = "exchange" in col_names
    has_part_ts = "participant_timestamp" in col_names

    corr_expr = "COALESCE(t.correction, 0::SMALLINT)" if has_corr else "0::SMALLINT"
    cond_expr = "t.conditions" if has_cond else "NULL::VARCHAR"
    id_expr = "t.id" if has_id else "NULL::VARCHAR"
    seq_expr = "COALESCE(t.sequence_number, -1::BIGINT)" if has_seq else "-1::BIGINT"
    exch_expr = "COALESCE(t.exchange::INTEGER, -1::INTEGER)" if has_exch else "-1::INTEGER"
    part_ts_expr = "t.participant_timestamp::BIGINT" if has_part_ts else "NULL::BIGINT"
    close_auction_end_ns = rth_close_ts_ns + 300 * NS_PER_SECOND

    # Dual live + settled streams:
    # - Live stream keeps correction IN (0, 1, 7, 8) (drops late admin 10, 11, 12).
    #   For correction=1 (later corrected), replays original real-time (price, size, conditions)
    #   from matching correction=12 row on (ticker, id, sequence_number).
    # - Settled stream keeps correction IN (0, 1) ONLY (excludes cancelled 7, 8) and uses
    #   correction=1's final corrected (raw_price, raw_size, raw_conditions).
    if has_corr and has_id:
        corr12_cte = f"""
            corr12 AS (
                SELECT
                    m.composite_figi,
                    upper(t.ticker) AS ticker,
                    t.id,
                    {seq_expr} AS seq_key,
                    t.price AS orig_price,
                    t.size AS orig_size,
                    {cond_expr} AS orig_conditions,
                    row_number() OVER (
                        PARTITION BY upper(t.ticker), t.id, {seq_expr}
                        ORDER BY t.sip_timestamp ASC
                    ) AS rn
                FROM read_parquet({raw_sql}) AS t
                INNER JOIN scope_members AS m ON upper(t.ticker) = m.ticker
                WHERE t.correction = 12 AND t.id IS NOT NULL
            ),
            corr12_dedup AS (
                SELECT composite_figi, ticker, id, seq_key,
                       orig_price, orig_size, orig_conditions
                FROM corr12
                WHERE rn = 1
            ),
        """
        corr12_join = """
            LEFT JOIN corr12_dedup AS c12
              ON r.corr = 1
             AND r.ticker = c12.ticker
             AND r.trade_id = c12.id
             AND r.seq_key = c12.seq_key
        """
        live_price_expr = (
            "CASE WHEN r.corr = 1 AND c12.id IS NOT NULL "
            "THEN c12.orig_price ELSE r.raw_price END"
        )
        live_size_expr = (
            "CASE WHEN r.corr = 1 AND c12.id IS NOT NULL "
            "THEN c12.orig_size ELSE r.raw_size END"
        )
        live_cond_expr = (
            "CASE WHEN r.corr = 1 AND c12.id IS NOT NULL "
            "THEN c12.orig_conditions ELSE r.raw_conditions END"
        )
        unmatched_corr1_expr = "(r.corr = 1 AND c12.id IS NULL)"
    else:
        corr12_cte = ""
        corr12_join = ""
        live_price_expr = "r.raw_price"
        live_size_expr = "r.raw_size"
        live_cond_expr = "r.raw_conditions"
        unmatched_corr1_expr = "false"

    def _parse_conds_sql(col_sql: str) -> str:
        return (
            f"CASE WHEN {col_sql} IS NULL OR trim({col_sql}) = '' THEN []::VARCHAR[] "
            f"ELSE list_transform(string_split(trim({col_sql}), ','), "
            f"lambda c: trim(c, ' []')) END"
        )

    stale_trf_expr = (
        f"(r.exchange = {TRF_EXCHANGE_CODE} "
        "AND r.participant_timestamp IS NOT NULL "
        "AND r.participant_timestamp > 0 "
        f"AND (r.sip_timestamp - r.participant_timestamp) > {TRF_MAX_REPORTING_LAG_NS})"
    )

    return f"""
        WITH {corr12_cte}
        raw_scoped AS (
            SELECT
                m.composite_figi,
                m.ticker,
                t.sip_timestamp,
                {seq_expr} AS seq_key,
                {id_expr} AS trade_id,
                {corr_expr} AS corr,
                {exch_expr} AS exchange,
                {part_ts_expr} AS participant_timestamp,
                t.price::DOUBLE AS raw_price,
                t.size::BIGINT AS raw_size,
                {cond_expr} AS raw_conditions
            FROM read_parquet({raw_sql}) AS t
            INNER JOIN scope_members AS m ON upper(t.ticker) = m.ticker
            WHERE t.sip_timestamp IS NOT NULL
              AND {corr_expr} IN (0, 1, 7, 8)
        ),
        replayed AS (
            SELECT
                r.composite_figi,
                r.ticker,
                r.sip_timestamp,
                r.seq_key,
                r.exchange,
                r.participant_timestamp,
                {stale_trf_expr} AS is_stale_trf,
                (r.corr IN (0, 1)) AS is_settled,
                (r.corr IN (1, 7, 8)) AS is_later_corrected,
                {unmatched_corr1_expr} AS is_unmatched_corr1,
                ({live_price_expr})::DOUBLE AS price,
                ({live_size_expr})::BIGINT AS size,
                {live_cond_expr} AS conditions,
                r.raw_price::DOUBLE AS settled_price,
                r.raw_size::BIGINT AS settled_size,
                r.raw_conditions AS settled_conditions,
                ((r.sip_timestamp // {NS_PER_SECOND}) + 1) * {NS_PER_SECOND}
                    AS bucket_end_ts
            FROM raw_scoped AS r
            {corr12_join}
        ),
        tagged AS (
            SELECT
                composite_figi,
                ticker,
                sip_timestamp,
                seq_key,
                is_stale_trf,
                is_settled,
                is_later_corrected,
                is_unmatched_corr1,
                price,
                size,
                settled_price,
                settled_size,
                bucket_end_ts,
                CAST(
                    (bucket_end_ts - {rth_open_ts_ns}) // {NS_PER_SECOND}
                    AS INTEGER
                ) AS sec_since_open,
                (
                    bucket_end_ts > {rth_open_ts_ns}
                    AND bucket_end_ts <= {rth_close_ts_ns}
                ) AS is_rth,
                {_parse_conds_sql('conditions')} AS cond_list,
                {_parse_conds_sql('settled_conditions')} AS settled_cond_list
            FROM replayed
            WHERE (isfinite(price) AND price > 0 AND size > 0)
               OR (
                   is_settled
                   AND isfinite(settled_price)
                   AND settled_price > 0
                   AND settled_size > 0
               )
        ),
        classified AS (
            SELECT
                composite_figi,
                ticker,
                sip_timestamp,
                seq_key,
                is_stale_trf,
                is_settled,
                is_later_corrected,
                is_unmatched_corr1,
                price,
                size,
                settled_price,
                settled_size,
                bucket_end_ts,
                sec_since_open,
                is_rth,
                (
                    isfinite(price) AND price > 0 AND size > 0
                    AND (
                        len(cond_list) = 0
                        OR NOT list_bool_or(
                            list_transform(cond_list, lambda c: c IN ({base_excl}))
                        )
                    )
                ) AS pass_base,
                (
                    len(cond_list) = 0
                    OR NOT list_bool_or(
                        list_transform(cond_list, lambda c: c IN ({price_excl}))
                    )
                ) AS pass_price_cond,
                (
                    len(cond_list) = 0
                    OR NOT list_bool_or(
                        list_transform(cond_list, lambda c: c IN ({stale_vol_excl}))
                    )
                ) AS pass_stale_vol_cond,
                list_contains(cond_list, '12') AS has_form_t,
                list_contains(cond_list, '37') AS has_odd_lot,
                list_contains(cond_list, '14') AS has_iso,
                (
                    list_contains(cond_list, '17')
                    OR list_contains(cond_list, '25')
                ) AS has_open_cond,
                (
                    list_contains(cond_list, '8')
                    OR list_contains(cond_list, '19')
                ) AS has_close_cond,
                (
                    is_settled
                    AND isfinite(settled_price) AND settled_price > 0 AND settled_size > 0
                    AND (
                        len(settled_cond_list) = 0
                        OR NOT list_bool_or(
                            list_transform(settled_cond_list, lambda c: c IN ({base_excl}))
                        )
                    )
                ) AS settled_pass_base,
                (
                    len(settled_cond_list) = 0
                    OR NOT list_bool_or(
                        list_transform(settled_cond_list, lambda c: c IN ({price_excl}))
                    )
                ) AS settled_pass_price_cond,
                (
                    len(settled_cond_list) = 0
                    OR NOT list_bool_or(
                        list_transform(settled_cond_list, lambda c: c IN ({stale_vol_excl}))
                    )
                ) AS settled_pass_stale_vol_cond,
                list_contains(settled_cond_list, '12') AS settled_has_form_t,
                (
                    list_contains(settled_cond_list, '8')
                    OR list_contains(settled_cond_list, '19')
                ) AS settled_has_close_cond
            FROM tagged
        ),
        eligible AS (
            SELECT
                composite_figi,
                ticker,
                sip_timestamp,
                seq_key,
                is_settled,
                is_later_corrected,
                is_unmatched_corr1,
                price,
                size,
                settled_price,
                settled_size,
                bucket_end_ts,
                sec_since_open,
                is_rth,
                pass_base,
                (pass_base AND pass_price_cond AND NOT is_stale_trf) AS is_price_eligible,
                (
                    pass_base
                    AND pass_stale_vol_cond
                    AND NOT is_stale_trf
                    AND (NOT is_rth OR NOT has_form_t)
                ) AS is_live_vol_eligible,
                (
                    settled_pass_base
                    AND settled_pass_price_cond
                    AND NOT is_stale_trf
                ) AS is_settled_price_eligible,
                (
                    settled_pass_base
                    AND settled_pass_stale_vol_cond
                    AND NOT is_stale_trf
                    AND (NOT is_rth OR NOT settled_has_form_t)
                ) AS is_settled_vol_eligible,
                (
                    settled_pass_base
                    AND settled_pass_price_cond
                    AND NOT is_stale_trf
                    AND settled_has_close_cond
                    AND sip_timestamp >= {rth_open_ts_ns}
                    AND sip_timestamp <= {close_auction_end_ns}
                ) AS is_settled_closing_auction,
                has_odd_lot,
                has_iso,
                has_open_cond,
                has_close_cond
            FROM classified
            WHERE pass_base OR settled_pass_base
        ),
        agg AS (
            SELECT
                composite_figi,
                ticker,
                bucket_end_ts,
                sec_since_open,
                is_rth,
                min(sip_timestamp) FILTER (WHERE is_price_eligible) AS first_sip_ts,
                max(sip_timestamp) FILTER (WHERE is_price_eligible) AS last_sip_ts,
                arg_min(
                    price,
                    struct_pack(ts := sip_timestamp, seq := seq_key)
                ) FILTER (WHERE is_price_eligible) AS open,
                max(price) FILTER (WHERE is_price_eligible) AS high,
                min(price) FILTER (WHERE is_price_eligible) AS low,
                arg_max(
                    price,
                    struct_pack(ts := sip_timestamp, seq := seq_key)
                ) FILTER (WHERE is_price_eligible) AS close,
                COALESCE(
                    SUM(size) FILTER (WHERE is_live_vol_eligible), 0
                )::BIGINT AS volume,
                COALESCE(
                    SUM(price * size) FILTER (WHERE is_live_vol_eligible), 0.0
                )::DOUBLE AS dollar_volume,
                COALESCE(SUM(size) FILTER (WHERE pass_base), 0)::BIGINT AS total_volume,
                (COUNT(*) FILTER (WHERE is_live_vol_eligible))::UINTEGER AS trade_count,
                (COUNT(*) FILTER (WHERE is_price_eligible))::UINTEGER
                    AS price_eligible_count,
                COALESCE(
                    SUM(size) FILTER (WHERE is_live_vol_eligible AND has_odd_lot), 0
                )::BIGINT AS odd_lot_volume,
                COALESCE(
                    SUM(size) FILTER (WHERE is_live_vol_eligible AND has_iso), 0
                )::BIGINT AS iso_volume,
                COALESCE(
                    bool_or(is_price_eligible AND has_open_cond), false
                ) AS has_opening_print,
                COALESCE(
                    bool_or(is_price_eligible AND has_close_cond), false
                ) AS has_closing_print,
                max(settled_price) FILTER (
                    WHERE is_settled_price_eligible
                ) AS settled_high,
                min(settled_price) FILTER (
                    WHERE is_settled_price_eligible
                ) AS settled_low,
                arg_max(
                    settled_price,
                    struct_pack(ts := sip_timestamp, seq := seq_key)
                ) FILTER (
                    WHERE is_settled_price_eligible
                ) AS settled_close,
                COALESCE(
                    SUM(settled_size) FILTER (WHERE is_settled_vol_eligible), 0
                )::BIGINT AS settled_volume,
                COALESCE(
                    SUM(settled_price * settled_size) FILTER (WHERE is_settled_vol_eligible), 0.0
                )::DOUBLE AS settled_dollar_volume,
                arg_max(
                    settled_price,
                    struct_pack(sz := settled_size, ts := sip_timestamp, seq := seq_key)
                ) FILTER (
                    WHERE is_settled_closing_auction
                ) AS settled_closing_auction_price,
                max(settled_size) FILTER (
                    WHERE is_settled_closing_auction
                ) AS settled_closing_auction_size,
                arg_max(
                    sip_timestamp,
                    struct_pack(sz := settled_size, ts := sip_timestamp, seq := seq_key)
                ) FILTER (
                    WHERE is_settled_closing_auction
                ) AS settled_closing_auction_ts,
                COALESCE(
                    SUM(settled_size) FILTER (
                        WHERE is_settled_closing_auction AND NOT is_rth
                    ),
                    0
                )::BIGINT AS settled_closing_auction_post_vol,
                COALESCE(
                    SUM(settled_price * settled_size) FILTER (
                        WHERE is_settled_closing_auction AND NOT is_rth
                    ),
                    0.0
                )::DOUBLE AS settled_closing_auction_post_dvol,
                COALESCE(bool_or(is_later_corrected), false) AS has_later_corrected_trade,
                (COUNT(*) FILTER (WHERE is_unmatched_corr1))::BIGINT AS unmatched_corr1_count
            FROM eligible
            GROUP BY composite_figi, ticker, bucket_end_ts, sec_since_open, is_rth
        )
        SELECT
            composite_figi,
            ticker,
            bucket_end_ts,
            sec_since_open,
            is_rth,
            CAST(
                first_sip_ts - (bucket_end_ts - {NS_PER_SECOND}) AS UINTEGER
            ) AS first_sip_offset_ns,
            CAST(
                last_sip_ts - (bucket_end_ts - {NS_PER_SECOND}) AS UINTEGER
            ) AS last_sip_offset_ns,
            open,
            high,
            low,
            close,
            volume,
            dollar_volume,
            (total_volume - volume)::BIGINT AS stale_volume,
            trade_count,
            price_eligible_count,
            odd_lot_volume,
            iso_volume,
            has_opening_print,
            has_closing_print,
            CASE WHEN has_later_corrected_trade THEN settled_high END
                AS settled_high_override,
            CASE WHEN has_later_corrected_trade THEN settled_low END
                AS settled_low_override,
            CASE WHEN has_later_corrected_trade THEN settled_close END
                AS settled_close_override,
            CASE WHEN has_later_corrected_trade THEN settled_volume END
                AS settled_volume_override,
            CASE WHEN has_later_corrected_trade THEN settled_dollar_volume END
                AS settled_dollar_volume_override,
            has_later_corrected_trade,
            settled_dollar_volume,
            settled_closing_auction_price,
            settled_closing_auction_size,
            settled_closing_auction_ts,
            settled_closing_auction_post_vol,
            settled_closing_auction_post_dvol,
            unmatched_corr1_count
        FROM agg
        ORDER BY composite_figi, bucket_end_ts
    """


def _build_trades_1s_sql_and_write(
    con: duckdb.DuckDBPyConnection,
    *,
    raw_local: Path,
    out_local: Path,
    scope_members: list[tuple[str, str]],
    rth_open_ts_ns: int,
    rth_close_ts_ns: int,
    copy_opts: str,
) -> tuple[int, int, int]:
    """Materialize `bars_agg`, write canonical `trades_1s.parquet`, and return audit counts."""
    con.execute("CREATE TEMP TABLE scope_members (composite_figi VARCHAR, ticker VARCHAR)")
    con.executemany(
        "INSERT INTO scope_members VALUES (?, ?)",
        [(figi, sym) for figi, sym in scope_members],
    )
    raw_sql = _quote_sql_str(str(raw_local))
    cols_info = con.execute(f"DESCRIBE SELECT * FROM read_parquet({raw_sql})").fetchall()
    col_names = {str(r[0]) for r in cols_info}

    select_sql = _build_trades_1s_sql(raw_sql, col_names, rth_open_ts_ns, rth_close_ts_ns)
    con.execute(f"CREATE OR REPLACE TEMP TABLE bars_agg AS {select_sql}")

    con.execute(
        f"""
        COPY (
            SELECT
                composite_figi,
                ticker,
                bucket_end_ts,
                sec_since_open,
                is_rth,
                first_sip_offset_ns,
                last_sip_offset_ns,
                open,
                high,
                low,
                close,
                volume,
                dollar_volume,
                stale_volume,
                trade_count,
                price_eligible_count,
                odd_lot_volume,
                iso_volume,
                has_opening_print,
                has_closing_print,
                settled_high_override,
                settled_low_override,
                settled_close_override,
                settled_volume_override,
                settled_dollar_volume_override,
                has_later_corrected_trade
            FROM bars_agg
            ORDER BY composite_figi, bucket_end_ts
        ) TO {_quote_sql_str(str(out_local))} ({copy_opts})
        """
    )

    ok, reason = verify_local_parquet(out_local)
    if not ok:
        raise OSError(f"Generated trades_1s failed verification ({reason}): {out_local}")

    row = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT composite_figi),
            COALESCE(SUM(unmatched_corr1_count), 0)
        FROM bars_agg
        """
    ).fetchone()
    assert row is not None
    row_count, distinct_inst, unmatched_corr1 = row
    return int(row_count), int(distinct_inst), int(unmatched_corr1)


def _emit_daily_rollups(
    con: duckdb.DuckDBPyConnection,
    *,
    trading_date: dt.date,
    is_early_close: bool,
    session_duration_s: int,
    tmp: Path,
    copy_opts: str,
) -> tuple[Path, Path]:
    """Build and verify settled `rth_daily_summary` and `tod_10s_daily` rollups from `bars_agg`."""
    rth_summary_local = tmp / "rth_daily_summary.parquet"
    tod_10s_local = tmp / "tod_10s_daily.parquet"

    sh_expr = "CASE WHEN has_later_corrected_trade THEN settled_high_override ELSE high END"
    sl_expr = "CASE WHEN has_later_corrected_trade THEN settled_low_override ELSE low END"
    sc_expr = "CASE WHEN has_later_corrected_trade THEN settled_close_override ELSE close END"
    sv_expr = (
        "CASE WHEN has_later_corrected_trade "
        "THEN COALESCE(settled_volume_override, 0) ELSE volume END"
    )

    rth_summary_sql = f"""
        WITH per_figi AS (
            SELECT
                composite_figi,
                arg_max(ticker, bucket_end_ts) FILTER (WHERE is_rth) AS ticker,
                max({sh_expr}) FILTER (WHERE is_rth) AS raw_settled_high,
                min({sl_expr}) FILTER (WHERE is_rth) AS raw_settled_low,
                COALESCE(
                    arg_max(
                        settled_closing_auction_price,
                        struct_pack(
                            sz := settled_closing_auction_size,
                            ts := settled_closing_auction_ts
                        )
                    ) FILTER (
                        WHERE settled_closing_auction_price IS NOT NULL
                    ),
                    arg_max({sc_expr}, bucket_end_ts) FILTER (
                        WHERE is_rth AND ({sc_expr}) IS NOT NULL
                    )
                ) AS settled_close,
                COALESCE(SUM({sv_expr}) FILTER (WHERE is_rth), 0)::BIGINT AS continuous_rth_volume,
                COALESCE(SUM(settled_dollar_volume) FILTER (WHERE is_rth), 0.0)::DOUBLE
                    AS continuous_rth_dollar_volume,
                COALESCE(SUM(settled_closing_auction_post_vol), 0)::BIGINT
                    AS settled_closing_auction_volume,
                COALESCE(SUM(settled_closing_auction_post_dvol), 0.0)::DOUBLE
                    AS settled_closing_auction_dollar_volume
            FROM bars_agg
            GROUP BY composite_figi
            HAVING max({sh_expr}) FILTER (WHERE is_rth) IS NOT NULL
               AND min({sl_expr}) FILTER (WHERE is_rth) IS NOT NULL
        )
        SELECT
            DATE '{trading_date.isoformat()}' AS trading_date,
            composite_figi,
            ticker,
            {str(is_early_close).upper()} AS is_early_close,
            GREATEST(
                raw_settled_high, COALESCE(settled_close, raw_settled_high)
            ) AS settled_high,
            LEAST(
                raw_settled_low, COALESCE(settled_close, raw_settled_low)
            ) AS settled_low,
            settled_close,
            (continuous_rth_volume + settled_closing_auction_volume)::BIGINT
                AS settled_rth_volume,
            (continuous_rth_dollar_volume + settled_closing_auction_dollar_volume)::DOUBLE
                AS settled_rth_dollar_volume,
            settled_closing_auction_volume,
            settled_closing_auction_dollar_volume
        FROM per_figi
        ORDER BY composite_figi
    """
    con.execute(
        f"COPY ({rth_summary_sql}) TO {_quote_sql_str(str(rth_summary_local))} ({copy_opts})"
    )
    ok_sum, reason_sum = verify_local_parquet(rth_summary_local)
    if not ok_sum:
        raise OSError(
            f"Generated rth_daily_summary failed verification ({reason_sum}): {rth_summary_local}"
        )

    rth_sum_sql = _quote_sql_str(str(rth_summary_local))
    tod_10s_sql = f"""
        SELECT
            DATE '{trading_date.isoformat()}' AS trading_date,
            b.composite_figi,
            CAST((b.sec_since_open - 1) // {TOD_10S_ROLLUP_BIN_WIDTH_S} AS SMALLINT) AS bin_idx,
            COALESCE(SUM(
                CASE WHEN b.has_later_corrected_trade
                    THEN COALESCE(b.settled_volume_override, 0) ELSE b.volume END
            ), 0)::BIGINT AS settled_volume
        FROM bars_agg AS b
        SEMI JOIN read_parquet({rth_sum_sql}) AS rs
          ON b.composite_figi = rs.composite_figi
        WHERE b.is_rth
          AND b.sec_since_open >= 1
          AND b.sec_since_open <= {session_duration_s}
        GROUP BY b.composite_figi, bin_idx
        ORDER BY b.composite_figi, bin_idx
    """
    con.execute(f"COPY ({tod_10s_sql}) TO {_quote_sql_str(str(tod_10s_local))} ({copy_opts})")
    ok_tod, reason_tod = verify_local_parquet(tod_10s_local)
    if not ok_tod:
        raise OSError(
            f"Generated tod_10s_daily failed verification ({reason_tod}): {tod_10s_local}"
        )
    return rth_summary_local, tod_10s_local


def _verify_and_upload_bar_artifacts(
    derived_storage: StorageBackend,
    *,
    trading_date: dt.date,
    out_local: Path,
    rth_summary_local: Path,
    tod_10s_local: Path,
) -> tuple[str, int, int, int]:
    """Upload companion rollups before `trades_1s` so receipts only commit when all 3 exist."""
    for local_path, dataset_id in (
        (rth_summary_local, "derived.rollups.rth_daily_summary"),
        (tod_10s_local, "derived.rollups.tod_10s_daily"),
        (out_local, "derived.bars.trades_1s"),
    ):
        schema_errors = validate_parquet_schema(local_path, dataset_id)
        if schema_errors:
            raise ValueError(f"{dataset_id} schema mismatch: {'; '.join(schema_errors)}")
    out_size = os.path.getsize(out_local)
    rth_summary_size = os.path.getsize(rth_summary_local)
    tod_10s_size = os.path.getsize(tod_10s_local)
    derived_storage.upload_file(rth_summary_local, rth_daily_summary_rel_path(trading_date))
    derived_storage.upload_file(tod_10s_local, tod_10s_daily_rel_path(trading_date))
    output_uri = derived_storage.upload_file(out_local, trades_1s_rel_path(trading_date))
    return output_uri, int(out_size), int(rth_summary_size), int(tod_10s_size)


def build_trades_1s_for_date(
    trading_date: dt.date,
    *,
    config: DerivedMarketDataConfig,
    massive_storage: StorageBackend,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    scratch_root: Path | None = None,
) -> Trades1sBuildResult:
    """Build and upload `derived/bars/trades_1s/v=3/` and daily rollups for one trading date."""
    sess = session_info(trading_date)
    config_hash = config.stage_config_hash(TRADES_1S_STAGE)
    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )

    with tempfile.TemporaryDirectory(prefix="dmd_bars_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        raw_local, scope_members, input_fps = _stage_trades_input(
            trading_date,
            config=config,
            massive_storage=massive_storage,
            refdata=refdata,
            in_dir=tmp / "in",
        )
        out_local = tmp / "trades_1s.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)
        copy_opts = _parquet_copy_options(config)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            row_count, distinct_inst, unmatched_corr1 = _build_trades_1s_sql_and_write(
                con,
                raw_local=raw_local,
                out_local=out_local,
                scope_members=scope_members,
                rth_open_ts_ns=sess.rth_open_ts_ns,
                rth_close_ts_ns=sess.rth_close_ts_ns,
                copy_opts=copy_opts,
            )
            rth_summary_local, tod_10s_local = _emit_daily_rollups(
                con,
                trading_date=trading_date,
                is_early_close=sess.is_early_close,
                session_duration_s=sess.session_duration_s,
                tmp=tmp,
                copy_opts=copy_opts,
            )
        finally:
            con.close()

        output_uri, out_size, rth_summary_size, tod_10s_size = _verify_and_upload_bar_artifacts(
            derived_storage,
            trading_date=trading_date,
            out_local=out_local,
            rth_summary_local=rth_summary_local,
            tod_10s_local=tod_10s_local,
        )

    receipt = StageReceipt(
        stage=TRADES_1S_STAGE,
        trading_date=trading_date.isoformat(),
        schema_version=TRADES_1S_SCHEMA_VERSION,
        config_hash=config_hash,
        inputs_hash=hash_input_fingerprints(input_fps),
        input_fingerprints=input_fps,
        output_uri=output_uri,
        output_size_bytes=out_size,
        row_count=row_count,
        distinct_instruments=distinct_inst,
        built_at_utc=dt.datetime.now(dt.UTC).isoformat(),
        extra={
            "universe_id": refdata.universe_id,
            "scoped_symbols": len(scope_members),
            "is_early_close": sess.is_early_close,
            "session_duration_s": sess.session_duration_s,
            "rth_daily_summary_size_bytes": rth_summary_size,
            "tod_10s_daily_size_bytes": tod_10s_size,
            "unmatched_corr1_trades": unmatched_corr1,
        },
    )
    return Trades1sBuildResult(
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=out_size,
        row_count=row_count,
        distinct_instruments=distinct_inst,
        receipt=receipt,
    )
