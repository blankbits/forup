"""Stage 1A: Build cleaned, causal right-closed 1-second sparse trade bars (`trades_1s`).

Reads raw `massive/silver/us_stocks_sip/trades_v1/` (read-only) scoped to PIT universe
constituents plus warm-up symbols (`composite_figi`-keyed), applies CTA/UTP SIP condition
filtering, and writes hybrid live-tape + settled 1s bars aligned on `bucket_end_ts` with
`quotes_v1`:

- **Primary OHLCV (`open`, `high`, `low`, `close`, `vwap`, `volume`, `dollar_volume`,
  `trade_count`)**: True real-time tape replay. Keeps `correction IN (0, 7, 8)`, restores
  `correction = 1`'s original real-time `(price, size, conditions)` from its matching
  `correction = 12` row (`ticker, id, sequence_number`) at the original `sip_timestamp`, and
  drops late administrative messages `correction IN (10, 11, 12)`.
- **Settled columns (`settled_high`, `settled_low`, `settled_close`, `settled_volume`)**:
  Computed strictly from `correction IS NULL OR correction = 0` so prior-day baselines
  (`session_levels`, `tod_volume_profiles`) stay free of cancelled fat-finger prints while
  current-session triggers remain 100% live-tape realistic.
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

from candidate_pipeline.calendar import NS_PER_SECOND, STANDARD_RTH_DURATION_S, session_info
from candidate_pipeline.config import PipelineConfig
from candidate_pipeline.manifest import StageReceipt, hash_input_fingerprints
from candidate_pipeline.storage import (
    StorageBackend,
    massive_dataset_rel_path,
    rth_daily_summary_rel_path,
    stage_local_input,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
    verify_local_parquet,
)
from candidate_pipeline.universe import RefdataSnapshot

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
# from creating fake 10s/60s volume bursts; odd lots '37' and ISOs '14' remain included).
# Note: '12' (Form T) is excluded during RTH (`is_rth=true`) and kept during extended hours.
STALE_VOLUME_EXCLUDED_CONDITIONS_ALWAYS: tuple[str, ...] = (
    "2",   # Average Price Trade
    "5",   # Bunched Sold Trade
    "10",  # Derivatively Priced
    "13",  # Extended Hours Sold Out of Sequence
    "21",  # Price Variation Trade
    "22",  # Prior Reference Price
    "30",  # Sold Last
    "32",  # Sold Out of Sequence
    "33",  # Sold Out of Sequence & Stopped Stock
    "52",  # Contingent Trade
    "53",  # Qualified Contingent Trade (QCT)
)


@dataclass(frozen=True)
class Trades1sBuildResult:
    trading_date: dt.date
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    receipt: StageReceipt


def _quote_sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_in_list(codes: tuple[str, ...]) -> str:
    return ", ".join(_quote_sql_str(c) for c in codes)


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: PipelineConfig, temp_dir: Path
) -> None:
    con.execute(f"SET memory_limit = {_quote_sql_str(config.parquet.duckdb_memory_limit)}")
    con.execute(f"SET threads = {max(1, int(config.parquet.duckdb_threads))}")
    con.execute(f"SET temp_directory = {_quote_sql_str(str(temp_dir))}")
    con.execute("SET preserve_insertion_order = false")


def _parquet_copy_options(config: PipelineConfig) -> str:
    opts = [
        "FORMAT PARQUET",
        f"PARQUET_VERSION {config.parquet.parquet_version.upper()}",
        f"COMPRESSION {_quote_sql_str(config.parquet.compression.upper())}",
        f"ROW_GROUP_SIZE {int(config.parquet.row_group_size)}",
    ]
    if config.parquet.compression.upper() == "ZSTD":
        opts.append(f"COMPRESSION_LEVEL {int(config.parquet.compression_level)}")
    return ", ".join(opts)


def build_trades_1s_for_date(
    trading_date: dt.date,
    *,
    config: PipelineConfig,
    massive_storage: StorageBackend,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    scratch_root: Path | None = None,
) -> Trades1sBuildResult:
    """Build and upload `derived/bars_1s/trades_1s/` for a single trading date."""
    raw_rel = massive_dataset_rel_path(RAW_TRADES_DATASET, trading_date)
    if not massive_storage.exists(raw_rel):
        raise FileNotFoundError(
            f"Raw trades_v1 not found for {trading_date.isoformat()}: "
            f"{massive_storage.uri_for(raw_rel)}"
        )

    sess = session_info(trading_date)
    scope_members = refdata.bars_scope_members(
        trading_date, warmup_td=config.universe.warmup_td
    )
    if not scope_members:
        raise ValueError(
            f"Universe {refdata.universe_id} has zero scoped members on {trading_date.isoformat()}"
        )

    out_rel = trades_1s_rel_path(trading_date)
    raw_size = massive_storage.file_size(raw_rel) or 0
    input_fps = {
        "trades_v1_size": str(raw_size),
        "memberships_sha256": refdata.memberships_sha256[:16],
    }
    inputs_hash = hash_input_fingerprints(input_fps)
    config_hash = config.stage_config_hash(TRADES_1S_STAGE)

    base_excl = _sql_in_list(BASE_EXCLUDED_TRADE_CONDITIONS)
    price_excl = _sql_in_list(PRICE_EXCLUDED_TRADE_CONDITIONS)
    stale_vol_excl = _sql_in_list(STALE_VOLUME_EXCLUDED_CONDITIONS_ALWAYS)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="cp_bars_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        raw_local = stage_local_input(massive_storage, raw_rel, tmp / "in")
        out_local = tmp / "trades_1s.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            con.execute(
                "CREATE TEMP TABLE scope_members (composite_figi VARCHAR, ticker VARCHAR)"
            )
            con.executemany(
                "INSERT INTO scope_members VALUES (?, ?)",
                [(figi, sym) for figi, sym in scope_members],
            )

            # Inspect available columns in raw trades_v1 so optional columns never break.
            raw_sql = _quote_sql_str(str(raw_local))
            cols_info = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet({raw_sql})"
            ).fetchall()
            col_names = {str(r[0]) for r in cols_info}

            has_corr = "correction" in col_names
            has_cond = "conditions" in col_names
            has_id = "id" in col_names
            has_seq = "sequence_number" in col_names

            corr_expr = "COALESCE(t.correction, 0::SMALLINT)" if has_corr else "0::SMALLINT"
            cond_expr = "t.conditions" if has_cond else "NULL::VARCHAR"
            id_expr = "t.id" if has_id else "NULL::VARCHAR"
            seq_expr = "COALESCE(t.sequence_number, -1::BIGINT)" if has_seq else "-1::BIGINT"

            # Reconstruct live-tape stream:
            # - Keep correction IN (0, 1, 7, 8) (drop late admin records 10, 11, 12).
            # - For correction=1 (later corrected), swap in original real-time
            #   (price, size, conditions) from matching correction=12 row on (ticker, id, seq).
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
                    "CASE WHEN r.corr = 1 AND c12.orig_price IS NOT NULL "
                    "THEN c12.orig_price ELSE r.raw_price END"
                )
                live_size_expr = (
                    "CASE WHEN r.corr = 1 AND c12.orig_size IS NOT NULL "
                    "THEN c12.orig_size ELSE r.raw_size END"
                )
                live_cond_expr = (
                    "CASE WHEN r.corr = 1 AND c12.id IS NOT NULL "
                    "THEN c12.orig_conditions ELSE r.raw_conditions END"
                )
            else:
                corr12_cte = ""
                corr12_join = ""
                live_price_expr = "r.raw_price"
                live_size_expr = "r.raw_size"
                live_cond_expr = "r.raw_conditions"

            select_sql = f"""
                WITH {corr12_cte}
                raw_scoped AS (
                    SELECT
                        m.composite_figi,
                        m.ticker,
                        t.sip_timestamp,
                        {seq_expr} AS seq_key,
                        {id_expr} AS trade_id,
                        {corr_expr} AS corr,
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
                        (r.corr = 0) AS is_settled,
                        (r.corr IN (1, 7, 8)) AS is_later_corrected,
                        ({live_price_expr})::DOUBLE AS price,
                        ({live_size_expr})::BIGINT AS size,
                        {live_cond_expr} AS conditions,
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
                        is_settled,
                        is_later_corrected,
                        price,
                        size,
                        bucket_end_ts,
                        CAST(
                            (bucket_end_ts - {sess.rth_open_ts_ns}) // {NS_PER_SECOND}
                            AS INTEGER
                        ) AS sec_since_open,
                        (
                            bucket_end_ts > {sess.rth_open_ts_ns}
                            AND bucket_end_ts <= {sess.rth_close_ts_ns}
                        ) AS is_rth,
                        CASE
                            WHEN conditions IS NULL OR trim(conditions) = '' THEN []::VARCHAR[]
                            ELSE list_transform(
                                string_split(trim(conditions), ','),
                                lambda c: trim(c, ' []')
                            )
                        END AS cond_list
                    FROM replayed
                    WHERE price > 0 AND size > 0
                ),
                classified AS (
                    SELECT
                        composite_figi,
                        ticker,
                        sip_timestamp,
                        seq_key,
                        is_settled,
                        is_later_corrected,
                        price,
                        size,
                        bucket_end_ts,
                        sec_since_open,
                        is_rth,
                        (
                            len(cond_list) = 0
                            OR NOT list_bool_or(
                                list_transform(cond_list, lambda c: c IN ({base_excl}))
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
                        ) AS has_close_cond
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
                        price,
                        size,
                        bucket_end_ts,
                        sec_since_open,
                        is_rth,
                        (pass_base AND pass_price_cond) AS is_price_eligible,
                        (
                            pass_base
                            AND pass_stale_vol_cond
                            AND (NOT is_rth OR NOT has_form_t)
                        ) AS is_live_vol_eligible,
                        has_odd_lot,
                        has_iso,
                        has_open_cond,
                        has_close_cond
                    FROM classified
                    WHERE pass_base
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
                        COALESCE(SUM(size), 0)::BIGINT AS total_volume,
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
                        max(price) FILTER (
                            WHERE is_settled AND is_price_eligible
                        ) AS settled_high,
                        min(price) FILTER (
                            WHERE is_settled AND is_price_eligible
                        ) AS settled_low,
                        arg_max(
                            price,
                            struct_pack(ts := sip_timestamp, seq := seq_key)
                        ) FILTER (
                            WHERE is_settled AND is_price_eligible
                        ) AS settled_close,
                        COALESCE(
                            SUM(size) FILTER (WHERE is_settled AND is_live_vol_eligible), 0
                        )::BIGINT AS settled_volume,
                        COALESCE(bool_or(is_later_corrected), false) AS has_later_corrected_trade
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
                    has_later_corrected_trade
                FROM agg
                ORDER BY composite_figi, bucket_end_ts
            """

            copy_opts = _parquet_copy_options(config)
            con.execute(
                f"COPY ({select_sql}) TO {_quote_sql_str(str(out_local))} ({copy_opts})"
            )

            ok, reason = verify_local_parquet(out_local)
            if not ok:
                raise OSError(f"Generated trades_1s failed verification ({reason}): {out_local}")

            out_sql = _quote_sql_str(str(out_local))
            row_count, distinct_inst = con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT composite_figi) FROM read_parquet({out_sql})"
            ).fetchone()

            # Build lightweight settled daily rollups so Stage 1B/1C avoid reading 60d of 1s.
            rth_summary_local = tmp / "rth_daily_summary.parquet"
            tod_10s_local = tmp / "tod_10s_daily.parquet"

            sh_expr = (
                "CASE WHEN has_later_corrected_trade THEN settled_high_override ELSE high END"
            )
            sl_expr = (
                "CASE WHEN has_later_corrected_trade THEN settled_low_override ELSE low END"
            )
            sc_expr = (
                "CASE WHEN has_later_corrected_trade THEN settled_close_override ELSE close END"
            )
            sv_expr = (
                "CASE WHEN has_later_corrected_trade "
                "THEN COALESCE(settled_volume_override, 0) ELSE volume END"
            )

            rth_summary_sql = f"""
                SELECT
                    DATE '{trading_date.isoformat()}' AS trading_date,
                    composite_figi,
                    arg_max(ticker, bucket_end_ts) AS ticker,
                    {str(sess.is_early_close).upper()} AS is_early_close,
                    max({sh_expr}) AS settled_high,
                    min({sl_expr}) AS settled_low,
                    arg_max({sc_expr}, bucket_end_ts) FILTER (
                        WHERE ({sc_expr}) IS NOT NULL
                    ) AS settled_close,
                    COALESCE(SUM({sv_expr}), 0)::BIGINT AS settled_rth_volume,
                    COALESCE(
                        SUM(
                            CASE
                                WHEN volume > 0
                                THEN dollar_volume * (({sv_expr})::DOUBLE / volume)
                                ELSE 0.0
                            END
                        ),
                        0.0
                    )::DOUBLE AS settled_rth_dollar_volume
                FROM read_parquet({out_sql})
                WHERE is_rth
                GROUP BY composite_figi
                HAVING max({sh_expr}) IS NOT NULL AND min({sl_expr}) IS NOT NULL
                ORDER BY composite_figi
            """
            con.execute(
                f"COPY ({rth_summary_sql}) TO {_quote_sql_str(str(rth_summary_local))} "
                f"({copy_opts})"
            )
            ok_sum, reason_sum = verify_local_parquet(rth_summary_local)
            if not ok_sum:
                raise OSError(
                    f"Generated rth_daily_summary failed verification ({reason_sum}): "
                    f"{rth_summary_local}"
                )

            tod_10s_sql = f"""
                SELECT
                    DATE '{trading_date.isoformat()}' AS trading_date,
                    composite_figi,
                    CAST((sec_since_open - 1) // {TOD_10S_ROLLUP_BIN_WIDTH_S} AS SMALLINT)
                        AS bin_idx,
                    COALESCE(SUM({sv_expr}), 0)::BIGINT AS settled_volume
                FROM read_parquet({out_sql})
                WHERE is_rth
                  AND sec_since_open >= 1
                  AND sec_since_open <= {STANDARD_RTH_DURATION_S}
                GROUP BY composite_figi, bin_idx
                ORDER BY composite_figi, bin_idx
            """
            con.execute(
                f"COPY ({tod_10s_sql}) TO {_quote_sql_str(str(tod_10s_local))} ({copy_opts})"
            )
            ok_tod, reason_tod = verify_local_parquet(tod_10s_local)
            if not ok_tod:
                raise OSError(
                    f"Generated tod_10s_daily failed verification ({reason_tod}): {tod_10s_local}"
                )
        finally:
            con.close()

        out_size = os.path.getsize(out_local)
        rth_summary_size = os.path.getsize(rth_summary_local)
        tod_10s_size = os.path.getsize(tod_10s_local)
        # Upload companion rollups first so `trades_1s` + receipt only commit once all 3 exist.
        derived_storage.upload_file(rth_summary_local, rth_daily_summary_rel_path(trading_date))
        derived_storage.upload_file(tod_10s_local, tod_10s_daily_rel_path(trading_date))
        output_uri = derived_storage.upload_file(out_local, out_rel)

    receipt = StageReceipt(
        stage=TRADES_1S_STAGE,
        trading_date=trading_date.isoformat(),
        schema_version=TRADES_1S_SCHEMA_VERSION,
        config_hash=config_hash,
        inputs_hash=inputs_hash,
        input_fingerprints=input_fps,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        built_at_utc=dt.datetime.now(dt.UTC).isoformat(),
        extra={
            "universe_id": refdata.universe_id,
            "scoped_symbols": len(scope_members),
            "is_early_close": sess.is_early_close,
            "session_duration_s": sess.session_duration_s,
            "rth_daily_summary_size_bytes": int(rth_summary_size),
            "tod_10s_daily_size_bytes": int(tod_10s_size),
        },
    )
    return Trades1sBuildResult(
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        receipt=receipt,
    )
