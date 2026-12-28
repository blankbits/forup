"""Causal PIT split-adjusted baselines (`session_levels`).

Reads ONLY prior trading dates `d < trading_date` from `derived/rollups/` (falling back to
`derived/bars/trades_1s/v=3/` settled columns when a date has no rollup), and applies
strictly-causal split adjustments from `refdata/silver/splits.parquet` over
`d < execution_date <= trading_date` into `trading_date`'s share basis.

`derived/baselines/session_levels/v=1/`:
- `1td`/`5td`/`20td`/`60td` split-adjusted prior RTH highs, lows, and dates set.
- `prev_close`, `prev_rth_vol_1td`, `prev_rth_dollar_vol_1td`.
- `5td`/`20td`/`60td` linear and log1p RTH volume mean/std (full sessions only) & dollar volume.
- `avg_range_pct_20td`, `history_td_count`, `split_adjusted_any`.

On-demand time-of-day (`10s`) volume baseline scoring lives exclusively in `apps/signals`
(`signals.tod.compute_tod_baselines_for_points`).
"""

from __future__ import annotations

import datetime as dt
import os
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb
from forup_lake.calendar import prior_trading_days, session_info
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import bulk_insert_unnest as _bulk_insert_unnest
from forup_lake.duckdb_utils import configure_duckdb as _forup_configure_duckdb
from forup_lake.duckdb_utils import parquet_copy_options as _forup_parquet_copy_options
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.duckdb_utils import sql_path_list as _sql_path_list
from forup_lake.manifest import StageReceipt, hash_input_fingerprints
from forup_lake.paths import (
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    trades_1s_rel_path,
)
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import (
    StorageBackend,
    prune_staging_cache,
    stage_local_inputs_parallel,
    verify_local_parquet,
)

from derived_market_data.config import DerivedMarketDataConfig

SESSION_LEVELS_STAGE = "session_levels"
SESSION_LEVELS_SCHEMA_VERSION = 1
_MAD_SCALE = 1.4826


@dataclass(frozen=True)
class BaselineBuildResult:
    stage: str
    trading_date: dt.date
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    history_days_used: int
    receipt: StageReceipt


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: DerivedMarketDataConfig, temp_dir: Path
) -> None:
    _forup_configure_duckdb(
        con,
        threads=config.parquet.duckdb_threads,
        memory_limit=config.parquet.duckdb_memory_limit,
        temp_dir=temp_dir,
        preserve_insertion_order=False,
    )


def _parquet_copy_options(
    config: DerivedMarketDataConfig, *, compression_level_override: int | None = None
) -> str:
    level = (
        int(compression_level_override)
        if compression_level_override is not None
        else int(config.parquet.compression_level)
    )
    return _forup_parquet_copy_options(
        compression=config.parquet.compression,
        compression_level=level,
        parquet_version=config.parquet.parquet_version,
        row_group_size=config.parquet.row_group_size,
    )


def _settled_bar_exprs(
    con: duckdb.DuckDBPyConnection, bar_sql: str
) -> tuple[str, str, str, str]:
    """Return `(settled_high, settled_low, settled_close, settled_volume)` SQL expressions.

    Supports both v3 lossless sparse override columns (`settled_*_override`) and legacy
    v1/v2 dense `settled_*` columns seamlessly.
    """
    cols = {
        str(r[0])
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({bar_sql})").fetchall()
    }
    if "settled_high_override" in cols:
        return (
            "CASE WHEN b.has_later_corrected_trade THEN b.settled_high_override ELSE b.high END",
            "CASE WHEN b.has_later_corrected_trade THEN b.settled_low_override ELSE b.low END",
            "CASE WHEN b.has_later_corrected_trade THEN b.settled_close_override ELSE b.close END",
            "CASE WHEN b.has_later_corrected_trade "
            "THEN COALESCE(b.settled_volume_override, 0) ELSE b.volume END",
        )
    return ("b.settled_high", "b.settled_low", "b.settled_close", "b.settled_volume")


def _build_v10s_pool_pairs(num_bins: int, pool_radius: int) -> list[tuple[int, int]]:
    """Build `(target_bin, src_bin)` pooling map clipped strictly at the opening auction bin."""
    pool_pairs: list[tuple[int, int]] = [(0, 0)]
    for b in range(1, num_bins):
        if b <= 5:
            r = min(1, pool_radius)
            lo, hi = max(1, b - r), min(5, b + r)
        else:
            lo, hi = max(1, b - pool_radius), min(num_bins - 1, b + pool_radius)
        for src_b in range(lo, hi + 1):
            pool_pairs.append((b, src_b))
    return pool_pairs


def _tod_metric_stats_sql(col: str, log_col: str, prefix: str) -> str:
    """Lossless `DOUBLE` aggregation expressions for 5td/20td/60td TOD baseline metrics."""
    parts: list[str] = []
    for w in (5, 20, 60):
        parts.append(
            f"""
            CASE WHEN max_rank >= {w}
                THEN avg({col}) FILTER (WHERE day_rank <= {w})
                END AS {prefix}_mean_{w}td,
            CASE WHEN max_rank >= {w}
                THEN avg({log_col}) FILTER (WHERE day_rank <= {w})
                END AS {prefix}_log_mean_{w}td,
            CASE WHEN max_rank >= {w}
                THEN stddev_samp({log_col}) FILTER (WHERE day_rank <= {w})
                END AS {prefix}_log_std_{w}td,
            CASE WHEN max_rank >= {w}
                THEN CAST(median({log_col}) FILTER (WHERE day_rank <= {w}) AS DOUBLE)
                END AS {prefix}_log_med_{w}td,
            CASE WHEN max_rank >= {w}
                THEN {_MAD_SCALE}
                     * CAST(mad({log_col}) FILTER (WHERE day_rank <= {w}) AS DOUBLE)
                END AS {prefix}_log_mad_{w}td
            """
        )
    return ",\n".join(parts)


def _lookup_size(
    derived_storage: StorageBackend,
    rel_path: str,
    known_file_sizes: dict[str, int] | None,
) -> int | None:
    if known_file_sizes is not None:
        return known_file_sizes.get(rel_path)
    return derived_storage.file_size(rel_path)


def discover_prior_baseline_inputs(
    trading_date: dt.date,
    max_window_td: int,
    derived_storage: StorageBackend,
    *,
    exclude_early_close: bool = False,
    preferred_rel_fn: Callable[[dt.date], str] | None = None,
    known_file_sizes: dict[str, int] | None = None,
) -> list[tuple[dt.date, str, int, bool]]:
    """Return `(hist_date, rel_path, size_bytes, is_rollup)` strictly `< trading_date`.

    Prefers the lightweight daily rollup (`rth_daily_summary` or `tod_10s_daily`) when present
    and falls back cleanly to `trades_1s` if a date was built without rollups.
    """
    candidates = prior_trading_days(
        trading_date,
        max_window_td,
        exclude_early_close=exclude_early_close,
    )
    available: list[tuple[dt.date, str, int, bool]] = []
    for day in candidates:
        if preferred_rel_fn is not None:
            pref_rel = preferred_rel_fn(day)
            pref_sz = _lookup_size(derived_storage, pref_rel, known_file_sizes)
            if pref_sz is not None and pref_sz > 0:
                available.append((day, pref_rel, pref_sz, True))
                continue
        fb_rel = trades_1s_rel_path(day)
        fb_sz = _lookup_size(derived_storage, fb_rel, known_file_sizes)
        if fb_sz is not None and fb_sz > 0:
            available.append((day, fb_rel, fb_sz, False))
    return available


def _build_split_factors_rows(
    active_figis: list[str],
    hist_days: list[dt.date],
    target_date: dt.date,
    refdata: RefdataSnapshot,
) -> list[tuple[str, dt.date, float, float, bool]]:
    """Precompute `(composite_figi, hist_date, price_adj, vol_adj, adjusted_any)` table."""
    rows: list[tuple[str, dt.date, float, float, bool]] = []
    for figi in active_figis:
        for h_day in hist_days:
            p_adj, v_adj, flag = refdata.split_factors(figi, h_day, target_date)
            rows.append((figi, h_day, p_adj, v_adj, flag))
    return rows


def build_session_levels_for_date(
    trading_date: dt.date,
    *,
    config: DerivedMarketDataConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_file_sizes: dict[str, int] | None = None,
    rollup_cache_dir: Path | None = None,
    scratch_root: Path | None = None,
) -> BaselineBuildResult:
    """Build strictly-causal `derived/baselines/session_levels/v=1/` for `trading_date`."""
    sess = session_info(trading_date)
    active_members = refdata.active_members(trading_date)
    if not active_members:
        raise ValueError(
            f"Universe {refdata.universe_id} has zero active members on {trading_date.isoformat()}"
        )

    max_window = max(config.baselines.level_windows_td)
    prior_available = discover_prior_baseline_inputs(
        trading_date,
        max_window,
        derived_storage,
        exclude_early_close=False,
        preferred_rel_fn=rth_daily_summary_rel_path,
        known_file_sizes=known_file_sizes,
    )
    hist_days = [d for d, _rel, _sz, _is_rollup in prior_available]

    input_fps = {
        "memberships_sha256": refdata.memberships_sha256[:16],
        "splits_sha256": refdata.splits_sha256[:16],
        "prior_days_count": str(len(prior_available)),
        "prior_days_sig": hash_input_fingerprints(
            {d.isoformat(): f"{'r' if is_r else 'b'}:{sz}" for d, _rel, sz, is_r in prior_available}
        ),
    }
    inputs_hash = hash_input_fingerprints(input_fps)
    config_hash = config.stage_config_hash(SESSION_LEVELS_STAGE)
    out_rel = session_levels_rel_path(trading_date)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="dmd_levels_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        out_local = tmp / "session_levels.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            con.execute(
                "CREATE TEMP TABLE active_members (composite_figi VARCHAR, ticker VARCHAR)"
            )
            _bulk_insert_unnest(
                con,
                "active_members",
                ("VARCHAR", "VARCHAR"),
                [(figi, sym) for figi, sym in active_members],
            )

            con.execute(
                """
                CREATE TEMP TABLE daily_rth (
                    composite_figi VARCHAR,
                    hist_date DATE,
                    is_early_close BOOLEAN,
                    adj_high DOUBLE,
                    adj_low DOUBLE,
                    adj_close DOUBLE,
                    adj_vol DOUBLE,
                    dollar_vol DOUBLE,
                    split_adjusted BOOLEAN
                )
                """
            )

            if prior_available:
                active_figis = [figi for figi, _sym in active_members]
                sparse_factor_rows = [
                    row
                    for row in _build_split_factors_rows(
                        active_figis, hist_days, trading_date, refdata
                    )
                    if row[4]
                ]
                con.execute(
                    """
                    CREATE TEMP TABLE split_factors (
                        composite_figi VARCHAR,
                        hist_date DATE,
                        price_adj DOUBLE,
                        vol_adj DOUBLE,
                        split_adjusted BOOLEAN
                    )
                    """
                )
                _bulk_insert_unnest(
                    con,
                    "split_factors",
                    ("VARCHAR", "DATE", "DOUBLE", "DOUBLE", "BOOLEAN"),
                    sparse_factor_rows,
                )

                rollup_rels = [rel for _d, rel, _sz, is_r in prior_available if is_r]
                fallback_rels = [rel for _d, rel, _sz, is_r in prior_available if not is_r]
                rollup_stage_dir = rollup_cache_dir or (tmp / "in")

                staged_rollups = stage_local_inputs_parallel(
                    derived_storage, rollup_rels, rollup_stage_dir
                )
                staged_fallbacks = stage_local_inputs_parallel(
                    derived_storage, fallback_rels, tmp / "in"
                )
                rollup_paths = [staged_rollups[rel] for rel in rollup_rels]
                fallback_entries = [
                    (h_day, staged_fallbacks[rel])
                    for h_day, rel, _sz, is_r in prior_available
                    if not is_r
                ]

                if rollup_paths:
                    paths_sql = _sql_path_list(rollup_paths)
                    con.execute(
                        f"""
                        INSERT INTO daily_rth
                        SELECT
                            r.composite_figi,
                            CAST(r.trading_date AS DATE) AS hist_date,
                            r.is_early_close,
                            r.settled_high * COALESCE(sf.price_adj, 1.0) AS adj_high,
                            r.settled_low * COALESCE(sf.price_adj, 1.0) AS adj_low,
                            r.settled_close * COALESCE(sf.price_adj, 1.0) AS adj_close,
                            COALESCE(r.settled_rth_volume, 0)::DOUBLE
                                * COALESCE(sf.vol_adj, 1.0) AS adj_vol,
                            COALESCE(r.settled_rth_dollar_volume, 0.0)::DOUBLE AS dollar_vol,
                            COALESCE(sf.split_adjusted, false) AS split_adjusted
                        FROM read_parquet({paths_sql}, hive_partitioning=false) AS r
                        SEMI JOIN active_members AS am
                          ON r.composite_figi = am.composite_figi
                        LEFT JOIN split_factors AS sf
                          ON r.composite_figi = sf.composite_figi
                         AND CAST(r.trading_date AS DATE) = sf.hist_date
                        WHERE r.settled_high IS NOT NULL AND r.settled_low IS NOT NULL
                        """
                    )
                    if rollup_cache_dir is not None:
                        prune_staging_cache(
                            rollup_cache_dir, keep_paths=set(rollup_paths), max_files=160
                        )

                # Fallback for any prior date built without rth_daily_summary rollups.
                for h_day, local_bar in fallback_entries:
                    h_sess = session_info(h_day)
                    bar_sql = _quote_sql_str(str(local_bar))
                    sh_expr, sl_expr, sc_expr, sv_expr = _settled_bar_exprs(con, bar_sql)
                    con.execute(
                        f"""
                        INSERT INTO daily_rth
                        SELECT
                            b.composite_figi,
                            DATE '{h_day.isoformat()}' AS hist_date,
                            {str(h_sess.is_early_close).upper()} AS is_early_close,
                            max({sh_expr}) * COALESCE(sf.price_adj, 1.0) AS adj_high,
                            min({sl_expr}) * COALESCE(sf.price_adj, 1.0) AS adj_low,
                            arg_max({sc_expr}, b.bucket_end_ts) FILTER (
                                WHERE ({sc_expr}) IS NOT NULL
                            ) * COALESCE(sf.price_adj, 1.0) AS adj_close,
                            COALESCE(SUM({sv_expr}), 0)::DOUBLE
                                * COALESCE(sf.vol_adj, 1.0) AS adj_vol,
                            COALESCE(
                                SUM(
                                    CASE
                                        WHEN b.volume > 0
                                        THEN b.dollar_volume * (({sv_expr})::DOUBLE / b.volume)
                                        ELSE 0.0
                                    END
                                ),
                                0.0
                            )::DOUBLE AS dollar_vol,
                            COALESCE(sf.split_adjusted, false) AS split_adjusted
                        FROM read_parquet({bar_sql}) AS b
                        SEMI JOIN active_members AS am
                          ON b.composite_figi = am.composite_figi
                        LEFT JOIN split_factors AS sf
                          ON b.composite_figi = sf.composite_figi
                         AND sf.hist_date = DATE '{h_day.isoformat()}'
                        WHERE b.is_rth
                        GROUP BY b.composite_figi, sf.price_adj, sf.vol_adj, sf.split_adjusted
                        HAVING max({sh_expr}) IS NOT NULL AND min({sl_expr}) IS NOT NULL
                        """
                    )

            select_sql = f"""
                WITH ranked AS (
                    SELECT
                        composite_figi,
                        hist_date,
                        is_early_close,
                        adj_high,
                        adj_low,
                        adj_close,
                        adj_vol,
                        dollar_vol,
                        split_adjusted,
                        row_number() OVER (
                            PARTITION BY composite_figi
                            ORDER BY hist_date DESC
                        ) AS td_rank,
                        CASE
                            WHEN NOT is_early_close THEN
                                row_number() OVER (
                                    PARTITION BY composite_figi, is_early_close
                                    ORDER BY hist_date DESC
                                )
                            ELSE NULL
                        END AS full_td_rank
                    FROM daily_rth
                ),
                per_figi AS (
                    SELECT
                        composite_figi,
                        COUNT(*)::SMALLINT AS history_td_count,
                        COALESCE(bool_or(split_adjusted), false) AS split_adjusted_any,
                        max(adj_close) FILTER (WHERE td_rank = 1) AS prev_close,
                        max(adj_vol) FILTER (WHERE td_rank = 1) AS prev_rth_vol_1td,
                        max(dollar_vol) FILTER (WHERE td_rank = 1) AS prev_rth_dollar_vol_1td,

                        -- 1td / 5td / 20td / 60td price levels & dates set
                        CASE WHEN COUNT(*) >= 1
                            THEN max(adj_high) FILTER (WHERE td_rank <= 1) END AS high_1td,
                        CASE WHEN COUNT(*) >= 1
                            THEN min(adj_low) FILTER (WHERE td_rank <= 1) END AS low_1td,
                        CASE WHEN COUNT(*) >= 1
                            THEN arg_max(hist_date, struct_pack(p := adj_high, d := hist_date))
                                FILTER (WHERE td_rank <= 1) END AS high_1td_date,
                        CASE WHEN COUNT(*) >= 1
                            THEN arg_min(
                                hist_date, struct_pack(p := adj_low, nd := -epoch(hist_date))
                            ) FILTER (WHERE td_rank <= 1) END AS low_1td_date,

                        CASE WHEN COUNT(*) >= 5
                            THEN max(adj_high) FILTER (WHERE td_rank <= 5) END AS high_5td,
                        CASE WHEN COUNT(*) >= 5
                            THEN min(adj_low) FILTER (WHERE td_rank <= 5) END AS low_5td,
                        CASE WHEN COUNT(*) >= 5
                            THEN arg_max(hist_date, struct_pack(p := adj_high, d := hist_date))
                                FILTER (WHERE td_rank <= 5) END AS high_5td_date,
                        CASE WHEN COUNT(*) >= 5
                            THEN arg_min(
                                hist_date, struct_pack(p := adj_low, nd := -epoch(hist_date))
                            ) FILTER (WHERE td_rank <= 5) END AS low_5td_date,

                        CASE WHEN COUNT(*) >= 20
                            THEN max(adj_high) FILTER (WHERE td_rank <= 20) END AS high_20td,
                        CASE WHEN COUNT(*) >= 20
                            THEN min(adj_low) FILTER (WHERE td_rank <= 20) END AS low_20td,
                        CASE WHEN COUNT(*) >= 20
                            THEN arg_max(hist_date, struct_pack(p := adj_high, d := hist_date))
                                FILTER (WHERE td_rank <= 20) END AS high_20td_date,
                        CASE WHEN COUNT(*) >= 20
                            THEN arg_min(
                                hist_date, struct_pack(p := adj_low, nd := -epoch(hist_date))
                            ) FILTER (WHERE td_rank <= 20) END AS low_20td_date,

                        CASE WHEN COUNT(*) >= 60
                            THEN max(adj_high) FILTER (WHERE td_rank <= 60) END AS high_60td,
                        CASE WHEN COUNT(*) >= 60
                            THEN min(adj_low) FILTER (WHERE td_rank <= 60) END AS low_60td,
                        CASE WHEN COUNT(*) >= 60
                            THEN arg_max(hist_date, struct_pack(p := adj_high, d := hist_date))
                                FILTER (WHERE td_rank <= 60) END AS high_60td_date,
                        CASE WHEN COUNT(*) >= 60
                            THEN arg_min(
                                hist_date, struct_pack(p := adj_low, nd := -epoch(hist_date))
                            ) FILTER (WHERE td_rank <= 60) END AS low_60td_date,

                        -- Full-session RTH volume baselines (linear + log1p + dollar volume)
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 5
                            THEN avg(adj_vol) FILTER (WHERE full_td_rank <= 5)
                            END AS avg_rth_vol_5td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 5
                            THEN stddev_samp(adj_vol) FILTER (WHERE full_td_rank <= 5)
                            END AS std_rth_vol_5td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 5
                            THEN avg(ln(1.0 + adj_vol)) FILTER (WHERE full_td_rank <= 5)
                            END AS avg_log_rth_vol_5td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 5
                            THEN stddev_samp(ln(1.0 + adj_vol)) FILTER (WHERE full_td_rank <= 5)
                            END AS std_log_rth_vol_5td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 5
                            THEN avg(dollar_vol) FILTER (WHERE full_td_rank <= 5)
                            END AS avg_rth_dollar_vol_5td,

                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 20
                            THEN avg(adj_vol) FILTER (WHERE full_td_rank <= 20)
                            END AS avg_rth_vol_20td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 20
                            THEN stddev_samp(adj_vol) FILTER (WHERE full_td_rank <= 20)
                            END AS std_rth_vol_20td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 20
                            THEN avg(ln(1.0 + adj_vol)) FILTER (WHERE full_td_rank <= 20)
                            END AS avg_log_rth_vol_20td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 20
                            THEN stddev_samp(ln(1.0 + adj_vol)) FILTER (WHERE full_td_rank <= 20)
                            END AS std_log_rth_vol_20td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 20
                            THEN avg(dollar_vol) FILTER (WHERE full_td_rank <= 20)
                            END AS avg_rth_dollar_vol_20td,

                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 60
                            THEN avg(adj_vol) FILTER (WHERE full_td_rank <= 60)
                            END AS avg_rth_vol_60td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 60
                            THEN stddev_samp(adj_vol) FILTER (WHERE full_td_rank <= 60)
                            END AS std_rth_vol_60td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 60
                            THEN avg(ln(1.0 + adj_vol)) FILTER (WHERE full_td_rank <= 60)
                            END AS avg_log_rth_vol_60td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 60
                            THEN stddev_samp(ln(1.0 + adj_vol)) FILTER (WHERE full_td_rank <= 60)
                            END AS std_log_rth_vol_60td,
                        CASE WHEN COUNT(*) FILTER (WHERE NOT is_early_close) >= 60
                            THEN avg(dollar_vol) FILTER (WHERE full_td_rank <= 60)
                            END AS avg_rth_dollar_vol_60td,

                        -- 20td volatility normalizer
                        CASE WHEN COUNT(*) >= 20
                            THEN avg((adj_high - adj_low) / NULLIF(adj_close, 0.0))
                                FILTER (WHERE td_rank <= 20) END AS avg_range_pct_20td
                    FROM ranked
                    GROUP BY composite_figi
                )
                SELECT
                    DATE '{trading_date.isoformat()}' AS trading_date,
                    m.composite_figi,
                    m.ticker,
                    {sess.rth_open_ts_ns}::BIGINT AS rth_open_ts_ns,
                    {sess.rth_close_ts_ns}::BIGINT AS rth_close_ts_ns,
                    {sess.session_duration_s}::INTEGER AS session_duration_s,
                    {str(sess.is_early_close).upper()} AS is_early_close,
                    COALESCE(p.history_td_count, 0::SMALLINT) AS history_td_count,
                    p.prev_close,
                    p.prev_rth_vol_1td,
                    p.prev_rth_dollar_vol_1td,
                    p.high_1td, p.low_1td, p.high_1td_date, p.low_1td_date,
                    p.high_5td, p.low_5td, p.high_5td_date, p.low_5td_date,
                    p.high_20td, p.low_20td, p.high_20td_date, p.low_20td_date,
                    p.high_60td, p.low_60td, p.high_60td_date, p.low_60td_date,
                    p.avg_rth_vol_5td, p.std_rth_vol_5td,
                    p.avg_log_rth_vol_5td, p.std_log_rth_vol_5td, p.avg_rth_dollar_vol_5td,
                    p.avg_rth_vol_20td, p.std_rth_vol_20td,
                    p.avg_log_rth_vol_20td, p.std_log_rth_vol_20td, p.avg_rth_dollar_vol_20td,
                    p.avg_rth_vol_60td, p.std_rth_vol_60td,
                    p.avg_log_rth_vol_60td, p.std_log_rth_vol_60td, p.avg_rth_dollar_vol_60td,
                    p.avg_range_pct_20td,
                    COALESCE(p.split_adjusted_any, false) AS split_adjusted_any
                FROM active_members AS m
                LEFT JOIN per_figi AS p ON m.composite_figi = p.composite_figi
                ORDER BY m.composite_figi
            """

            copy_opts = _parquet_copy_options(config)
            con.execute(
                f"COPY ({select_sql}) TO {_quote_sql_str(str(out_local))} ({copy_opts})"
            )

            ok, reason = verify_local_parquet(out_local)
            if not ok:
                raise OSError(f"session_levels verification failed ({reason}): {out_local}")
            schema_errors = validate_parquet_schema(out_local, "derived.baselines.session_levels")
            if schema_errors:
                raise ValueError(
                    f"session_levels schema mismatch: {'; '.join(schema_errors)}"
                )

            row = con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT composite_figi) "
                f"FROM read_parquet({_quote_sql_str(str(out_local))})"
            ).fetchone()
            assert row is not None
            row_count, distinct_inst = row
        finally:
            con.close()

        out_size = os.path.getsize(out_local)
        output_uri = derived_storage.upload_file(out_local, out_rel)

    receipt = StageReceipt(
        stage=SESSION_LEVELS_STAGE,
        trading_date=trading_date.isoformat(),
        schema_version=SESSION_LEVELS_SCHEMA_VERSION,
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
            "history_days_used": len(prior_available),
        },
    )
    return BaselineBuildResult(
        stage=SESSION_LEVELS_STAGE,
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        history_days_used=len(prior_available),
        receipt=receipt,
    )

