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
from forup_lake.calendar import (
    NS_PER_SECOND,
    STANDARD_RTH_DURATION_S,
    min_effective_days,
    prior_trading_days,
    session_info,
)
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import bulk_insert_unnest as _bulk_insert_unnest
from forup_lake.duckdb_utils import (
    configure_duckdb_from_config,
    parquet_copy_options_from_config,
    settled_bar_exprs,
)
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
    discover_prior_date_inputs,
    prune_staging_cache,
    stage_local_inputs_parallel,
    verify_local_parquet,
)

from derived_market_data.bars import CLOSE_AUCTION_WINDOW_S
from derived_market_data.config import DerivedMarketDataConfig

SESSION_LEVELS_STAGE = "session_levels"
SESSION_LEVELS_SCHEMA_VERSION = 1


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
    configure_duckdb_from_config(con, config.parquet, temp_dir, preserve_insertion_order=False)


def _parquet_copy_options(config: DerivedMarketDataConfig) -> str:
    return parquet_copy_options_from_config(config.parquet)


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

    Prefers the lightweight daily rollup (`rth_daily_summary`) when present and falls back
    cleanly to `trades_1s`. Strict rolling `td` windows pass `exclude_early_close=False` and
    censor early closes inside the fixed `[T - max_window_td, T - 1]` span.
    """
    return discover_prior_date_inputs(
        trading_date,
        max_window_td,
        derived_storage,
        exclude_early_close=exclude_early_close,
        preferred_rel_fn=preferred_rel_fn,
        fallback_rel_fn=trades_1s_rel_path,
        known_file_sizes=known_file_sizes,
    )


def _level_window_exprs(level_windows: tuple[int, ...]) -> tuple[str, str]:
    agg_parts: list[str] = []
    sel_parts: list[str] = []
    for w in level_windows:
        min_days = min_effective_days(w)
        agg_parts.extend(
            [
                f"CASE WHEN COUNT(*) FILTER (WHERE td_offset <= {w}) >= {min_days} "
                f"THEN max(adj_high) FILTER (WHERE td_offset <= {w}) END AS high_{w}td",
                f"CASE WHEN COUNT(*) FILTER (WHERE td_offset <= {w}) >= {min_days} "
                f"THEN min(adj_low) FILTER (WHERE td_offset <= {w}) END AS low_{w}td",
                f"CASE WHEN COUNT(*) FILTER (WHERE td_offset <= {w}) >= {min_days} "
                f"THEN arg_max(hist_date, struct_pack(p := adj_high, d := hist_date)) "
                f"FILTER (WHERE td_offset <= {w}) END AS high_{w}td_date",
                f"CASE WHEN COUNT(*) FILTER (WHERE td_offset <= {w}) >= {min_days} "
                f"THEN arg_min(hist_date, struct_pack(p := adj_low, nd := -epoch(hist_date))) "
                f"FILTER (WHERE td_offset <= {w}) END AS low_{w}td_date",
            ]
        )
        sel_parts.append(f"p.high_{w}td, p.low_{w}td, p.high_{w}td_date, p.low_{w}td_date")
    return ",\n                        ".join(agg_parts), ",\n                    ".join(sel_parts)


def _vol_window_exprs(tod_windows: tuple[int, ...]) -> tuple[str, str]:
    agg_parts: list[str] = []
    sel_parts: list[str] = []
    for w in tod_windows:
        min_days = min_effective_days(w)
        flt = f"td_offset <= {w} AND NOT is_early_close"
        agg_parts.extend(
            [
                f"COUNT(*) FILTER (WHERE {flt})::SMALLINT AS vol_sample_days_{w}td",
                f"CASE WHEN COUNT(*) FILTER (WHERE {flt}) >= {min_days} "
                f"THEN avg(adj_vol) FILTER (WHERE {flt}) END AS avg_rth_vol_{w}td",
                f"CASE WHEN COUNT(*) FILTER (WHERE {flt}) >= {min_days} "
                f"THEN stddev_samp(adj_vol) FILTER (WHERE {flt}) END AS std_rth_vol_{w}td",
                f"CASE WHEN COUNT(*) FILTER (WHERE {flt}) >= {min_days} "
                f"THEN avg(ln(1.0 + adj_vol)) FILTER (WHERE {flt}) END AS avg_log_rth_vol_{w}td",
                f"CASE WHEN COUNT(*) FILTER (WHERE {flt}) >= {min_days} "
                f"THEN stddev_samp(ln(1.0 + adj_vol)) FILTER (WHERE {flt}) "
                f"END AS std_log_rth_vol_{w}td",
                f"CASE WHEN COUNT(*) FILTER (WHERE {flt}) >= {min_days} "
                f"THEN avg(dollar_vol) FILTER (WHERE {flt}) END AS avg_rth_dollar_vol_{w}td",
            ]
        )
        sel_parts.append(
            f"p.avg_rth_vol_{w}td, p.std_rth_vol_{w}td, "
            f"p.avg_log_rth_vol_{w}td, p.std_log_rth_vol_{w}td, "
            f"p.avg_rth_dollar_vol_{w}td, "
            f"COALESCE(p.vol_sample_days_{w}td, 0::SMALLINT) AS vol_sample_days_{w}td"
        )
    return ",\n                        ".join(agg_parts), ",\n                    ".join(sel_parts)


def _load_fallback_daily_rth(
    con: duckdb.DuckDBPyConnection,
    fallback_entries: list[tuple[dt.date, Path]],
) -> None:
    """Populate `daily_rth` from `trades_1s` for prior dates missing `rth_daily_summary`."""
    for h_day, local_bar in fallback_entries:
        h_sess = session_info(h_day)
        close_cutoff_ns = h_sess.rth_close_ts_ns + CLOSE_AUCTION_WINDOW_S * NS_PER_SECOND
        close_bucket_end_ns = close_cutoff_ns + NS_PER_SECOND
        bar_sql = _quote_sql_str(str(local_bar))
        sh_expr, sl_expr, sc_expr, sv_expr, sdv_expr = settled_bar_exprs(
            con, bar_sql, table_alias="b"
        )
        post_close_ca_filter = (
            "(b.has_closing_print AND NOT b.is_rth "
            f"AND b.bucket_end_ts > {h_sess.rth_close_ts_ns} "
            f"AND b.bucket_end_ts <= {close_bucket_end_ns})"
        )
        con.execute(
            f"""
            INSERT INTO daily_rth
            WITH per_figi AS (
                SELECT
                    b.composite_figi,
                    max({sh_expr}) FILTER (WHERE b.is_rth) AS raw_high,
                    min({sl_expr}) FILTER (WHERE b.is_rth) AS raw_low,
                    COALESCE(
                        arg_max(
                            {sc_expr},
                            struct_pack(
                                sz := COALESCE({sv_expr}, 0),
                                ts := b.bucket_end_ts
                            )
                        ) FILTER (
                            WHERE b.has_closing_print
                              AND b.bucket_end_ts > {h_sess.rth_open_ts_ns}
                              AND b.bucket_end_ts <= {close_bucket_end_ns}
                              AND ({sc_expr}) IS NOT NULL
                              AND COALESCE({sv_expr}, 0) > 0
                        ),
                        arg_max({sc_expr}, b.bucket_end_ts) FILTER (
                            WHERE b.is_rth AND ({sc_expr}) IS NOT NULL
                        )
                    ) AS raw_close,
                    COALESCE(
                        SUM({sv_expr}) FILTER (
                            WHERE b.is_rth OR {post_close_ca_filter}
                        ),
                        0
                    )::DOUBLE AS raw_vol,
                    COALESCE(
                        SUM({sdv_expr}) FILTER (
                            WHERE b.is_rth OR {post_close_ca_filter}
                        ),
                        0.0
                    )::DOUBLE AS dollar_vol
                FROM read_parquet({bar_sql}) AS b
                SEMI JOIN active_members AS am
                  ON b.composite_figi = am.composite_figi
                GROUP BY b.composite_figi
                HAVING max({sh_expr}) FILTER (WHERE b.is_rth) IS NOT NULL
                   AND min({sl_expr}) FILTER (WHERE b.is_rth) IS NOT NULL
            )
            SELECT
                p.composite_figi,
                DATE '{h_day.isoformat()}' AS hist_date,
                GREATEST(p.raw_high, COALESCE(p.raw_close, p.raw_high))
                    * COALESCE(sf.price_adj, 1.0) AS adj_high,
                LEAST(p.raw_low, COALESCE(p.raw_close, p.raw_low))
                    * COALESCE(sf.price_adj, 1.0) AS adj_low,
                p.raw_close * COALESCE(sf.price_adj, 1.0) AS adj_close,
                p.raw_vol * COALESCE(sf.vol_adj, 1.0) AS adj_vol,
                p.dollar_vol,
                COALESCE(sf.split_adjusted, false) AS split_adjusted
            FROM per_figi AS p
            LEFT JOIN split_factors AS sf
              ON p.composite_figi = sf.composite_figi
             AND sf.hist_date = DATE '{h_day.isoformat()}'
            """
        )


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
    """Build strictly-causal `derived/baselines/session_levels/v=1/` for `trading_date`.

    All rolling `W td` metrics strictly use calendar offsets `td_offset <= W` over NYSE
    sessions in `[T - max_window, T - 1]`. Early-close sessions are included for price
    highs/lows, diffusively scaled for `avg_range_pct_20td`, and censored inside the fixed
    `[T - W, T - 1]` window for full-session volume statistics (never stretching past `T - W`).
    """
    sess = session_info(trading_date)
    active_members = refdata.active_members(trading_date)
    if not active_members:
        raise ValueError(
            f"Universe {refdata.universe_id} has zero active members on {trading_date.isoformat()}"
        )

    level_windows = tuple(sorted(set(int(w) for w in config.baselines.level_windows_td)))
    tod_windows = tuple(sorted(set(int(w) for w in config.baselines.tod_windows_td)))
    max_window = max(*level_windows, *tod_windows)
    calendar_days = prior_trading_days(trading_date, max_window, exclude_early_close=False)
    calendar_rows: list[tuple[dt.date, int, bool, int]] = []
    n_cal = len(calendar_days)
    for idx, d in enumerate(calendar_days):
        d_sess = session_info(d)
        calendar_rows.append((d, n_cal - idx, d_sess.is_early_close, d_sess.session_duration_s))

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

    level_agg_sql, level_sel_sql = _level_window_exprs(level_windows)
    vol_agg_sql, vol_sel_sql = _vol_window_exprs(tod_windows)
    range_min_days = min_effective_days(20)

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
                CREATE TEMP TABLE calendar_window (
                    hist_date DATE,
                    td_offset SMALLINT,
                    is_early_close BOOLEAN,
                    session_duration_s INTEGER
                )
                """
            )
            _bulk_insert_unnest(
                con,
                "calendar_window",
                ("DATE", "SMALLINT", "BOOLEAN", "INTEGER"),
                calendar_rows,
            )

            con.execute(
                """
                CREATE TEMP TABLE daily_rth (
                    composite_figi VARCHAR,
                    hist_date DATE,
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
                active_figis_set = {figi for figi, _sym in active_members}
                sparse_factor_rows = [
                    (figi, d, p_adj, v_adj, flag)
                    for d, figi, p_adj, v_adj, flag in refdata.split_factor_rows(
                        hist_days, trading_date
                    )
                    if figi in active_figis_set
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

                rollup_expected_sizes = {rel: sz for _d, rel, sz, is_r in prior_available if is_r}
                staged_rollups = stage_local_inputs_parallel(
                    derived_storage,
                    rollup_rels,
                    rollup_stage_dir,
                    reuse_cached=(rollup_cache_dir is not None),
                    expected_sizes=rollup_expected_sizes,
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
                _load_fallback_daily_rth(con, fallback_entries)

            select_sql = f"""
                WITH windowed AS (
                    SELECT
                        d.composite_figi,
                        d.hist_date,
                        cw.td_offset,
                        cw.is_early_close,
                        cw.session_duration_s,
                        d.adj_high,
                        d.adj_low,
                        d.adj_close,
                        d.adj_vol,
                        d.dollar_vol,
                        d.split_adjusted
                    FROM daily_rth AS d
                    INNER JOIN calendar_window AS cw
                      ON d.hist_date = cw.hist_date
                ),
                per_figi AS (
                    SELECT
                        composite_figi,
                        COUNT(*)::SMALLINT AS history_td_count,
                        COALESCE(bool_or(split_adjusted), false) AS split_adjusted_any,
                        max(adj_close) FILTER (WHERE td_offset = 1) AS prev_close,
                        max(adj_vol) FILTER (WHERE td_offset = 1) AS prev_rth_vol_1td,
                        max(dollar_vol) FILTER (WHERE td_offset = 1) AS prev_rth_dollar_vol_1td,
                        {level_agg_sql},
                        {vol_agg_sql},
                        CASE WHEN COUNT(*) FILTER (WHERE td_offset <= 20) >= {range_min_days}
                            THEN avg(
                                ((adj_high - adj_low) / NULLIF(adj_close, 0.0))
                                * SQRT(
                                    {STANDARD_RTH_DURATION_S}::DOUBLE
                                    / session_duration_s::DOUBLE
                                )
                            ) FILTER (WHERE td_offset <= 20)
                        END AS avg_range_pct_20td
                    FROM windowed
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
                    {len(prior_available)}::SMALLINT AS calendar_td_available,
                    p.prev_close,
                    p.prev_rth_vol_1td,
                    p.prev_rth_dollar_vol_1td,
                    {level_sel_sql},
                    {vol_sel_sql},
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

