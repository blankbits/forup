"""Stage 1B: Causal PIT split-adjusted baselines (`session_levels` & `tod_volume_profiles`).

Both tables read ONLY prior trading dates `d < trading_date` from `derived/bars_1s/trades_1s/`
using the **settled** columns (`settled_high`, `settled_low`, `settled_close`, `settled_volume`),
and apply strictly-causal split adjustments from `refdata/silver/splits.parquet` over
`d < execution_date <= trading_date` into `trading_date`'s share basis.

1. `derived/baselines/session_levels/`:
   - `1td`/`5td`/`20td`/`60td` split-adjusted prior RTH highs, lows, and dates set.
   - `prev_close`, `prev_rth_vol_1td`, `prev_rth_dollar_vol_1td`.
   - `5td`/`20td`/`60td` linear and log1p RTH volume mean/std (full sessions only) & dollar volume.
   - `avg_range_pct_20td`, `history_td_count`, `split_adjusted_any`.
2. `derived/baselines/tod_volume_profiles/`:
   - Uniform `10s` grid (`bin_end_s = 10, 20, ..., 23400`; 2,340 bins/instrument/day).
   - Excludes early-close days from baseline lookback so afternoon profiles stay clean.
   - `5td`/`20td`/`60td` linear mean, `ln(1+V)` mean/std, and `ln(1+V)` median/`1.4826*MAD` for:
     `v10s` (local-neighborhood pooled, clipped at the opening auction bin `bin_end_s=10`),
     `v60s` (trailing 60s clipped to RTH open), `v300s` (trailing 300s clipped to RTH open),
     and `vcum` (cumulative RTH volume through `bin_end_s`).
"""

from __future__ import annotations

import datetime as dt
import os
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb

from candidate_pipeline.bars import TOD_10S_ROLLUP_BIN_WIDTH_S
from candidate_pipeline.calendar import (
    STANDARD_RTH_DURATION_S,
    prior_trading_days,
    session_info,
)
from candidate_pipeline.config import PipelineConfig
from candidate_pipeline.manifest import StageReceipt, hash_input_fingerprints
from candidate_pipeline.storage import (
    StorageBackend,
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    stage_local_inputs_parallel,
    tod_10s_daily_rel_path,
    tod_profiles_rel_path,
    trades_1s_rel_path,
    verify_local_parquet,
)
from candidate_pipeline.universe import RefdataSnapshot

SESSION_LEVELS_STAGE = "session_levels"
SESSION_LEVELS_SCHEMA_VERSION = 1

TOD_PROFILES_STAGE = "tod_volume_profiles"
TOD_PROFILES_SCHEMA_VERSION = 2

_TOD_INSTRUMENT_BATCH_SIZE = 50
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


def _quote_sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_path_list(paths: list[Path]) -> str:
    return "[" + ", ".join(_quote_sql_str(str(p)) for p in paths) + "]"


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
    config: PipelineConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_file_sizes: dict[str, int] | None = None,
    scratch_root: Path | None = None,
) -> BaselineBuildResult:
    """Build strictly-causal `derived/baselines/session_levels/` for `trading_date`."""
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
    with tempfile.TemporaryDirectory(prefix="cp_levels_", dir=base_scratch) as tmpdir:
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
            con.executemany(
                "INSERT INTO active_members VALUES (?, ?)",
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
                factor_rows = _build_split_factors_rows(
                    active_figis, hist_days, trading_date, refdata
                )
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
                con.executemany(
                    "INSERT INTO split_factors VALUES (?, ?, ?, ?, ?)",
                    factor_rows,
                )

                staged = stage_local_inputs_parallel(
                    derived_storage,
                    [rel for _d, rel, _sz, _is_r in prior_available],
                    tmp / "in",
                )
                rollup_paths = [
                    staged[rel] for _d, rel, _sz, is_r in prior_available if is_r
                ]
                fallback_entries = [
                    (h_day, staged[rel])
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
                            r.settled_high * sf.price_adj AS adj_high,
                            r.settled_low * sf.price_adj AS adj_low,
                            r.settled_close * sf.price_adj AS adj_close,
                            COALESCE(r.settled_rth_volume, 0)::DOUBLE * sf.vol_adj AS adj_vol,
                            COALESCE(r.settled_rth_dollar_volume, 0.0)::DOUBLE AS dollar_vol,
                            sf.split_adjusted
                        FROM read_parquet({paths_sql}, hive_partitioning=false) AS r
                        INNER JOIN split_factors AS sf
                          ON r.composite_figi = sf.composite_figi
                         AND CAST(r.trading_date AS DATE) = sf.hist_date
                        WHERE r.settled_high IS NOT NULL AND r.settled_low IS NOT NULL
                        """
                    )

                # Fallback for any prior date built without rth_daily_summary rollups.
                for h_day, local_bar in fallback_entries:
                    h_sess = session_info(h_day)
                    bar_sql = _quote_sql_str(str(local_bar))
                    con.execute(
                        f"""
                        INSERT INTO daily_rth
                        SELECT
                            b.composite_figi,
                            DATE '{h_day.isoformat()}' AS hist_date,
                            {str(h_sess.is_early_close).upper()} AS is_early_close,
                            max(b.settled_high) * sf.price_adj AS adj_high,
                            min(b.settled_low) * sf.price_adj AS adj_low,
                            arg_max(b.settled_close, b.bucket_end_ts) FILTER (
                                WHERE b.settled_close IS NOT NULL
                            ) * sf.price_adj AS adj_close,
                            COALESCE(SUM(b.settled_volume), 0)::DOUBLE * sf.vol_adj AS adj_vol,
                            COALESCE(
                                SUM(
                                    CASE
                                        WHEN b.volume > 0
                                        THEN b.dollar_volume * (b.settled_volume::DOUBLE / b.volume)
                                        ELSE 0.0
                                    END
                                ),
                                0.0
                            )::DOUBLE AS dollar_vol,
                            sf.split_adjusted
                        FROM read_parquet({bar_sql}) AS b
                        INNER JOIN split_factors AS sf
                          ON b.composite_figi = sf.composite_figi
                         AND sf.hist_date = DATE '{h_day.isoformat()}'
                        WHERE b.is_rth
                        GROUP BY b.composite_figi, sf.price_adj, sf.vol_adj, sf.split_adjusted
                        HAVING max(b.settled_high) IS NOT NULL AND min(b.settled_low) IS NOT NULL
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

            row_count, distinct_inst = con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT composite_figi) "
                f"FROM read_parquet({_quote_sql_str(str(out_local))})"
            ).fetchone()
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


def build_tod_volume_profiles_for_date(
    trading_date: dt.date,
    *,
    config: PipelineConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_file_sizes: dict[str, int] | None = None,
    scratch_root: Path | None = None,
) -> BaselineBuildResult:
    """Build causal uniform 10s `derived/baselines/tod_volume_profiles/` for `trading_date`.

    Computes `5td`/`20td`/`60td` baselines across prior full-session trading days
    (excluding early closes) using split-adjusted `settled_volume`, batched over instruments
    so peak DuckDB memory stays bounded even at 60td x 500 stocks x 2,340 bins.
    Intermediate aggregations execute in `DOUBLE` precision and persist as `FLOAT` (`float32`).
    """
    active_members = refdata.active_members(trading_date)
    if not active_members:
        raise ValueError(
            f"Universe {refdata.universe_id} has zero active members on {trading_date.isoformat()}"
        )

    bin_width_s = int(config.baselines.tod_bin_width_s)
    if STANDARD_RTH_DURATION_S % bin_width_s != 0:
        raise ValueError(f"tod_bin_width_s ({bin_width_s}) must divide {STANDARD_RTH_DURATION_S}")
    num_bins = STANDARD_RTH_DURATION_S // bin_width_s  # 2340 for 10s bins
    bins_per_60s = max(1, 60 // bin_width_s)           # 6
    bins_per_300s = max(1, 300 // bin_width_s)         # 30
    pool_radius = max(0, int(config.baselines.tod_v10s_pool_radius_bins))

    use_10s_rollup = bin_width_s % TOD_10S_ROLLUP_BIN_WIDTH_S == 0
    rollup_bin_factor = bin_width_s // TOD_10S_ROLLUP_BIN_WIDTH_S if use_10s_rollup else 1

    max_window = max(config.baselines.tod_windows_td)
    prior_available = discover_prior_baseline_inputs(
        trading_date,
        max_window,
        derived_storage,
        exclude_early_close=True,
        preferred_rel_fn=tod_10s_daily_rel_path if use_10s_rollup else None,
        known_file_sizes=known_file_sizes,
    )
    hist_days = [d for d, _rel, _sz, _is_rollup in prior_available]

    input_fps = {
        "memberships_sha256": refdata.memberships_sha256[:16],
        "splits_sha256": refdata.splits_sha256[:16],
        "prior_full_days_count": str(len(prior_available)),
        "prior_full_days_sig": hash_input_fingerprints(
            {d.isoformat(): f"{'r' if is_r else 'b'}:{sz}" for d, _rel, sz, is_r in prior_available}
        ),
    }
    inputs_hash = hash_input_fingerprints(input_fps)
    config_hash = config.stage_config_hash(TOD_PROFILES_STAGE)
    out_rel = tod_profiles_rel_path(trading_date)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="cp_tod_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        out_local = tmp / "tod_volume_profiles.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            active_figis = sorted({figi for figi, _sym in active_members})

            con.execute(
                """
                CREATE TEMP TABLE sparse_bins (
                    composite_figi VARCHAR,
                    hist_date DATE,
                    bin_idx SMALLINT,
                    adj_vol DOUBLE
                )
                """
            )
            con.execute(
                """
                CREATE TEMP TABLE figi_days (
                    composite_figi VARCHAR,
                    hist_date DATE,
                    day_rank TINYINT
                )
                """
            )

            if prior_available:
                factor_rows = _build_split_factors_rows(
                    active_figis, hist_days, trading_date, refdata
                )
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
                con.executemany(
                    "INSERT INTO split_factors VALUES (?, ?, ?, ?, ?)",
                    factor_rows,
                )

                staged = stage_local_inputs_parallel(
                    derived_storage,
                    [rel for _d, rel, _sz, _is_r in prior_available],
                    tmp / "in",
                )
                rollup_paths = [
                    staged[rel] for _d, rel, _sz, is_r in prior_available if is_r
                ]
                fallback_entries = [
                    (h_day, staged[rel])
                    for h_day, rel, _sz, is_r in prior_available
                    if not is_r
                ]

                if rollup_paths:
                    paths_sql = _sql_path_list(rollup_paths)
                    if rollup_bin_factor == 1:
                        con.execute(
                            f"""
                            INSERT INTO sparse_bins
                            SELECT
                                r.composite_figi,
                                CAST(r.trading_date AS DATE) AS hist_date,
                                r.bin_idx,
                                COALESCE(r.settled_volume, 0)::DOUBLE * sf.vol_adj AS adj_vol
                            FROM read_parquet({paths_sql}, hive_partitioning=false) AS r
                            INNER JOIN split_factors AS sf
                              ON r.composite_figi = sf.composite_figi
                             AND CAST(r.trading_date AS DATE) = sf.hist_date
                            """
                        )
                    else:
                        con.execute(
                            f"""
                            INSERT INTO sparse_bins
                            SELECT
                                r.composite_figi,
                                CAST(r.trading_date AS DATE) AS hist_date,
                                CAST(r.bin_idx // {rollup_bin_factor} AS SMALLINT) AS bin_idx,
                                COALESCE(SUM(r.settled_volume), 0)::DOUBLE * sf.vol_adj AS adj_vol
                            FROM read_parquet({paths_sql}, hive_partitioning=false) AS r
                            INNER JOIN split_factors AS sf
                              ON r.composite_figi = sf.composite_figi
                             AND CAST(r.trading_date AS DATE) = sf.hist_date
                            GROUP BY r.composite_figi, hist_date, bin_idx, sf.vol_adj
                            """
                        )

                # Fallback for any prior date built without tod_10s_daily rollups.
                for h_day, local_bar in fallback_entries:
                    bar_sql = _quote_sql_str(str(local_bar))
                    con.execute(
                        f"""
                        INSERT INTO sparse_bins
                        SELECT
                            b.composite_figi,
                            DATE '{h_day.isoformat()}' AS hist_date,
                            CAST((b.sec_since_open - 1) // {bin_width_s} AS SMALLINT) AS bin_idx,
                            COALESCE(SUM(b.settled_volume), 0)::DOUBLE * sf.vol_adj AS adj_vol
                        FROM read_parquet({bar_sql}) AS b
                        INNER JOIN split_factors AS sf
                          ON b.composite_figi = sf.composite_figi
                         AND sf.hist_date = DATE '{h_day.isoformat()}'
                        WHERE b.is_rth
                          AND b.sec_since_open >= 1
                          AND b.sec_since_open <= {STANDARD_RTH_DURATION_S}
                        GROUP BY b.composite_figi, bin_idx, sf.vol_adj
                        """
                    )

                # Rank available full prior trading days per instrument (1 = most recent).
                con.execute(
                    """
                    INSERT INTO figi_days
                    SELECT
                        composite_figi,
                        hist_date,
                        CAST(
                            row_number() OVER (
                                PARTITION BY composite_figi
                                ORDER BY hist_date DESC
                            ) AS TINYINT
                        ) AS day_rank
                    FROM (SELECT DISTINCT composite_figi, hist_date FROM sparse_bins)
                    """
                )

            # Create bin grid & neighborhood pooling map:
            # - bin_idx = 0 (09:30:01-09:30:10 opening auction): unpooled (only itself)
            # - bin_idx in 1..5 (rest of opening minute): radius <= 1 within [1..5]
            # - bin_idx >= 6 (09:31:01+): radius = pool_radius within [1..num_bins-1]
            con.execute(
                f"""
                CREATE TEMP TABLE bin_grid AS
                SELECT CAST(i AS SMALLINT) AS bin_idx
                FROM range(0, {num_bins}) t(i)
                """
            )
            pool_pairs: list[tuple[int, int]] = [(0, 0)]
            for b in range(1, num_bins):
                if b <= 5:
                    r = min(1, pool_radius)
                    lo, hi = max(1, b - r), min(5, b + r)
                else:
                    lo, hi = max(1, b - pool_radius), min(num_bins - 1, b + pool_radius)
                for src_b in range(lo, hi + 1):
                    pool_pairs.append((b, src_b))
            con.execute(
                "CREATE TEMP TABLE v10s_pool_map (target_bin SMALLINT, src_bin SMALLINT)"
            )
            con.executemany("INSERT INTO v10s_pool_map VALUES (?, ?)", pool_pairs)

            # Output accumulator table populated in bounded instrument batches (`FLOAT` stats).
            con.execute(
                """
                CREATE TEMP TABLE tod_out (
                    trading_date DATE NOT NULL,
                    composite_figi VARCHAR NOT NULL,
                    bin_end_s INTEGER NOT NULL,
                    bin_width_s SMALLINT NOT NULL,
                    sample_days_5td TINYINT NOT NULL,
                    sample_days_20td TINYINT NOT NULL,
                    sample_days_60td TINYINT NOT NULL,
                    v10s_zero_frac_20td FLOAT,

                    v10s_mean_5td FLOAT, v10s_log_mean_5td FLOAT, v10s_log_std_5td FLOAT,
                    v10s_log_med_5td FLOAT, v10s_log_mad_5td FLOAT,
                    v10s_mean_20td FLOAT, v10s_log_mean_20td FLOAT, v10s_log_std_20td FLOAT,
                    v10s_log_med_20td FLOAT, v10s_log_mad_20td FLOAT,
                    v10s_mean_60td FLOAT, v10s_log_mean_60td FLOAT, v10s_log_std_60td FLOAT,
                    v10s_log_med_60td FLOAT, v10s_log_mad_60td FLOAT,

                    v60s_mean_5td FLOAT, v60s_log_mean_5td FLOAT, v60s_log_std_5td FLOAT,
                    v60s_log_med_5td FLOAT, v60s_log_mad_5td FLOAT,
                    v60s_mean_20td FLOAT, v60s_log_mean_20td FLOAT, v60s_log_std_20td FLOAT,
                    v60s_log_med_20td FLOAT, v60s_log_mad_20td FLOAT,
                    v60s_mean_60td FLOAT, v60s_log_mean_60td FLOAT, v60s_log_std_60td FLOAT,
                    v60s_log_med_60td FLOAT, v60s_log_mad_60td FLOAT,

                    v300s_mean_5td FLOAT, v300s_log_mean_5td FLOAT, v300s_log_std_5td FLOAT,
                    v300s_log_med_5td FLOAT, v300s_log_mad_5td FLOAT,
                    v300s_mean_20td FLOAT, v300s_log_mean_20td FLOAT, v300s_log_std_20td FLOAT,
                    v300s_log_med_20td FLOAT, v300s_log_mad_20td FLOAT,
                    v300s_mean_60td FLOAT, v300s_log_mean_60td FLOAT, v300s_log_std_60td FLOAT,
                    v300s_log_med_60td FLOAT, v300s_log_mad_60td FLOAT,

                    vcum_mean_5td FLOAT, vcum_log_mean_5td FLOAT, vcum_log_std_5td FLOAT,
                    vcum_log_med_5td FLOAT, vcum_log_mad_5td FLOAT,
                    vcum_mean_20td FLOAT, vcum_log_mean_20td FLOAT, vcum_log_std_20td FLOAT,
                    vcum_log_med_20td FLOAT, vcum_log_mad_20td FLOAT,
                    vcum_mean_60td FLOAT, vcum_log_mean_60td FLOAT, vcum_log_std_60td FLOAT,
                    vcum_log_med_60td FLOAT, vcum_log_mad_60td FLOAT
                )
                """
            )

            def _metric_stats_sql(col: str, log_col: str, prefix: str) -> str:
                parts: list[str] = []
                for w in (5, 20, 60):
                    parts.append(
                        f"""
                        CASE WHEN max_rank >= {w}
                            THEN CAST(avg({col}) FILTER (WHERE day_rank <= {w}) AS FLOAT)
                            END AS {prefix}_mean_{w}td,
                        CASE WHEN max_rank >= {w}
                            THEN CAST(avg({log_col}) FILTER (WHERE day_rank <= {w}) AS FLOAT)
                            END AS {prefix}_log_mean_{w}td,
                        CASE WHEN max_rank >= {w}
                            THEN CAST(
                                stddev_samp({log_col}) FILTER (WHERE day_rank <= {w}) AS FLOAT
                            )
                            END AS {prefix}_log_std_{w}td,
                        CASE WHEN max_rank >= {w}
                            THEN CAST(median({log_col}) FILTER (WHERE day_rank <= {w}) AS FLOAT)
                            END AS {prefix}_log_med_{w}td,
                        CASE WHEN max_rank >= {w}
                            THEN CAST(
                                {_MAD_SCALE}
                                * CAST(mad({log_col}) FILTER (WHERE day_rank <= {w}) AS DOUBLE)
                                AS FLOAT
                            )
                            END AS {prefix}_log_mad_{w}td
                        """
                    )
                return ",\n".join(parts)

            v60_stats = _metric_stats_sql("v60s", "lv60s", "v60s")
            v300_stats = _metric_stats_sql("v300s", "lv300s", "v300s")
            vcum_stats = _metric_stats_sql("vcum", "lvcum", "vcum")
            v10_stats = _metric_stats_sql("v10s", "lv10s", "v10s")

            for batch_start in range(0, len(active_figis), _TOD_INSTRUMENT_BATCH_SIZE):
                batch = active_figis[batch_start : batch_start + _TOD_INSTRUMENT_BATCH_SIZE]
                con.execute("CREATE OR REPLACE TEMP TABLE batch_figis (composite_figi VARCHAR)")
                con.executemany(
                    "INSERT INTO batch_figis VALUES (?)", [(f,) for f in batch]
                )

                con.execute(
                    f"""
                    INSERT INTO tod_out
                    WITH batch_days AS (
                        SELECT fd.composite_figi, fd.hist_date, fd.day_rank,
                               max(fd.day_rank) OVER (PARTITION BY fd.composite_figi) AS max_rank
                        FROM figi_days AS fd
                        SEMI JOIN batch_figis AS bf ON fd.composite_figi = bf.composite_figi
                    ),
                    dense_10s AS (
                        SELECT
                            bd.composite_figi,
                            bd.day_rank,
                            bd.max_rank,
                            g.bin_idx,
                            COALESCE(sb.adj_vol, 0.0) AS v10s
                        FROM batch_days AS bd
                        CROSS JOIN bin_grid AS g
                        LEFT JOIN sparse_bins AS sb
                          ON sb.composite_figi = bd.composite_figi
                         AND sb.hist_date = bd.hist_date
                         AND sb.bin_idx = g.bin_idx
                    ),
                    rolled AS (
                        SELECT
                            composite_figi,
                            day_rank,
                            max_rank,
                            bin_idx,
                            v10s,
                            ln(1.0 + v10s) AS lv10s,
                            SUM(v10s) OVER (
                                PARTITION BY composite_figi, day_rank
                                ORDER BY bin_idx
                                ROWS BETWEEN {bins_per_60s - 1} PRECEDING AND CURRENT ROW
                            ) AS v60s,
                            SUM(v10s) OVER (
                                PARTITION BY composite_figi, day_rank
                                ORDER BY bin_idx
                                ROWS BETWEEN {bins_per_300s - 1} PRECEDING AND CURRENT ROW
                            ) AS v300s,
                            SUM(v10s) OVER (
                                PARTITION BY composite_figi, day_rank
                                ORDER BY bin_idx
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS vcum
                        FROM dense_10s
                    ),
                    rolled_log AS (
                        SELECT
                            composite_figi,
                            day_rank,
                            max_rank,
                            bin_idx,
                            v10s,
                            lv10s,
                            v60s,
                            ln(1.0 + v60s) AS lv60s,
                            v300s,
                            ln(1.0 + v300s) AS lv300s,
                            vcum,
                            ln(1.0 + vcum) AS lvcum
                        FROM rolled
                    ),
                    direct_agg AS (
                        SELECT
                            composite_figi,
                            bin_idx,
                            CAST(LEAST(max(max_rank), 5) AS TINYINT) AS sample_days_5td,
                            CAST(LEAST(max(max_rank), 20) AS TINYINT) AS sample_days_20td,
                            CAST(LEAST(max(max_rank), 60) AS TINYINT) AS sample_days_60td,
                            CASE WHEN max(max_rank) >= 20
                                THEN CAST(
                                    avg(CASE WHEN v10s <= 0.0 THEN 1.0 ELSE 0.0 END)
                                        FILTER (WHERE day_rank <= 20)
                                    AS FLOAT
                                )
                            END AS v10s_zero_frac_20td,
                            {v60_stats},
                            {v300_stats},
                            {vcum_stats}
                        FROM rolled_log
                        GROUP BY composite_figi, bin_idx, max_rank
                    ),
                    pooled_v10s AS (
                        SELECT
                            r.composite_figi,
                            pm.target_bin AS bin_idx,
                            {v10_stats}
                        FROM rolled_log AS r
                        INNER JOIN v10s_pool_map AS pm ON r.bin_idx = pm.src_bin
                        GROUP BY r.composite_figi, pm.target_bin, r.max_rank
                    )
                    SELECT
                        DATE '{trading_date.isoformat()}' AS trading_date,
                        d.composite_figi,
                        CAST((d.bin_idx + 1) * {bin_width_s} AS INTEGER) AS bin_end_s,
                        CAST({bin_width_s} AS SMALLINT) AS bin_width_s,
                        d.sample_days_5td,
                        d.sample_days_20td,
                        d.sample_days_60td,
                        d.v10s_zero_frac_20td,

                        p.v10s_mean_5td, p.v10s_log_mean_5td, p.v10s_log_std_5td,
                        p.v10s_log_med_5td, p.v10s_log_mad_5td,
                        p.v10s_mean_20td, p.v10s_log_mean_20td, p.v10s_log_std_20td,
                        p.v10s_log_med_20td, p.v10s_log_mad_20td,
                        p.v10s_mean_60td, p.v10s_log_mean_60td, p.v10s_log_std_60td,
                        p.v10s_log_med_60td, p.v10s_log_mad_60td,

                        d.v60s_mean_5td, d.v60s_log_mean_5td, d.v60s_log_std_5td,
                        d.v60s_log_med_5td, d.v60s_log_mad_5td,
                        d.v60s_mean_20td, d.v60s_log_mean_20td, d.v60s_log_std_20td,
                        d.v60s_log_med_20td, d.v60s_log_mad_20td,
                        d.v60s_mean_60td, d.v60s_log_mean_60td, d.v60s_log_std_60td,
                        d.v60s_log_med_60td, d.v60s_log_mad_60td,

                        d.v300s_mean_5td, d.v300s_log_mean_5td, d.v300s_log_std_5td,
                        d.v300s_log_med_5td, d.v300s_log_mad_5td,
                        d.v300s_mean_20td, d.v300s_log_mean_20td, d.v300s_log_std_20td,
                        d.v300s_log_med_20td, d.v300s_log_mad_20td,
                        d.v300s_mean_60td, d.v300s_log_mean_60td, d.v300s_log_std_60td,
                        d.v300s_log_med_60td, d.v300s_log_mad_60td,

                        d.vcum_mean_5td, d.vcum_log_mean_5td, d.vcum_log_std_5td,
                        d.vcum_log_med_5td, d.vcum_log_mad_5td,
                        d.vcum_mean_20td, d.vcum_log_mean_20td, d.vcum_log_std_20td,
                        d.vcum_log_med_20td, d.vcum_log_mad_20td,
                        d.vcum_mean_60td, d.vcum_log_mean_60td, d.vcum_log_std_60td,
                        d.vcum_log_med_60td, d.vcum_log_mad_60td
                    FROM direct_agg AS d
                    INNER JOIN pooled_v10s AS p
                      ON d.composite_figi = p.composite_figi
                     AND d.bin_idx = p.bin_idx
                    """
                )

            copy_opts = _parquet_copy_options(config)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM tod_out ORDER BY composite_figi, bin_end_s
                ) TO {_quote_sql_str(str(out_local))} ({copy_opts})
                """
            )

            ok, reason = verify_local_parquet(out_local)
            if not ok:
                raise OSError(f"tod_volume_profiles verification failed ({reason}): {out_local}")

            row_count, distinct_inst = con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT composite_figi) "
                f"FROM read_parquet({_quote_sql_str(str(out_local))})"
            ).fetchone()
        finally:
            con.close()

        out_size = os.path.getsize(out_local)
        output_uri = derived_storage.upload_file(out_local, out_rel)

    receipt = StageReceipt(
        stage=TOD_PROFILES_STAGE,
        trading_date=trading_date.isoformat(),
        schema_version=TOD_PROFILES_SCHEMA_VERSION,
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
            "bin_width_s": bin_width_s,
            "num_bins": num_bins,
        },
    )
    return BaselineBuildResult(
        stage=TOD_PROFILES_STAGE,
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        history_days_used=len(prior_available),
        receipt=receipt,
    )
