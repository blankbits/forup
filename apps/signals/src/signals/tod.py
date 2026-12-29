"""Lossless on-demand TOD volume baseline scoring from `tod_10s_daily` (and `trades_1s` fallback).

Reads strictly prior full-session trading days `d < trading_date` read-only via `forup_lake`,
applying causal split adjustments from `refdata/silver/splits.parquet` over
`d < execution_date <= trading_date` into `trading_date`'s share basis.

Does NOT materialize daily `tod_volume_profiles` tables — scores only the sparse
`(composite_figi, bin_end_s)` coordinates requested by detectors.
"""

from __future__ import annotations

import datetime as dt
import tempfile
from collections.abc import Callable
from pathlib import Path

import duckdb
from forup_lake.calendar import (
    STANDARD_RTH_DURATION_S,
    min_effective_days,
    prior_trading_days,
    session_info,
)
from forup_lake.duckdb_utils import bulk_insert_unnest as _bulk_insert_unnest
from forup_lake.duckdb_utils import (
    configure_duckdb_from_config,
    settled_bar_exprs,
)
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.duckdb_utils import sql_path_list as _sql_path_list
from forup_lake.paths import tod_10s_daily_rel_path, trades_1s_rel_path
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import (
    StorageBackend,
    discover_prior_date_inputs,
    prune_staging_cache,
    stage_local_inputs_parallel,
)

from signals.config import SignalsConfig

TOD_10S_ROLLUP_BIN_WIDTH_S = 10
_TOD_INSTRUMENT_BATCH_SIZE = 100
_MAD_SCALE = 1.4826


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: SignalsConfig, temp_dir: Path
) -> None:
    configure_duckdb_from_config(con, config.parquet, temp_dir, preserve_insertion_order=False)


def _build_v10s_pool_pairs(num_bins: int, pool_radius: int) -> list[tuple[int, int]]:
    """Build `(target_bin, src_bin)` pooling map with symmetric open/close auction isolation."""
    if num_bins <= 0:
        return []
    if num_bins == 1:
        return [(0, 0)]
    last_bin = num_bins - 1
    interior_hi = max(1, last_bin - 1)
    pool_pairs: list[tuple[int, int]] = [(0, 0)]
    for b in range(1, last_bin):
        if b <= 5:
            r = min(1, pool_radius)
            lo, hi = max(1, b - r), min(min(5, interior_hi), b + r)
        elif b >= last_bin - 5:
            r = min(1, pool_radius)
            lo, hi = max(max(1, last_bin - 5), b - r), min(interior_hi, b + r)
        else:
            lo, hi = max(1, b - pool_radius), min(interior_hi, b + pool_radius)
        for src_b in range(lo, hi + 1):
            pool_pairs.append((b, src_b))
    pool_pairs.append((last_bin, last_bin))
    return pool_pairs


def _tod_metric_stats_sql(
    col: str, log_col: str, prefix: str, tod_windows: tuple[int, ...]
) -> str:
    """Lossless `DOUBLE` aggregation expressions over strict `td_offset <= W` windows."""
    parts: list[str] = []
    for w in tod_windows:
        min_days = min_effective_days(w)
        flt = f"td_offset <= {w}"
        mad_expr = f"{_MAD_SCALE} * CAST(mad({log_col}) FILTER (WHERE {flt}) AS DOUBLE)"
        std_expr = f"COALESCE(stddev_samp({log_col}) FILTER (WHERE {flt}), 0.0)"
        parts.append(
            f"""
            CASE WHEN COUNT(DISTINCT td_offset) FILTER (WHERE {flt}) >= {min_days}
                THEN avg({col}) FILTER (WHERE {flt})
                END AS {prefix}_mean_{w}td,
            CASE WHEN COUNT(DISTINCT td_offset) FILTER (WHERE {flt}) >= {min_days}
                THEN avg({log_col}) FILTER (WHERE {flt})
                END AS {prefix}_log_mean_{w}td,
            CASE WHEN COUNT(DISTINCT td_offset) FILTER (WHERE {flt}) >= {min_days}
                THEN stddev_samp({log_col}) FILTER (WHERE {flt})
                END AS {prefix}_log_std_{w}td,
            CASE WHEN COUNT(DISTINCT td_offset) FILTER (WHERE {flt}) >= {min_days}
                THEN CAST(median({log_col}) FILTER (WHERE {flt}) AS DOUBLE)
                END AS {prefix}_log_med_{w}td,
            CASE WHEN COUNT(DISTINCT td_offset) FILTER (WHERE {flt}) >= {min_days}
                THEN CASE WHEN ({mad_expr}) > 0 THEN ({mad_expr}) ELSE ({std_expr}) END
                END AS {prefix}_log_mad_{w}td
            """
        )
    return ",\n".join(parts)


def discover_prior_tod_inputs(
    trading_date: dt.date,
    max_window_td: int,
    derived_storage: StorageBackend,
    *,
    exclude_early_close: bool = False,
    preferred_rel_fn: Callable[[dt.date], str] | None = tod_10s_daily_rel_path,
    known_file_sizes: dict[str, int] | None = None,
) -> list[tuple[dt.date, str, int, bool]]:
    """Return `(hist_date, rel_path, size_bytes, is_rollup)` strictly `< trading_date`.

    Strict rolling `td` scoring passes `exclude_early_close=False` and censors early closes
    inside `[T - max_window_td, T - 1]` rather than stretching past `T - max_window_td`.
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


def _map_rate_bin_blend(
    target_bin: int,
    *,
    is_early_close: bool,
    target_num_bins: int,
    full_num_bins: int,
    bin_width_s: int,
    session_duration_s: int,
    close_anchor_s: int,
) -> tuple[int, float]:
    """Return `(close_bin, close_weight)` smoothly blending open- to close-anchored rate bins.

    On regular sessions, returns `(target_bin, 0.0)`.
    On early-close sessions with `close_anchor_s > 0`, linearly ramps `close_weight` from `0.0`
    at `session_duration_s - close_anchor_s` to `1.0` over the first half of the anchor window
    (`ramp_s = max(bin_width_s, close_anchor_s // 2)`), keeping `close_weight = 1.0` in the
    final half so the closing auction matches prior full sessions exactly.
    """
    if not is_early_close or close_anchor_s <= 0:
        return target_bin, 0.0
    anchor_start_s = session_duration_s - close_anchor_s
    ramp_s = max(bin_width_s, close_anchor_s // 2)
    bin_end_s = (target_bin + 1) * bin_width_s
    close_bin = full_num_bins - (target_num_bins - target_bin)
    if bin_end_s <= anchor_start_s:
        return target_bin, 0.0
    if bin_end_s >= anchor_start_s + ramp_s:
        return close_bin, 1.0
    close_weight = (bin_end_s - anchor_start_s) / float(ramp_s)
    return close_bin, close_weight


def _build_v10s_blend_pool_rows(
    needed_bin_specs: set[tuple[int, int, float]],
    num_bins: int,
    pool_radius: int,
) -> list[tuple[int, int, float, int, int]]:
    """Build `(target_bin, close_bin, close_weight, open_src, close_src)` pooling map."""
    if num_bins <= 0 or not needed_bin_specs:
        return []
    last_bin = num_bins - 1
    interior_hi = max(1, last_bin - 1)
    base_map: dict[int, list[int]] = {}
    for tb, sb in _build_v10s_pool_pairs(num_bins, pool_radius):
        base_map.setdefault(tb, []).append(sb)

    rows: list[tuple[int, int, float, int, int]] = []
    for t_bin, c_bin, c_wt in sorted(needed_bin_specs):
        if c_wt <= 0.0:
            for sb in base_map.get(t_bin, [t_bin]):
                rows.append((t_bin, c_bin, c_wt, sb, sb))
        elif c_wt >= 1.0:
            for sb in base_map.get(c_bin, [c_bin]):
                rows.append((t_bin, c_bin, c_wt, sb, sb))
        else:
            r = (
                min(1, pool_radius)
                if (t_bin <= 5 or t_bin >= last_bin - 5 or c_bin <= 5 or c_bin >= last_bin - 5)
                else pool_radius
            )
            open_lo = max(1, last_bin - 5) if t_bin >= last_bin - 5 else 1
            open_hi = min(5, interior_hi) if t_bin <= 5 else interior_hi
            close_lo = max(1, last_bin - 5) if c_bin >= last_bin - 5 else 1
            close_hi = min(5, interior_hi) if c_bin <= 5 else interior_hi
            seen_pairs: set[tuple[int, int]] = set()
            for k in range(-r, r + 1):
                open_src = min(max(open_lo, t_bin + k), open_hi)
                close_src = min(max(close_lo, c_bin + k), close_hi)
                pair = (open_src, close_src)
                if pair in seen_pairs:
                    continue
                seen_pairs.add(pair)
                rows.append((t_bin, c_bin, c_wt, open_src, close_src))
    return rows


def compute_tod_baselines_for_points(
    trading_date: dt.date,
    needed_bins: set[tuple[str, int]],
    *,
    config: SignalsConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_file_sizes: dict[str, int] | None = None,
    rollup_cache_dir: Path | None = None,
    scratch_root: Path | None = None,
) -> tuple[dict[tuple[str, int], dict[str, float]], int]:
    """Compute lossless `DOUBLE` TOD baselines on-demand ONLY for requested `(figi, bin_end_s)`.

    Enforces strict NYSE calendar windows `[T - W, T - 1]` (censoring early closes inside the
    window without stretching past `T - W`), smooth dual-anchor close blending on early-close
    target sessions, symmetric open/close auction isolation, and `MAD == 0` fallback to
    `stddev_samp`.

    Returns `(lookup, history_days_used)` where `lookup[(figi, bin_end_s)]` maps stat name -> float.
    """
    if not needed_bins:
        return {}, 0

    sess = session_info(trading_date)
    bin_width_s = int(config.tod.tod_bin_width_s)
    if STANDARD_RTH_DURATION_S % bin_width_s != 0:
        raise ValueError(f"tod_bin_width_s ({bin_width_s}) must divide {STANDARD_RTH_DURATION_S}")
    if sess.session_duration_s % bin_width_s != 0:
        raise ValueError(
            f"tod_bin_width_s ({bin_width_s}) must divide session duration "
            f"{sess.session_duration_s}"
        )

    full_num_bins = STANDARD_RTH_DURATION_S // bin_width_s
    target_num_bins = sess.session_duration_s // bin_width_s
    bins_per_60s = max(1, 60 // bin_width_s)
    bins_per_300s = max(1, 300 // bin_width_s)
    pool_radius = max(0, int(config.tod.tod_v10s_pool_radius_bins))
    close_anchor_s = max(0, int(config.tod.early_close_close_anchor_s))
    tod_windows = tuple(sorted(set(int(w) for w in config.tod.tod_windows_td)))

    use_10s_rollup = bin_width_s % TOD_10S_ROLLUP_BIN_WIDTH_S == 0
    rollup_bin_factor = bin_width_s // TOD_10S_ROLLUP_BIN_WIDTH_S if use_10s_rollup else 1

    max_window = max(tod_windows)
    calendar_days = prior_trading_days(trading_date, max_window, exclude_early_close=False)
    n_cal = len(calendar_days)
    calendar_rows: list[tuple[dt.date, int, bool]] = [
        (d, n_cal - idx, session_info(d).is_early_close) for idx, d in enumerate(calendar_days)
    ]

    prior_available = discover_prior_tod_inputs(
        trading_date,
        max_window,
        derived_storage,
        exclude_early_close=False,
        preferred_rel_fn=tod_10s_daily_rel_path if use_10s_rollup else None,
        known_file_sizes=known_file_sizes,
    )
    # Censor early closes inside the strict [T - max_window, T - 1] window.
    full_prior_available = [
        entry for entry in prior_available if not session_info(entry[0]).is_early_close
    ]
    if not full_prior_available:
        return {}, 0

    hist_days = [d for d, _rel, _sz, _is_rollup in full_prior_available]
    needed_quads: list[tuple[str, int, int, float]] = []
    seen_quads: set[tuple[str, int]] = set()
    for figi, bin_end_s in sorted(needed_bins):
        if not (bin_width_s <= bin_end_s <= sess.session_duration_s):
            continue
        t_bin = (bin_end_s // bin_width_s) - 1
        if (figi, t_bin) in seen_quads:
            continue
        seen_quads.add((figi, t_bin))
        c_bin, c_wt = _map_rate_bin_blend(
            t_bin,
            is_early_close=sess.is_early_close,
            target_num_bins=target_num_bins,
            full_num_bins=full_num_bins,
            bin_width_s=bin_width_s,
            session_duration_s=sess.session_duration_s,
            close_anchor_s=close_anchor_s,
        )
        needed_quads.append((figi, t_bin, c_bin, c_wt))

    if not needed_quads:
        return {}, len(full_prior_available)
    needed_figis = sorted({figi for figi, _tb, _cb, _cw in needed_quads})

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="sig_tod_pt_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        rollup_rels = [rel for _d, rel, _sz, is_r in full_prior_available if is_r]
        fallback_rels = [rel for _d, rel, _sz, is_r in full_prior_available if not is_r]
        rollup_stage_dir = rollup_cache_dir or (tmp / "in")

        rollup_expected_sizes = {rel: sz for _d, rel, sz, is_r in full_prior_available if is_r}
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
            for h_day, rel, _sz, is_r in full_prior_available
            if not is_r
        ]
        if rollup_paths and rollup_cache_dir is not None:
            prune_staging_cache(
                rollup_cache_dir, keep_paths=set(rollup_paths), max_files=160
            )

        # Keep only non-identity split rows (typically 0-50 rows across 60td instead of ~30k).
        needed_figis_set = set(needed_figis)
        sparse_split_rows = [
            (figi, d, p_adj, v_adj, flag)
            for d, figi, p_adj, v_adj, flag in refdata.split_factor_rows(hist_days, trading_date)
            if figi in needed_figis_set
        ]

        needed_by_figi: dict[str, list[tuple[int, int, float]]] = {}
        needed_specs: set[tuple[int, int, float]] = set()
        for f_id, t_bin, c_bin, c_wt in needed_quads:
            needed_by_figi.setdefault(f_id, []).append((t_bin, c_bin, c_wt))
            needed_specs.add((t_bin, c_bin, c_wt))

        pool_rows = _build_v10s_blend_pool_rows(needed_specs, full_num_bins, pool_radius)

        v60_stats = _tod_metric_stats_sql("v60s", "lv60s", "v60s", tod_windows)
        v300_stats = _tod_metric_stats_sql("v300s", "lv300s", "v300s", tod_windows)
        vcum_stats = _tod_metric_stats_sql("vcum", "lvcum", "vcum", tod_windows)
        v10_stats = _tod_metric_stats_sql("v10s", "lv10s", "v10s", tod_windows)
        sample_days_sql = ",\n".join(
            f"CAST(COUNT(DISTINCT td_offset) FILTER (WHERE td_offset <= {w}) AS TINYINT) "
            f"AS sample_days_{w}td"
            for w in tod_windows
        )
        sample_cols_sql = ", ".join(f"d.sample_days_{w}td" for w in tod_windows)
        metric_select_sql = ",\n".join(
            f"{tbl}.{pref}_mean_{w}td, {tbl}.{pref}_log_mean_{w}td, "
            f"{tbl}.{pref}_log_std_{w}td, {tbl}.{pref}_log_med_{w}td, "
            f"{tbl}.{pref}_log_mad_{w}td"
            for tbl, pref in (("p", "v10s"), ("d", "v60s"), ("d", "v300s"), ("d", "vcum"))
            for w in tod_windows
        )
        zero_frac_min_20 = min_effective_days(20)

        lookup: dict[tuple[str, int], dict[str, float]] = {}

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            con.execute(
                """
                CREATE TEMP TABLE calendar_window (
                    hist_date DATE,
                    td_offset SMALLINT,
                    is_early_close BOOLEAN
                )
                """
            )
            _bulk_insert_unnest(
                con,
                "calendar_window",
                ("DATE", "SMALLINT", "BOOLEAN"),
                calendar_rows,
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
            _bulk_insert_unnest(
                con,
                "split_factors",
                ("VARCHAR", "DATE", "DOUBLE", "DOUBLE", "BOOLEAN"),
                sparse_split_rows,
            )
            con.execute(
                """
                CREATE TEMP TABLE v10s_pool_map (
                    target_bin SMALLINT,
                    close_bin SMALLINT,
                    close_weight DOUBLE,
                    open_src SMALLINT,
                    close_src SMALLINT
                )
                """
            )
            _bulk_insert_unnest(
                con,
                "v10s_pool_map",
                ("SMALLINT", "SMALLINT", "DOUBLE", "SMALLINT", "SMALLINT"),
                pool_rows,
            )

            paths_sql = _sql_path_list(rollup_paths) if rollup_paths else ""

            # Batch over instruments so sparse_bins + sparse_cum stay well under 1 GB RAM.
            for batch_start in range(0, len(needed_figis), _TOD_INSTRUMENT_BATCH_SIZE):
                batch_figis = needed_figis[
                    batch_start : batch_start + _TOD_INSTRUMENT_BATCH_SIZE
                ]
                batch_rows = [
                    (f_id, t_bin, c_bin, c_wt)
                    for f_id in batch_figis
                    for t_bin, c_bin, c_wt in needed_by_figi[f_id]
                ]
                con.execute("CREATE OR REPLACE TEMP TABLE batch_figis (composite_figi VARCHAR)")
                _bulk_insert_unnest(
                    con,
                    "batch_figis",
                    ("VARCHAR",),
                    [(f,) for f in batch_figis],
                )
                con.execute(
                    "CREATE OR REPLACE TEMP TABLE needed_bins "
                    "(composite_figi VARCHAR, target_bin SMALLINT, "
                    "close_bin SMALLINT, close_weight DOUBLE)"
                )
                _bulk_insert_unnest(
                    con,
                    "needed_bins",
                    ("VARCHAR", "SMALLINT", "SMALLINT", "DOUBLE"),
                    batch_rows,
                )
                con.execute(
                    """
                    CREATE OR REPLACE TEMP TABLE sparse_bins (
                        composite_figi VARCHAR,
                        hist_date DATE,
                        bin_idx SMALLINT,
                        adj_vol DOUBLE
                    )
                    """
                )

                if rollup_paths:
                    if rollup_bin_factor == 1:
                        con.execute(
                            f"""
                            INSERT INTO sparse_bins
                            SELECT
                                r.composite_figi,
                                CAST(r.trading_date AS DATE) AS hist_date,
                                r.bin_idx,
                                COALESCE(r.settled_volume, 0)::DOUBLE
                                    * COALESCE(sf.vol_adj, 1.0) AS adj_vol
                            FROM read_parquet({paths_sql}, hive_partitioning=false) AS r
                            SEMI JOIN batch_figis AS bf
                              ON r.composite_figi = bf.composite_figi
                            INNER JOIN calendar_window AS cw
                              ON CAST(r.trading_date AS DATE) = cw.hist_date
                             AND NOT cw.is_early_close
                            LEFT JOIN split_factors AS sf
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
                                COALESCE(SUM(r.settled_volume), 0)::DOUBLE
                                    * COALESCE(sf.vol_adj, 1.0) AS adj_vol
                            FROM read_parquet({paths_sql}, hive_partitioning=false) AS r
                            SEMI JOIN batch_figis AS bf
                              ON r.composite_figi = bf.composite_figi
                            INNER JOIN calendar_window AS cw
                              ON CAST(r.trading_date AS DATE) = cw.hist_date
                             AND NOT cw.is_early_close
                            LEFT JOIN split_factors AS sf
                              ON r.composite_figi = sf.composite_figi
                             AND CAST(r.trading_date AS DATE) = sf.hist_date
                            GROUP BY r.composite_figi, hist_date, bin_idx, sf.vol_adj
                            """
                        )

                for h_day, local_bar in fallback_entries:
                    bar_sql = _quote_sql_str(str(local_bar))
                    sh_expr, sl_expr, _sc, sv_expr, _sdv = settled_bar_exprs(
                        con, bar_sql, table_alias="b"
                    )
                    con.execute(
                        f"""
                        INSERT INTO sparse_bins
                        WITH valid_figis AS (
                            SELECT b.composite_figi
                            FROM read_parquet({bar_sql}) AS b
                            SEMI JOIN batch_figis AS bf
                              ON b.composite_figi = bf.composite_figi
                            WHERE b.is_rth
                            GROUP BY b.composite_figi
                            HAVING max({sh_expr}) IS NOT NULL AND min({sl_expr}) IS NOT NULL
                        )
                        SELECT
                            b.composite_figi,
                            DATE '{h_day.isoformat()}' AS hist_date,
                            CAST((b.sec_since_open - 1) // {bin_width_s} AS SMALLINT) AS bin_idx,
                            COALESCE(SUM({sv_expr}), 0)::DOUBLE
                                * COALESCE(sf.vol_adj, 1.0) AS adj_vol
                        FROM read_parquet({bar_sql}) AS b
                        SEMI JOIN valid_figis AS vf
                          ON b.composite_figi = vf.composite_figi
                        INNER JOIN calendar_window AS cw
                          ON cw.hist_date = DATE '{h_day.isoformat()}'
                         AND NOT cw.is_early_close
                        LEFT JOIN split_factors AS sf
                          ON b.composite_figi = sf.composite_figi
                         AND sf.hist_date = DATE '{h_day.isoformat()}'
                        WHERE b.is_rth
                          AND b.sec_since_open >= 1
                          AND b.sec_since_open <= {STANDARD_RTH_DURATION_S}
                        GROUP BY b.composite_figi, bin_idx, sf.vol_adj
                        """
                    )

                rel = con.sql(
                    f"""
                    WITH figi_days AS (
                        SELECT DISTINCT
                            sb.composite_figi,
                            cw.td_offset,
                            sb.hist_date
                        FROM sparse_bins AS sb
                        INNER JOIN calendar_window AS cw
                          ON sb.hist_date = cw.hist_date
                         AND NOT cw.is_early_close
                    ),
                    sparse_ranked AS (
                        SELECT
                            sb.composite_figi,
                            cw.td_offset,
                            sb.bin_idx,
                            sb.adj_vol
                        FROM sparse_bins AS sb
                        INNER JOIN calendar_window AS cw
                          ON sb.hist_date = cw.hist_date
                         AND NOT cw.is_early_close
                    ),
                    sparse_cum AS (
                        SELECT
                            composite_figi,
                            td_offset,
                            bin_idx,
                            SUM(adj_vol) OVER (
                                PARTITION BY composite_figi, td_offset
                                ORDER BY bin_idx
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS cum_vol
                        FROM sparse_ranked
                    ),
                    target_day_grid AS (
                        SELECT
                            nb.composite_figi,
                            fd.td_offset,
                            nb.target_bin,
                            nb.close_bin,
                            nb.close_weight,
                            CAST(nb.target_bin - {bins_per_60s} AS SMALLINT) AS o60_bin,
                            CAST(nb.target_bin - {bins_per_300s} AS SMALLINT) AS o300_bin,
                            CAST(nb.close_bin - {bins_per_60s} AS SMALLINT) AS c60_bin,
                            CAST(nb.close_bin - {bins_per_300s} AS SMALLINT) AS c300_bin
                        FROM needed_bins AS nb
                        INNER JOIN figi_days AS fd
                          ON nb.composite_figi = fd.composite_figi
                    ),
                    t_o0 AS (
                        SELECT g.*, COALESCE(s.cum_vol, 0.0) AS vcum
                        FROM target_day_grid AS g
                        ASOF LEFT JOIN sparse_cum AS s
                          ON g.composite_figi = s.composite_figi
                         AND g.td_offset = s.td_offset
                         AND g.target_bin >= s.bin_idx
                    ),
                    t_o60 AS (
                        SELECT a.*, GREATEST(0.0, a.vcum - COALESCE(s.cum_vol, 0.0)) AS v60s_open
                        FROM t_o0 AS a
                        ASOF LEFT JOIN sparse_cum AS s
                          ON a.composite_figi = s.composite_figi
                         AND a.td_offset = s.td_offset
                         AND a.o60_bin >= s.bin_idx
                    ),
                    t_o300 AS (
                        SELECT a.*, GREATEST(0.0, a.vcum - COALESCE(s.cum_vol, 0.0)) AS v300s_open
                        FROM t_o60 AS a
                        ASOF LEFT JOIN sparse_cum AS s
                          ON a.composite_figi = s.composite_figi
                         AND a.td_offset = s.td_offset
                         AND a.o300_bin >= s.bin_idx
                    ),
                    t_c0 AS (
                        SELECT a.*, COALESCE(s.cum_vol, 0.0) AS ccum
                        FROM t_o300 AS a
                        ASOF LEFT JOIN sparse_cum AS s
                          ON a.composite_figi = s.composite_figi
                         AND a.td_offset = s.td_offset
                         AND a.close_bin >= s.bin_idx
                    ),
                    t_c60 AS (
                        SELECT a.*, GREATEST(0.0, a.ccum - COALESCE(s.cum_vol, 0.0)) AS v60s_close
                        FROM t_c0 AS a
                        ASOF LEFT JOIN sparse_cum AS s
                          ON a.composite_figi = s.composite_figi
                         AND a.td_offset = s.td_offset
                         AND a.c60_bin >= s.bin_idx
                    ),
                    target_vals AS (
                        SELECT
                            b.composite_figi,
                            b.td_offset,
                            b.target_bin,
                            (
                                (1.0 - b.close_weight) * COALESCE(sb_o.adj_vol, 0.0)
                                + b.close_weight * COALESCE(sb_c.adj_vol, 0.0)
                            ) AS v10s,
                            (
                                (1.0 - b.close_weight) * b.v60s_open
                                + b.close_weight * b.v60s_close
                            ) AS v60s,
                            ln(
                                1.0
                                + (1.0 - b.close_weight) * b.v60s_open
                                + b.close_weight * b.v60s_close
                            ) AS lv60s,
                            (
                                (1.0 - b.close_weight) * b.v300s_open
                                + b.close_weight
                                  * GREATEST(0.0, b.ccum - COALESCE(s300.cum_vol, 0.0))
                            ) AS v300s,
                            ln(
                                1.0
                                + (1.0 - b.close_weight) * b.v300s_open
                                + b.close_weight
                                  * GREATEST(0.0, b.ccum - COALESCE(s300.cum_vol, 0.0))
                            ) AS lv300s,
                            b.vcum,
                            ln(1.0 + b.vcum) AS lvcum
                        FROM t_c60 AS b
                        ASOF LEFT JOIN sparse_cum AS s300
                          ON b.composite_figi = s300.composite_figi
                         AND b.td_offset = s300.td_offset
                         AND b.c300_bin >= s300.bin_idx
                        LEFT JOIN sparse_ranked AS sb_o
                          ON b.composite_figi = sb_o.composite_figi
                         AND b.td_offset = sb_o.td_offset
                         AND b.target_bin = sb_o.bin_idx
                        LEFT JOIN sparse_ranked AS sb_c
                          ON b.composite_figi = sb_c.composite_figi
                         AND b.td_offset = sb_c.td_offset
                         AND b.close_bin = sb_c.bin_idx
                    ),
                    direct_agg AS (
                        SELECT
                            composite_figi,
                            target_bin AS bin_idx,
                            {sample_days_sql},
                            CASE WHEN COUNT(DISTINCT td_offset) FILTER (WHERE td_offset <= 20)
                                      >= {zero_frac_min_20}
                                THEN avg(CASE WHEN v10s <= 0.0 THEN 1.0 ELSE 0.0 END)
                                    FILTER (WHERE td_offset <= 20)
                            END AS v10s_zero_frac_20td,
                            {v60_stats},
                            {v300_stats},
                            {vcum_stats}
                        FROM target_vals
                        GROUP BY composite_figi, target_bin
                    ),
                    pooled_samples AS (
                        SELECT
                            nb.composite_figi,
                            nb.target_bin,
                            fd.td_offset,
                            (
                                (1.0 - pm.close_weight) * COALESCE(sr_o.adj_vol, 0.0)
                                + pm.close_weight * COALESCE(sr_c.adj_vol, 0.0)
                            ) AS v10s,
                            ln(
                                1.0
                                + (1.0 - pm.close_weight) * COALESCE(sr_o.adj_vol, 0.0)
                                + pm.close_weight * COALESCE(sr_c.adj_vol, 0.0)
                            ) AS lv10s
                        FROM needed_bins AS nb
                        INNER JOIN v10s_pool_map AS pm
                          ON nb.target_bin = pm.target_bin
                         AND nb.close_bin = pm.close_bin
                         AND nb.close_weight = pm.close_weight
                        INNER JOIN figi_days AS fd ON nb.composite_figi = fd.composite_figi
                        LEFT JOIN sparse_ranked AS sr_o
                          ON nb.composite_figi = sr_o.composite_figi
                         AND fd.td_offset = sr_o.td_offset
                         AND pm.open_src = sr_o.bin_idx
                        LEFT JOIN sparse_ranked AS sr_c
                          ON nb.composite_figi = sr_c.composite_figi
                         AND fd.td_offset = sr_c.td_offset
                         AND pm.close_src = sr_c.bin_idx
                    ),
                    pooled_v10s AS (
                        SELECT
                            composite_figi,
                            target_bin AS bin_idx,
                            {v10_stats}
                        FROM pooled_samples
                        GROUP BY composite_figi, target_bin
                    )
                    SELECT
                        d.composite_figi,
                        CAST((d.bin_idx + 1) * {bin_width_s} AS INTEGER) AS bin_end_s,
                        {sample_cols_sql},
                        d.v10s_zero_frac_20td,
                        {metric_select_sql}
                    FROM direct_agg AS d
                    INNER JOIN pooled_v10s AS p
                      ON d.composite_figi = p.composite_figi
                     AND d.bin_idx = p.bin_idx
                    """
                )
                cols = list(rel.columns)
                for row in rel.fetchall():
                    figi = str(row[0])
                    bin_end_s = int(row[1])
                    stats: dict[str, float] = {}
                    for i in range(2, len(cols)):
                        val = row[i]
                        if val is not None and isinstance(val, (int, float)):
                            stats[cols[i]] = float(val)
                    lookup[(figi, bin_end_s)] = stats
        finally:
            con.close()

    return lookup, len(full_prior_available)
