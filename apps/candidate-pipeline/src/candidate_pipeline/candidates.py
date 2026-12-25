"""Stage 1C: Structural level-touch candidate detection + causal rolling volume z-scores.

Reads:
- `derived/bars_1s/trades_1s/` (live-tape OHLCV for `trading_date`, RTH only)
- `derived/baselines/session_levels/` (strictly `< trading_date` settled split-adjusted levels)
- `derived/baselines/tod_volume_profiles/` (strictly `< trading_date` uniform 10s TOD baselines)

Writes:
- `derived/candidates/level_touches/v={version}/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet`

Key guarantees:
- **Strictly causal (`<= signal_ts_ns`)**: zero forward returns or future data.
- **Price-eligible triggers only**: evaluated on RTH `trades_1s` bars with `high IS NOT NULL`.
- **Explicit `approach_side`**: classifies `from_below`, `from_above`, and `gapped_beyond`.
- **Simultaneous multi-window collapse**: multiple windows touched at the same
  `(composite_figi, bucket_end_ts, level_side)` collapse into one canonical candidate row
  (`levels_touched`, `max_window_td`, `primary_level_price`, `level_count_touched`).
- **Dense clock-second `RANGE` windows**: `vol_10s`, `vol_60s`, `vol_300s`, `cum_vol` and
  same-session local burst z-scores (`10s vs prior 300s`, `60s vs prior 1800s`, strictly
  excluding the current window) operate over exact clock seconds, never sparse row counts.
- **Decoupled from cutoffs**: emits all structural touches with full TOD-matched and
  local-burst volume z-scores attached for downstream filtering and modeling.
"""

from __future__ import annotations

import datetime as dt
import gc
import math
import os
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from candidate_pipeline.bars import TOD_10S_ROLLUP_BIN_WIDTH_S
from candidate_pipeline.baselines import (
    compute_tod_baselines_for_points,
    discover_prior_baseline_inputs,
)
from candidate_pipeline.calendar import trading_days_between
from candidate_pipeline.config import PipelineConfig
from candidate_pipeline.manifest import StageReceipt, hash_input_fingerprints
from candidate_pipeline.storage import (
    StorageBackend,
    level_touches_rel_path,
    session_levels_rel_path,
    stage_local_input,
    tod_10s_daily_rel_path,
    tod_profiles_rel_path,
    trades_1s_rel_path,
    verify_local_parquet,
)
from candidate_pipeline.universe import RefdataSnapshot

LEVEL_TOUCHES_STAGE = "level_touches"
LEVEL_TOUCHES_SCHEMA_VERSION = 2

_LEVEL_WINDOWS = (1, 5, 20, 60)
_TOD_WINDOWS = (5, 20, 60)


@dataclass(frozen=True)
class CandidatesBuildResult:
    trading_date: dt.date
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    receipt: StageReceipt


def _quote_sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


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


def _safe_z(
    obs_vol: float, log_loc: float | None, log_scale: float | None, z_eps: float
) -> float | None:
    if log_loc is None or log_scale is None:
        return None
    if not (math.isfinite(log_loc) and math.isfinite(log_scale)):
        return None
    denom = max(float(log_scale), z_eps)
    return (math.log1p(max(0.0, obs_vol)) - float(log_loc)) / denom


def _safe_ratio(num: float, den: float | None) -> float | None:
    if den is None or not math.isfinite(den) or den <= 0.0:
        return None
    return num / den


def _lerp(a: float | None, b: float | None, alpha: float) -> float | None:
    if b is None:
        return None
    if a is None:
        return b
    return a + (b - a) * alpha


def _bulk_insert_unnest(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    col_types: tuple[str, ...],
    rows: list[tuple[object, ...]],
) -> None:
    """Bulk-insert Python tuples via DuckDB UNNEST (~100x faster than executemany)."""
    if not rows:
        return
    cols_data = [[row[i] for row in rows] for i in range(len(col_types))]
    exprs = ", ".join(f"unnest(?::{dtype}[])" for dtype in col_types)
    con.execute(f"INSERT INTO {table_name} SELECT {exprs}", cols_data)


def _local_burst_z_from_lookup(
    current_vol: float,
    burst_lookup: dict[tuple[str, int, int, int], int],
    figi: str,
    sec_since_open: int,
    *,
    bucket_s: int,
    lookback_s: int,
    min_prior_buckets: int,
    z_eps: float,
) -> tuple[float | None, float | None]:
    """Compute causal same-session burst z-score & linear ratio strictly excluding current window.

    Uses exact DuckDB-aggregated prior bucket volumes keyed by `(figi, sec_since_open, bucket_s, k)`
    where bucket `k` covers `(sec_since_open - (k + 1) * bucket_s, sec_since_open - k * bucket_s]`.
    """
    max_buckets = (lookback_s // bucket_s) - 1
    prior_vols: list[float] = []
    for k in range(1, max_buckets + 1):
        end_s = sec_since_open - k * bucket_s
        start_s = end_s - bucket_s
        if start_s < 0:
            break
        prior_vols.append(float(burst_lookup.get((figi, sec_since_open, bucket_s, k), 0)))

    if len(prior_vols) < min_prior_buckets:
        return None, None

    mean_lin = sum(prior_vols) / len(prior_vols)
    ratio = (current_vol / mean_lin) if mean_lin > 0.0 else None

    logs = [math.log1p(max(0.0, v)) for v in prior_vols]
    n = len(logs)
    mean_log = sum(logs) / n
    var_log = sum((x - mean_log) ** 2 for x in logs) / (n - 1) if n > 1 else 0.0
    std_log = math.sqrt(max(0.0, var_log))
    z_val = (math.log1p(max(0.0, current_vol)) - mean_log) / max(std_log, z_eps)
    return z_val, ratio


def _classify_touch(
    *,
    side: str,
    level_price: float,
    bar_open: float,
    bar_high: float,
    bar_low: float,
    prev_rth_close: float | None,
    is_first_price_bar: bool,
    eps: float,
) -> str | None:
    """Return `approach_side` if bar touches/crosses `level_price`, else `None`."""
    hi_thresh = level_price * (1.0 - eps)
    lo_thresh = level_price * (1.0 + eps)

    if side == "high":
        if is_first_price_bar:
            if bar_open >= hi_thresh:
                return "gapped_beyond"
            if bar_high >= hi_thresh:
                return "from_below"
            return None
        if prev_rth_close is not None and prev_rth_close > lo_thresh:
            # Stock was already above this high (e.g. gapped above) and pulls back to test it.
            if bar_low <= lo_thresh:
                return "from_above"
            return None
        if bar_high >= hi_thresh:
            return "from_below"
        return None

    # side == "low"
    if is_first_price_bar:
        if bar_open <= lo_thresh:
            return "gapped_beyond"
        if bar_low <= lo_thresh:
            return "from_above"
        return None
    if prev_rth_close is not None and prev_rth_close < hi_thresh:
        # Stock was already below this low (e.g. gapped below) and bounces to test it.
        if bar_high >= hi_thresh:
            return "from_below"
        return None
    if bar_low <= lo_thresh:
        return "from_above"
    return None


def _build_tod_lookup(
    con: duckdb.DuckDBPyConnection,
    tod_local: Path,
    figis: set[str],
) -> dict[tuple[str, int], dict[str, float | None]]:
    """Load TOD profile rows only for instruments that triggered at least one candidate."""
    if not figis:
        return {}
    con.execute("CREATE OR REPLACE TEMP TABLE cand_figis (composite_figi VARCHAR)")
    _bulk_insert_unnest(con, "cand_figis", ("VARCHAR",), [(f,) for f in sorted(figis)])

    tod_sql = _quote_sql_str(str(tod_local))
    rel = con.sql(
        f"""
        SELECT p.*
        FROM read_parquet({tod_sql}, hive_partitioning=false) AS p
        SEMI JOIN cand_figis AS cf ON p.composite_figi = cf.composite_figi
        """
    )
    cols = list(rel.columns)
    rows = rel.fetchall()
    lookup: dict[tuple[str, int], dict[str, float | None]] = {}
    figi_idx = cols.index("composite_figi")
    bin_idx = cols.index("bin_end_s")
    skip_cols = {
        "trading_date", "composite_figi", "bin_end_s", "bin_width_s", "year", "month", "date",
    }
    for r in rows:
        key = (str(r[figi_idx]), int(r[bin_idx]))
        lookup[key] = {
            cols[i]: (
                float(r[i])
                if r[i] is not None and isinstance(r[i], (int, float))
                else None
            )
            for i in range(len(cols))
            if cols[i] not in skip_cols
        }
    return lookup


def candidate_input_fingerprints(
    trading_date: dt.date,
    *,
    config: PipelineConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot | None = None,
    known_bars_sizes: dict[str, int] | None = None,
) -> dict[str, str]:
    """Compute consistent upstream input fingerprints for `level_touches`."""
    bars_rel = trades_1s_rel_path(trading_date)
    levels_rel = session_levels_rel_path(trading_date)
    bars_sz = (
        known_bars_sizes.get(bars_rel)
        if known_bars_sizes is not None
        else derived_storage.file_size(bars_rel)
    ) or 0
    levels_sz = derived_storage.file_size(levels_rel) or 0

    fps = {
        "trades_1s_size": str(bars_sz),
        "session_levels_size": str(levels_sz),
    }
    if refdata is not None:
        bin_width_s = int(config.baselines.tod_bin_width_s)
        use_10s = bin_width_s % TOD_10S_ROLLUP_BIN_WIDTH_S == 0
        prior_tod = discover_prior_baseline_inputs(
            trading_date,
            max(config.baselines.tod_windows_td),
            derived_storage,
            exclude_early_close=True,
            preferred_rel_fn=tod_10s_daily_rel_path if use_10s else None,
            known_file_sizes=known_bars_sizes,
        )
        fps["tod_mode"] = "on_demand"
        fps["splits_sha256"] = refdata.splits_sha256[:16]
        fps["tod_prior_sig"] = hash_input_fingerprints(
            {d.isoformat(): f"{'r' if is_r else 'b'}:{sz}" for d, _r, sz, is_r in prior_tod}
        )
    else:
        tod_rel = tod_profiles_rel_path(trading_date)
        fps["tod_mode"] = "materialized"
        fps["tod_profiles_size"] = str(derived_storage.file_size(tod_rel) or 0)
    return fps


def detect_level_touches_for_date(
    trading_date: dt.date,
    *,
    config: PipelineConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot | None = None,
    known_bars_sizes: dict[str, int] | None = None,
    rollup_cache_dir: Path | None = None,
    scratch_root: Path | None = None,
) -> CandidatesBuildResult:
    """Detect structural level-touch candidates + attach causal volume z-scores for one date.

    When `refdata` is provided, computes lossless `DOUBLE` TOD baselines on-demand from
    `tod_10s_daily` ONLY for the `(composite_figi, bin_end_s)` points actually touched on
    `trading_date` (avoiding materialized daily `tod_volume_profiles`). Falls back to a
    pre-built `tod_volume_profiles` file when `refdata` is omitted.
    """
    bars_rel = trades_1s_rel_path(trading_date)
    levels_rel = session_levels_rel_path(trading_date)
    tod_rel = tod_profiles_rel_path(trading_date)

    required: list[tuple[str, str]] = [
        ("trades_1s", bars_rel),
        ("session_levels", levels_rel),
    ]
    if refdata is None:
        required.append(("tod_volume_profiles", tod_rel))
    for label, rel in required:
        if not derived_storage.exists(rel):
            raise FileNotFoundError(
                f"Missing required {label} for {trading_date.isoformat()}: "
                f"{derived_storage.uri_for(rel)}"
            )

    version = int(config.candidates.version)
    out_rel = level_touches_rel_path(trading_date, version=version)
    input_fps = candidate_input_fingerprints(
        trading_date,
        config=config,
        derived_storage=derived_storage,
        refdata=refdata,
        known_bars_sizes=known_bars_sizes,
    )
    inputs_hash = hash_input_fingerprints(input_fps)
    config_hash = config.stage_config_hash(LEVEL_TOUCHES_STAGE)

    eps = float(config.candidates.touch_epsilon_bps) / 10_000.0
    retouch_mode = config.candidates.retouch_mode.strip().lower()
    excursion_frac = float(config.candidates.retouch_excursion_bps) / 10_000.0
    cooldown_s = int(config.candidates.retouch_cooldown_s)
    z_eps = float(config.candidates.z_eps)
    bin_width_s = int(config.baselines.tod_bin_width_s)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="cp_cand_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        bars_local = stage_local_input(derived_storage, bars_rel, tmp / "in")
        levels_local = stage_local_input(derived_storage, levels_rel, tmp / "in")
        tod_local = (
            stage_local_input(derived_storage, tod_rel, tmp / "in")
            if refdata is None
            else None
        )
        out_local = tmp / "level_touches.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            bars_sql = _quote_sql_str(str(bars_local))
            levels_sql = _quote_sql_str(str(levels_local))

            # 1. Load session_levels for trading_date.
            level_rel = con.sql(f"SELECT * FROM read_parquet({levels_sql})")
            level_cols = list(level_rel.columns)
            levels_by_figi: dict[str, dict[str, Any]] = {}
            for row in level_rel.fetchall():
                rec = dict(zip(level_cols, row, strict=True))
                levels_by_figi[str(rec["composite_figi"])] = rec

            # 2. Compute exact dense clock-second rolling windows & running price context
            #    in DuckDB over RTH live-tape `trades_1s` bars.
            #    In the default `retouch_mode == "none"`, find each `(figi, side, window_td)`
            #    first-touch second in DuckDB first, then aggregate rolling windows ONLY for
            #    those ~600-1,000 touched `(figi, sec_since_open)` points (no full-session
            #    RANGE window buffers and no 2M-row Python fetchall).
            has_touched_points_table = False
            if retouch_mode == "none":
                level_unions = [
                    f"""
                    SELECT
                        composite_figi,
                        '{side}' AS side,
                        CAST({w} AS SMALLINT) AS window_td,
                        CAST({side}_{w}td AS DOUBLE) * (1.0 - {eps!r}) AS hi_thresh,
                        CAST({side}_{w}td AS DOUBLE) * (1.0 + {eps!r}) AS lo_thresh
                    FROM read_parquet({levels_sql})
                    WHERE {side}_{w}td IS NOT NULL AND {side}_{w}td_date IS NOT NULL
                    """
                    for side in ("high", "low")
                    for w in _LEVEL_WINDOWS
                ]
                con.execute(
                    "CREATE TEMP TABLE active_levels AS " + " UNION ALL ".join(level_unions)
                )
                con.execute(
                    f"""
                    CREATE TEMP TABLE touched_points AS
                    WITH price_bars AS (
                        SELECT
                            b.composite_figi,
                            b.sec_since_open,
                            b.open,
                            b.high,
                            b.low,
                            last_value(b.close IGNORE NULLS) OVER (
                                PARTITION BY b.composite_figi
                                ORDER BY b.sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                            ) AS prev_rth_close,
                            COUNT(b.high) OVER (
                                PARTITION BY b.composite_figi
                                ORDER BY b.sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS price_bar_seq
                        FROM read_parquet({bars_sql}) AS b
                        SEMI JOIN (SELECT DISTINCT composite_figi FROM active_levels) AS af
                          ON b.composite_figi = af.composite_figi
                        WHERE b.is_rth
                    ),
                    eligible AS (
                        SELECT * FROM price_bars WHERE high IS NOT NULL AND low IS NOT NULL
                    ),
                    first_touches AS (
                        SELECT
                            b.composite_figi,
                            al.side,
                            al.window_td,
                            MIN(b.sec_since_open) AS sec_since_open
                        FROM eligible AS b
                        INNER JOIN active_levels AS al
                          ON b.composite_figi = al.composite_figi
                        WHERE (
                            al.side = 'high' AND (
                                (b.price_bar_seq = 1
                                    AND (b.open >= al.hi_thresh OR b.high >= al.hi_thresh))
                                OR (b.price_bar_seq > 1
                                    AND b.prev_rth_close IS NOT NULL
                                    AND b.prev_rth_close > al.lo_thresh
                                    AND b.low <= al.lo_thresh)
                                OR (b.price_bar_seq > 1
                                    AND (b.prev_rth_close IS NULL
                                        OR b.prev_rth_close <= al.lo_thresh)
                                    AND b.high >= al.hi_thresh)
                            )
                        ) OR (
                            al.side = 'low' AND (
                                (b.price_bar_seq = 1
                                    AND (b.open <= al.lo_thresh OR b.low <= al.lo_thresh))
                                OR (b.price_bar_seq > 1
                                    AND b.prev_rth_close IS NOT NULL
                                    AND b.prev_rth_close < al.hi_thresh
                                    AND b.high >= al.hi_thresh)
                                OR (b.price_bar_seq > 1
                                    AND (b.prev_rth_close IS NULL
                                        OR b.prev_rth_close >= al.hi_thresh)
                                    AND b.low <= al.lo_thresh)
                            )
                        )
                        GROUP BY b.composite_figi, al.side, al.window_td
                    )
                    SELECT DISTINCT composite_figi, sec_since_open
                    FROM first_touches
                    """
                )
                has_touched_points_table = True
                bars_rel_q = con.sql(
                    f"""
                    WITH agg AS (
                        SELECT
                            tp.composite_figi,
                            tp.sec_since_open,
                            COALESCE(
                                SUM(b.volume) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 10
                                ),
                                0
                            )::BIGINT AS vol_10s,
                            COALESCE(
                                SUM(b.volume) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 60
                                ),
                                0
                            )::BIGINT AS vol_60s,
                            COALESCE(
                                SUM(b.volume) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 300
                                ),
                                0
                            )::BIGINT AS vol_300s,
                            COALESCE(SUM(b.volume), 0)::BIGINT AS cum_vol,
                            COALESCE(
                                SUM(b.dollar_volume) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 60
                                ),
                                0.0
                            )::DOUBLE AS dollar_vol_60s,
                            COALESCE(SUM(b.dollar_volume), 0.0)::DOUBLE AS cum_dollar_vol,
                            COALESCE(
                                SUM(b.trade_count) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 10
                                ),
                                0
                            )::UINTEGER AS trade_count_10s,
                            COALESCE(
                                SUM(b.trade_count) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 60
                                ),
                                0
                            )::UINTEGER AS trade_count_60s,
                            COALESCE(
                                SUM(b.iso_volume) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 60
                                ),
                                0
                            )::BIGINT AS iso_vol_60s,
                            COALESCE(
                                SUM(b.odd_lot_volume) FILTER (
                                    WHERE b.sec_since_open > tp.sec_since_open - 60
                                ),
                                0
                            )::BIGINT AS odd_lot_vol_60s,
                            arg_min(b.open, b.sec_since_open) FILTER (
                                WHERE b.open IS NOT NULL
                            ) AS rth_open_price,
                            max(b.high) AS intraday_high_so_far,
                            min(b.low) AS intraday_low_so_far,
                            arg_max(b.close, b.sec_since_open) FILTER (
                                WHERE b.close IS NOT NULL
                                  AND b.sec_since_open < tp.sec_since_open
                            ) AS prev_rth_close,
                            COUNT(b.high) AS price_bar_seq
                        FROM touched_points AS tp
                        INNER JOIN read_parquet({bars_sql}) AS b
                          ON b.composite_figi = tp.composite_figi
                         AND b.is_rth
                         AND b.sec_since_open <= tp.sec_since_open
                        GROUP BY tp.composite_figi, tp.sec_since_open
                    )
                    SELECT
                        b.composite_figi,
                        b.ticker,
                        b.bucket_end_ts,
                        b.sec_since_open,
                        b.open,
                        b.high,
                        b.low,
                        b.close,
                        CASE WHEN b.volume > 0
                            THEN b.dollar_volume::DOUBLE / b.volume
                            ELSE NULL
                        END AS vwap,
                        b.volume,
                        b.has_later_corrected_trade,
                        a.vol_10s,
                        a.vol_60s,
                        a.vol_300s,
                        a.cum_vol,
                        a.dollar_vol_60s,
                        a.cum_dollar_vol,
                        a.trade_count_10s,
                        a.trade_count_60s,
                        a.iso_vol_60s,
                        a.odd_lot_vol_60s,
                        a.rth_open_price,
                        a.intraday_high_so_far,
                        a.intraday_low_so_far,
                        a.prev_rth_close,
                        a.price_bar_seq
                    FROM agg AS a
                    INNER JOIN read_parquet({bars_sql}) AS b
                      ON b.composite_figi = a.composite_figi
                     AND b.sec_since_open = a.sec_since_open
                     AND b.is_rth
                    WHERE b.high IS NOT NULL AND b.low IS NOT NULL
                    ORDER BY b.composite_figi, b.sec_since_open
                    """
                )
            else:
                bars_rel_q = con.sql(
                    f"""
                    WITH rth AS (
                        SELECT
                            b.composite_figi,
                            b.ticker,
                            b.bucket_end_ts,
                            b.sec_since_open,
                            b.open,
                            b.high,
                            b.low,
                            b.close,
                            CASE WHEN b.volume > 0
                                THEN b.dollar_volume::DOUBLE / b.volume
                                ELSE NULL
                            END AS vwap,
                            b.volume,
                            b.dollar_volume,
                            b.trade_count,
                            b.iso_volume,
                            b.odd_lot_volume,
                            b.has_later_corrected_trade
                        FROM read_parquet({bars_sql}) AS b
                        SEMI JOIN read_parquet({levels_sql}) AS l
                          ON b.composite_figi = l.composite_figi
                        WHERE b.is_rth
                    ),
                    enriched AS (
                        SELECT
                            composite_figi,
                            ticker,
                            bucket_end_ts,
                            sec_since_open,
                            open,
                            high,
                            low,
                            close,
                            vwap,
                            volume,
                            has_later_corrected_trade,
                            SUM(volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 9 PRECEDING AND CURRENT ROW
                            )::BIGINT AS vol_10s,
                            SUM(volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 59 PRECEDING AND CURRENT ROW
                            )::BIGINT AS vol_60s,
                            SUM(volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 299 PRECEDING AND CURRENT ROW
                            )::BIGINT AS vol_300s,
                            SUM(volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            )::BIGINT AS cum_vol,
                            SUM(dollar_volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 59 PRECEDING AND CURRENT ROW
                            )::DOUBLE AS dollar_vol_60s,
                            SUM(dollar_volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            )::DOUBLE AS cum_dollar_vol,
                            SUM(trade_count) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 9 PRECEDING AND CURRENT ROW
                            )::UINTEGER AS trade_count_10s,
                            SUM(trade_count) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 59 PRECEDING AND CURRENT ROW
                            )::UINTEGER AS trade_count_60s,
                            SUM(iso_volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 59 PRECEDING AND CURRENT ROW
                            )::BIGINT AS iso_vol_60s,
                            SUM(odd_lot_volume) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                RANGE BETWEEN 59 PRECEDING AND CURRENT ROW
                            )::BIGINT AS odd_lot_vol_60s,
                            first_value(open IGNORE NULLS) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS rth_open_price,
                            max(high) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS intraday_high_so_far,
                            min(low) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS intraday_low_so_far,
                            last_value(close IGNORE NULLS) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                            ) AS prev_rth_close,
                            COUNT(high) OVER (
                                PARTITION BY composite_figi
                                ORDER BY sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            ) AS price_bar_seq
                        FROM rth
                    )
                    SELECT *
                    FROM enriched
                    WHERE high IS NOT NULL AND low IS NOT NULL
                    ORDER BY composite_figi, sec_since_open
                    """
                )
            bar_cols = list(bars_rel_q.columns)
            col_idx = {c: i for i, c in enumerate(bar_cols)}
            bar_rows = bars_rel_q.fetchall()

            # 3. Walk per-instrument bars causally to emit collapsed level-touch candidates.
            raw_candidates: list[dict[str, Any]] = []
            bars_by_figi: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
            for row in bar_rows:
                bars_by_figi[str(row[col_idx["composite_figi"]])].append(row)

            age_cache: dict[dt.date, int] = {}

            def _level_age_td(level_date: dt.date) -> int:
                if level_date not in age_cache:
                    age_cache[level_date] = trading_days_between(level_date, trading_date)
                return age_cache[level_date]

            for figi, inst_bars in bars_by_figi.items():
                lv = levels_by_figi.get(figi)
                if lv is None:
                    continue

                # Build active levels for this instrument: (side, window_td, price, level_date).
                active_levels: dict[tuple[str, int], tuple[float, dt.date]] = {}
                for side in ("high", "low"):
                    for w in _LEVEL_WINDOWS:
                        px = lv.get(f"{side}_{w}td")
                        dt_val = lv.get(f"{side}_{w}td_date")
                        if px is not None and dt_val is not None:
                            d_obj = (
                                dt_val
                                if isinstance(dt_val, dt.date)
                                else dt.date.fromisoformat(str(dt_val))
                            )
                            active_levels[(side, w)] = (float(px), d_obj)

                if not active_levels:
                    continue

                # Per-(side, window_td) state:
                # touch_count, armed (for cooldown retouch), last_touch_sec, away_since_sec
                touch_count: dict[tuple[str, int], int] = defaultdict(int)
                armed: dict[tuple[str, int], bool] = {k: True for k in active_levels}
                away_since: dict[tuple[str, int], int | None] = {k: None for k in active_levels}

                for row in inst_bars:
                    sec = int(row[col_idx["sec_since_open"]])
                    b_open = float(row[col_idx["open"]])
                    b_high = float(row[col_idx["high"]])
                    b_low = float(row[col_idx["low"]])
                    b_close = float(row[col_idx["close"]])
                    prev_close_rth = (
                        None
                        if row[col_idx["prev_rth_close"]] is None
                        else float(row[col_idx["prev_rth_close"]])
                    )
                    is_first_bar = int(row[col_idx["price_bar_seq"]]) == 1

                    # Update cooldown re-arming state before checking touches (if enabled).
                    if retouch_mode == "cooldown":
                        for (side, w), (l_px, _l_dt) in active_levels.items():
                            key = (side, w)
                            if armed[key]:
                                continue
                            dist_away = abs(b_close - l_px) / l_px
                            if dist_away >= excursion_frac:
                                if away_since[key] is None:
                                    away_since[key] = sec
                                elif (sec - away_since[key]) >= cooldown_s:
                                    armed[key] = True
                                    away_since[key] = None
                            else:
                                away_since[key] = None

                    # Detect touches across all windows, grouped by `level_side` for collapse.
                    for side in ("high", "low"):
                        hits: list[tuple[int, float, dt.date, str]] = []
                        for w in _LEVEL_WINDOWS:
                            key = (side, w)
                            if key not in active_levels or not armed[key]:
                                continue
                            l_px, l_dt = active_levels[key]
                            approach = _classify_touch(
                                side=side,
                                level_price=l_px,
                                bar_open=b_open,
                                bar_high=b_high,
                                bar_low=b_low,
                                prev_rth_close=prev_close_rth,
                                is_first_price_bar=is_first_bar,
                                eps=eps,
                            )
                            if approach is not None:
                                hits.append((w, l_px, l_dt, approach))

                        if not hits:
                            continue

                        # Update state for every touched window.
                        for w, _l_px, _l_dt, _app in hits:
                            key = (side, w)
                            touch_count[key] += 1
                            armed[key] = False
                            away_since[key] = None

                        hits.sort(key=lambda h: h[0])
                        min_w = hits[0][0]
                        max_w, primary_px, primary_dt, primary_approach = hits[-1]
                        levels_touched = [f"{w}td_{side}" for w, *_ in hits]
                        t_rank = touch_count[(side, max_w)]
                        bucket_end_ts = int(row[col_idx["bucket_end_ts"]])
                        ticker = str(row[col_idx["ticker"]])
                        event_id = f"{trading_date.isoformat()}:{figi}:{bucket_end_ts}:{side}"
                        episode_id = (
                            f"{trading_date.isoformat()}:{figi}:{side}:{max_w}td:ep{t_rank}"
                        )

                        if side == "high":
                            overshoot_bps = ((b_high - primary_px) / primary_px) * 10_000.0
                        else:
                            overshoot_bps = ((primary_px - b_low) / primary_px) * 10_000.0

                        rth_open_px = (
                            None
                            if row[col_idx["rth_open_price"]] is None
                            else float(row[col_idx["rth_open_price"]])
                        )
                        prev_close_1td = (
                            None if lv.get("prev_close") is None else float(lv["prev_close"])
                        )
                        overnight_gap_bps = (
                            ((rth_open_px - prev_close_1td) / prev_close_1td) * 10_000.0
                            if (rth_open_px is not None and prev_close_1td and prev_close_1td > 0)
                            else None
                        )
                        cum_vol = int(row[col_idx["cum_vol"]])
                        cum_dvol = float(row[col_idx["cum_dollar_vol"]])
                        sess_vwap = (cum_dvol / cum_vol) if cum_vol > 0 else None
                        dist_vwap_bps = (
                            ((b_close - sess_vwap) / sess_vwap) * 10_000.0
                            if (sess_vwap is not None and sess_vwap > 0)
                            else None
                        )
                        vol_60s = int(row[col_idx["vol_60s"]])
                        iso_60s = int(row[col_idx["iso_vol_60s"]])
                        odd_60s = int(row[col_idx["odd_lot_vol_60s"]])

                        raw_candidates.append(
                            {
                                "event_id": event_id,
                                "trading_date": trading_date,
                                "composite_figi": figi,
                                "ticker": ticker,
                                "signal_ts_ns": bucket_end_ts,
                                "sec_since_open": sec,
                                "level_side": side,
                                "approach_side": primary_approach,
                                "levels_touched": levels_touched,
                                "level_count_touched": len(levels_touched),
                                "min_window_td": min_w,
                                "max_window_td": max_w,
                                "primary_level_price": primary_px,
                                "primary_level_date": primary_dt,
                                "primary_level_age_td": _level_age_td(primary_dt),
                                "touch_rank": t_rank,
                                "episode_id": episode_id,
                                "is_first_touch_max_window": (t_rank == 1),
                                "trigger_open": b_open,
                                "trigger_high": b_high,
                                "trigger_low": b_low,
                                "trigger_close": b_close,
                                "trigger_vwap": (
                                    None
                                    if row[col_idx["vwap"]] is None
                                    else float(row[col_idx["vwap"]])
                                ),
                                "overshoot_bps": overshoot_bps,
                                "rth_open_price": rth_open_px,
                                "prev_close": prev_close_1td,
                                "overnight_gap_bps": overnight_gap_bps,
                                "intraday_high_so_far": float(row[col_idx["intraday_high_so_far"]]),
                                "intraday_low_so_far": float(row[col_idx["intraday_low_so_far"]]),
                                "session_vwap_so_far": sess_vwap,
                                "dist_from_vwap_bps": dist_vwap_bps,
                                "avg_range_pct_20td": (
                                    None
                                    if lv.get("avg_range_pct_20td") is None
                                    else float(lv["avg_range_pct_20td"])
                                ),
                                "vol_10s": int(row[col_idx["vol_10s"]]),
                                "vol_60s": vol_60s,
                                "vol_300s": int(row[col_idx["vol_300s"]]),
                                "cum_vol": cum_vol,
                                "dollar_vol_60s": float(row[col_idx["dollar_vol_60s"]]),
                                "cum_dollar_vol": cum_dvol,
                                "trade_count_10s": int(row[col_idx["trade_count_10s"]]),
                                "trade_count_60s": int(row[col_idx["trade_count_60s"]]),
                                "iso_vol_frac_60s": (iso_60s / vol_60s) if vol_60s > 0 else None,
                                "odd_lot_vol_frac_60s": (
                                    (odd_60s / vol_60s) if vol_60s > 0 else None
                                ),
                                "has_later_corrected_trade": bool(
                                    row[col_idx["has_later_corrected_trade"]]
                                ),
                                "history_td_count": int(lv["history_td_count"]),
                                "split_adjusted_any": bool(lv["split_adjusted_any"]),
                            }
                        )

            # Release large per-second bar buffers before secondary queries / TOD scoring.
            del bar_rows, bars_by_figi, bars_rel_q

            # 4a. Compute exact clock-second same-session burst z-scores via DuckDB GROUP BY
            #     over only the candidate `(composite_figi, sec_since_open)` points (no 5M-row
            #     Python fetchall or per-instrument dense prefix arrays).
            cand_figis = {c["composite_figi"] for c in raw_candidates}
            burst_lookup: dict[tuple[str, int, int, int], int] = {}
            if raw_candidates:
                if has_touched_points_table:
                    burst_points_tbl = "touched_points"
                else:
                    burst_points_tbl = "burst_points"
                    cand_points = sorted(
                        {
                            (str(c["composite_figi"]), int(c["sec_since_open"]))
                            for c in raw_candidates
                        }
                    )
                    con.execute(
                        "CREATE OR REPLACE TEMP TABLE burst_points "
                        "(composite_figi VARCHAR, sec_since_open INTEGER)"
                    )
                    _bulk_insert_unnest(
                        con, "burst_points", ("VARCHAR", "INTEGER"), cand_points
                    )

                burst_rows = con.execute(
                    f"""
                    WITH base AS (
                        SELECT
                            tp.composite_figi,
                            tp.sec_since_open,
                            CAST((tp.sec_since_open - b.sec_since_open) // 10 AS SMALLINT) AS b10_k,
                            CAST((tp.sec_since_open - b.sec_since_open) // 60 AS SMALLINT) AS b60_k,
                            b.volume
                        FROM {burst_points_tbl} AS tp
                        INNER JOIN read_parquet({bars_sql}) AS b
                          ON b.composite_figi = tp.composite_figi
                         AND b.is_rth
                         AND b.sec_since_open >= 1
                         AND b.sec_since_open <= tp.sec_since_open - 10
                         AND b.sec_since_open > tp.sec_since_open - 1800
                    ),
                    b10 AS (
                        SELECT
                            composite_figi,
                            sec_since_open,
                            10 AS bucket_s,
                            b10_k AS k,
                            SUM(volume)::BIGINT AS vol
                        FROM base
                        WHERE b10_k BETWEEN 1 AND 29
                        GROUP BY composite_figi, sec_since_open, b10_k
                    ),
                    b60 AS (
                        SELECT
                            composite_figi,
                            sec_since_open,
                            60 AS bucket_s,
                            b60_k AS k,
                            SUM(volume)::BIGINT AS vol
                        FROM base
                        WHERE b60_k BETWEEN 1 AND 29
                        GROUP BY composite_figi, sec_since_open, b60_k
                    )
                    SELECT * FROM b10
                    UNION ALL
                    SELECT * FROM b60
                    """
                ).fetchall()
                for f_id, sec_s, bucket_s, k_val, vol in burst_rows:
                    burst_lookup[(str(f_id), int(sec_s), int(bucket_s), int(k_val))] = int(vol)
                del burst_rows

            for cand in raw_candidates:
                figi = str(cand["composite_figi"])
                sec = int(cand["sec_since_open"])
                burst10_z, _burst10_r = _local_burst_z_from_lookup(
                    float(cand["vol_10s"]),
                    burst_lookup,
                    figi,
                    sec,
                    bucket_s=10,
                    lookback_s=300,
                    min_prior_buckets=6,
                    z_eps=z_eps,
                )
                burst60_z, burst60_r = _local_burst_z_from_lookup(
                    float(cand["vol_60s"]),
                    burst_lookup,
                    figi,
                    sec,
                    bucket_s=60,
                    lookback_s=1800,
                    min_prior_buckets=5,
                    z_eps=z_eps,
                )
                cand["local_burst_10s_vs_300s_z"] = burst10_z
                cand["local_burst_60s_vs_1800s_z"] = burst60_z
                cand["local_burst_60s_ratio"] = burst60_r

            del burst_lookup

            tod_lookup: dict[tuple[str, int], dict[str, float | None]]
            if refdata is None:
                assert tod_local is not None
                tod_lookup = _build_tod_lookup(con, tod_local, cand_figis)
            else:
                tod_lookup = {}
        finally:
            con.close()

        # Reclaim Python/DuckDB memory and staged bars tmpfs (only when staged under tmp).
        if bars_local.is_relative_to(tmp) and bars_local.exists():
            bars_local.unlink(missing_ok=True)
        gc.collect()

        # 4b. Attach TOD-matched z-scores (computed on demand in bounded DuckDB batches).
        if refdata is not None:
            needed_tod_bins: set[tuple[str, int]] = set()
            for cand in raw_candidates:
                f_id = str(cand["composite_figi"])
                sec = int(cand["sec_since_open"])
                bin_lo = ((sec - 1) // bin_width_s) * bin_width_s
                bin_hi = min(23_400, bin_lo + bin_width_s)
                if bin_hi >= bin_width_s:
                    needed_tod_bins.add((f_id, bin_hi))
                if bin_lo >= bin_width_s:
                    needed_tod_bins.add((f_id, bin_lo))
            tod_lookup, _tod_hist_days = compute_tod_baselines_for_points(
                trading_date,
                needed_tod_bins,
                config=config,
                derived_storage=derived_storage,
                refdata=refdata,
                known_file_sizes=known_bars_sizes,
                rollup_cache_dir=rollup_cache_dir,
                scratch_root=scratch_root,
            )

        for cand in raw_candidates:
            figi = cand["composite_figi"]
            sec = int(cand["sec_since_open"])
            bin_lo = ((sec - 1) // bin_width_s) * bin_width_s
            bin_hi = min(23_400, bin_lo + bin_width_s)
            alpha = (sec - bin_lo) / float(bin_width_s) if bin_width_s > 0 else 1.0

            tod_hi = tod_lookup.get((figi, bin_hi)) or {}
            tod_lo = tod_lookup.get((figi, bin_lo)) if bin_lo >= bin_width_s else None

            # Fixed windows (10s, 60s, 300s) directly from exact matching 10s TOD bin.
            for w in _TOD_WINDOWS:
                for win_label, prof_key, obs_key in (
                    ("10s", "v10s", "vol_10s"),
                    ("60s", "v60s", "vol_60s"),
                    ("300s", "v300s", "vol_300s"),
                ):
                    obs_v = float(cand[obs_key])
                    cand[f"vol_z_{win_label}_{w}td"] = _safe_z(
                        obs_v,
                        tod_hi.get(f"{prof_key}_log_mean_{w}td"),
                        tod_hi.get(f"{prof_key}_log_std_{w}td"),
                        z_eps,
                    )
                    cand[f"vol_rz_{win_label}_{w}td"] = _safe_z(
                        obs_v,
                        tod_hi.get(f"{prof_key}_log_med_{w}td"),
                        tod_hi.get(f"{prof_key}_log_mad_{w}td"),
                        z_eps,
                    )

                # Cumulative volume interpolated smoothly inside the 10s bin.
                cum_v = float(cand["cum_vol"])
                c_lmean = (
                    _lerp(
                        tod_lo.get(f"vcum_log_mean_{w}td"),
                        tod_hi.get(f"vcum_log_mean_{w}td"),
                        alpha,
                    )
                    if tod_lo is not None
                    else tod_hi.get(f"vcum_log_mean_{w}td")
                )
                c_lstd = (
                    _lerp(
                        tod_lo.get(f"vcum_log_std_{w}td"),
                        tod_hi.get(f"vcum_log_std_{w}td"),
                        alpha,
                    )
                    if tod_lo is not None
                    else tod_hi.get(f"vcum_log_std_{w}td")
                )
                c_lmed = (
                    _lerp(
                        tod_lo.get(f"vcum_log_med_{w}td"),
                        tod_hi.get(f"vcum_log_med_{w}td"),
                        alpha,
                    )
                    if tod_lo is not None
                    else tod_hi.get(f"vcum_log_med_{w}td")
                )
                c_lmad = (
                    _lerp(
                        tod_lo.get(f"vcum_log_mad_{w}td"),
                        tod_hi.get(f"vcum_log_mad_{w}td"),
                        alpha,
                    )
                    if tod_lo is not None
                    else tod_hi.get(f"vcum_log_mad_{w}td")
                )
                cand[f"cum_vol_z_{w}td"] = _safe_z(cum_v, c_lmean, c_lstd, z_eps)
                cand[f"cum_vol_rz_{w}td"] = _safe_z(cum_v, c_lmed, c_lmad, z_eps)

            # Linear relative volume ratios (20td primary).
            cand["rvol_60s_20td"] = _safe_ratio(
                float(cand["vol_60s"]), tod_hi.get("v60s_mean_20td")
            )
            c_mean_20 = (
                _lerp(
                    tod_lo.get("vcum_mean_20td"),
                    tod_hi.get("vcum_mean_20td"),
                    alpha,
                )
                if tod_lo is not None
                else (
                    (tod_hi.get("vcum_mean_20td") or 0.0) * alpha
                    if tod_hi.get("vcum_mean_20td") is not None
                    else None
                )
            )
            cand["cum_rvol_20td"] = _safe_ratio(float(cand["cum_vol"]), c_mean_20)

        # 5. Materialize typed DuckDB table & write Parquet V2 ZSTD-9.
        schema_cols: list[tuple[str, str]] = [
            ("event_id", "VARCHAR NOT NULL"),
            ("trading_date", "DATE NOT NULL"),
            ("composite_figi", "VARCHAR NOT NULL"),
            ("ticker", "VARCHAR NOT NULL"),
            ("signal_ts_ns", "BIGINT NOT NULL"),
            ("sec_since_open", "INTEGER NOT NULL"),
            ("level_side", "VARCHAR NOT NULL"),
            ("approach_side", "VARCHAR NOT NULL"),
            ("levels_touched", "VARCHAR[] NOT NULL"),
            ("level_count_touched", "TINYINT NOT NULL"),
            ("min_window_td", "SMALLINT NOT NULL"),
            ("max_window_td", "SMALLINT NOT NULL"),
            ("primary_level_price", "DOUBLE NOT NULL"),
            ("primary_level_date", "DATE NOT NULL"),
            ("primary_level_age_td", "SMALLINT NOT NULL"),
            ("touch_rank", "SMALLINT NOT NULL"),
            ("episode_id", "VARCHAR NOT NULL"),
            ("is_first_touch_max_window", "BOOLEAN NOT NULL"),
            ("trigger_open", "DOUBLE NOT NULL"),
            ("trigger_high", "DOUBLE NOT NULL"),
            ("trigger_low", "DOUBLE NOT NULL"),
            ("trigger_close", "DOUBLE NOT NULL"),
            ("trigger_vwap", "DOUBLE"),
            ("overshoot_bps", "DOUBLE NOT NULL"),
            ("rth_open_price", "DOUBLE"),
            ("prev_close", "DOUBLE"),
            ("overnight_gap_bps", "DOUBLE"),
            ("intraday_high_so_far", "DOUBLE NOT NULL"),
            ("intraday_low_so_far", "DOUBLE NOT NULL"),
            ("session_vwap_so_far", "DOUBLE"),
            ("dist_from_vwap_bps", "DOUBLE"),
            ("avg_range_pct_20td", "DOUBLE"),
            ("vol_10s", "BIGINT NOT NULL"),
            ("vol_60s", "BIGINT NOT NULL"),
            ("vol_300s", "BIGINT NOT NULL"),
            ("cum_vol", "BIGINT NOT NULL"),
            ("dollar_vol_60s", "DOUBLE NOT NULL"),
            ("cum_dollar_vol", "DOUBLE NOT NULL"),
            ("trade_count_10s", "UINTEGER NOT NULL"),
            ("trade_count_60s", "UINTEGER NOT NULL"),
            ("iso_vol_frac_60s", "DOUBLE"),
            ("odd_lot_vol_frac_60s", "DOUBLE"),
            ("vol_z_10s_5td", "DOUBLE"),
            ("vol_rz_10s_5td", "DOUBLE"),
            ("vol_z_60s_5td", "DOUBLE"),
            ("vol_rz_60s_5td", "DOUBLE"),
            ("vol_z_300s_5td", "DOUBLE"),
            ("vol_rz_300s_5td", "DOUBLE"),
            ("cum_vol_z_5td", "DOUBLE"),
            ("cum_vol_rz_5td", "DOUBLE"),
            ("vol_z_10s_20td", "DOUBLE"),
            ("vol_rz_10s_20td", "DOUBLE"),
            ("vol_z_60s_20td", "DOUBLE"),
            ("vol_rz_60s_20td", "DOUBLE"),
            ("vol_z_300s_20td", "DOUBLE"),
            ("vol_rz_300s_20td", "DOUBLE"),
            ("cum_vol_z_20td", "DOUBLE"),
            ("cum_vol_rz_20td", "DOUBLE"),
            ("vol_z_10s_60td", "DOUBLE"),
            ("vol_rz_10s_60td", "DOUBLE"),
            ("vol_z_60s_60td", "DOUBLE"),
            ("vol_rz_60s_60td", "DOUBLE"),
            ("vol_z_300s_60td", "DOUBLE"),
            ("vol_rz_300s_60td", "DOUBLE"),
            ("cum_vol_z_60td", "DOUBLE"),
            ("cum_vol_rz_60td", "DOUBLE"),
            ("rvol_60s_20td", "DOUBLE"),
            ("cum_rvol_20td", "DOUBLE"),
            ("local_burst_10s_vs_300s_z", "DOUBLE"),
            ("local_burst_60s_vs_1800s_z", "DOUBLE"),
            ("local_burst_60s_ratio", "DOUBLE"),
            ("has_later_corrected_trade", "BOOLEAN NOT NULL"),
            ("history_td_count", "SMALLINT NOT NULL"),
            ("split_adjusted_any", "BOOLEAN NOT NULL"),
        ]

        out_con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(out_con, config, duck_tmp)
            cols_ddl = ", ".join(f"{name} {dtype}" for name, dtype in schema_cols)
            out_con.execute(f"CREATE TEMP TABLE level_touches ({cols_ddl})")
            if raw_candidates:
                col_names = [name for name, _ in schema_cols]
                col_types = tuple(
                    dtype.replace(" NOT NULL", "") for _, dtype in schema_cols
                )
                insert_rows = [tuple(c[name] for name in col_names) for c in raw_candidates]
                _bulk_insert_unnest(out_con, "level_touches", col_types, insert_rows)

            copy_opts = _parquet_copy_options(config)
            out_con.execute(
                f"""
                COPY (
                    SELECT * FROM level_touches
                    ORDER BY composite_figi, signal_ts_ns, level_side
                ) TO {_quote_sql_str(str(out_local))} ({copy_opts})
                """
            )

            ok, reason = verify_local_parquet(out_local)
            if not ok:
                raise OSError(f"level_touches verification failed ({reason}): {out_local}")

            row_count, distinct_inst = out_con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT composite_figi) "
                f"FROM read_parquet({_quote_sql_str(str(out_local))})"
            ).fetchone()
        finally:
            out_con.close()

        out_size = os.path.getsize(out_local)
        output_uri = derived_storage.upload_file(out_local, out_rel)

    receipt = StageReceipt(
        stage=LEVEL_TOUCHES_STAGE,
        trading_date=trading_date.isoformat(),
        schema_version=LEVEL_TOUCHES_SCHEMA_VERSION,
        config_hash=config_hash,
        inputs_hash=inputs_hash,
        input_fingerprints=input_fps,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        built_at_utc=dt.datetime.now(dt.UTC).isoformat(),
        extra={
            "version": version,
            "retouch_mode": retouch_mode,
        },
    )
    return CandidatesBuildResult(
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        receipt=receipt,
    )
