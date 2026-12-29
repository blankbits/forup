"""Detector: Structural level-touch signals + causal rolling/on-demand TOD volume z-scores.

Reads (strictly read-only via `forup_lake`):
- `derived/bars/trades_1s/v=3/` (live-tape OHLCV for `trading_date`, RTH only)
- `derived/baselines/session_levels/v=1/` (strictly `< trading_date` settled split-adjusted levels)
- `derived/rollups/tod_10s_daily/v=1/` (strictly `< trading_date` sparse 10s rollups for TOD)
- `refdata/silver/splits.parquet` (causal split adjustments)

Writes:
- `signals/level_touches/v={version}/year=YYYY/month=MM/date=YYYY-MM-DD/data.parquet`

Key guarantees:
- **Strictly causal (`<= signal_ts_ns`)**: zero forward returns or future data.
- **No materialized `tod_volume_profiles`**: computes lossless `DOUBLE` TOD baselines on demand
  via `signals.tod.compute_tod_baselines_for_points` only for touched `(figi, bin_end_s)` points.
- **Receipt invalidation**: bumped `config_hash` (`strict_calendar_td_v4` +
  `early_close_close_anchor_s`) so stale `2021–2024` partitions rebuild cleanly on backfill.
"""

from __future__ import annotations

import datetime as dt
import gc
import hashlib
import json
import math
import os
import tempfile
from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb
from forup_lake.calendar import session_info, trading_days_between
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import bulk_insert_unnest as _bulk_insert_unnest
from forup_lake.duckdb_utils import (
    configure_duckdb_from_config,
    parquet_copy_options_from_config,
)
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.manifest import StageReceipt, hash_input_fingerprints
from forup_lake.paths import (
    level_touches_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import StorageBackend, stage_local_input, verify_local_parquet

from signals.config import SignalsConfig
from signals.registry import DetectorBuildResult, DetectorContext, ValidationIssue
from signals.tod import (
    TOD_10S_ROLLUP_BIN_WIDTH_S,
    compute_tod_baselines_for_points,
    discover_prior_tod_inputs,
)

LEVEL_TOUCHES_STAGE = "level_touches"
LEVEL_TOUCHES_DATASET_ID = "signals.level_touches"
LEVEL_TOUCHES_SCHEMA_VERSION = 2

_LEVEL_WINDOWS = (1, 5, 20, 60)
_TOD_WINDOWS = (5, 20, 60)


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: SignalsConfig, temp_dir: Path
) -> None:
    configure_duckdb_from_config(con, config.parquet, temp_dir, preserve_insertion_order=False)


def _parquet_copy_options(config: SignalsConfig) -> str:
    return parquet_copy_options_from_config(config.parquet)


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
    prev_bar_close: float | None,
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
        if prev_bar_close is not None and prev_bar_close > lo_thresh:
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
    if prev_bar_close is not None and prev_bar_close < hi_thresh:
        if bar_high >= hi_thresh:
            return "from_below"
        return None
    if bar_low <= lo_thresh:
        return "from_above"
    return None


def level_touches_config_hash(config: SignalsConfig) -> str:
    """Canonical SHA-256 config digest for `level_touches` receipts."""
    payload = {
        "universe": {
            "universe_id": config.universe.universe_id,
            "warmup_td": config.universe.warmup_td,
        },
        "baselines": {
            "level_windows_td": list(config.tod.level_windows_td),
            "tod_windows_td": list(config.tod.tod_windows_td),
            "tod_bin_width_s": config.tod.tod_bin_width_s,
            "tod_v10s_pool_radius_bins": config.tod.tod_v10s_pool_radius_bins,
            "early_close_close_anchor_s": config.tod.early_close_close_anchor_s,
            "tod_window_policy": "strict_calendar_td_v4",
        },
        "candidates": {
            "version": config.level_touches.version,
            "touch_epsilon_bps": config.level_touches.touch_epsilon_bps,
            "retouch_mode": config.level_touches.retouch_mode,
            "retouch_excursion_bps": config.level_touches.retouch_excursion_bps,
            "retouch_cooldown_s": config.level_touches.retouch_cooldown_s,
            "cooldown_spec": "end_of_bar_full_range_side_v3",
            "z_eps": config.level_touches.z_eps,
        },
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def level_touches_input_fingerprints(
    trading_date: dt.date,
    *,
    config: SignalsConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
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

    bin_width_s = int(config.tod.tod_bin_width_s)
    use_10s = bin_width_s % TOD_10S_ROLLUP_BIN_WIDTH_S == 0
    prior_tod = discover_prior_tod_inputs(
        trading_date,
        max(config.tod.tod_windows_td),
        derived_storage,
        exclude_early_close=False,
        preferred_rel_fn=tod_10s_daily_rel_path if use_10s else None,
        known_file_sizes=known_bars_sizes,
    )
    return {
        "trades_1s_size": str(bars_sz),
        "session_levels_size": str(levels_sz),
        "tod_mode": "on_demand",
        "splits_sha256": refdata.splits_sha256[:16],
        "tod_prior_sig": hash_input_fingerprints(
            {d.isoformat(): f"{'r' if is_r else 'b'}:{sz}" for d, _r, sz, is_r in prior_tod}
        ),
    }


def _stage_level_touches_inputs(
    trading_date: dt.date,
    *,
    config: SignalsConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_bars_sizes: dict[str, int] | None,
    in_dir: Path,
) -> tuple[Path, Path, dict[str, str]]:
    """Verify upstream `trades_1s` and `session_levels`, stage locally, and fingerprint."""
    bars_rel = trades_1s_rel_path(trading_date)
    levels_rel = session_levels_rel_path(trading_date)
    for label, rel in (("trades_1s", bars_rel), ("session_levels", levels_rel)):
        if not derived_storage.exists(rel):
            raise FileNotFoundError(
                f"Missing required {label} for {trading_date.isoformat()}: "
                f"{derived_storage.uri_for(rel)}"
            )
    input_fps = level_touches_input_fingerprints(
        trading_date,
        config=config,
        derived_storage=derived_storage,
        refdata=refdata,
        known_bars_sizes=known_bars_sizes,
    )
    bars_local = stage_local_input(derived_storage, bars_rel, in_dir)
    levels_local = stage_local_input(derived_storage, levels_rel, in_dir)
    return bars_local, levels_local, input_fps


def _load_candidate_bars(
    con: duckdb.DuckDBPyConnection,
    *,
    bars_sql: str,
    levels_sql: str,
    retouch_mode: str,
    eps: float,
) -> tuple[list[str], dict[str, int], list[tuple[Any, ...]], bool]:
    """Query candidate RTH bar rows from DuckDB (fast prefiltered path when retouch_mode=none)."""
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
                    ) AS prev_bar_close,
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
                            AND b.prev_bar_close IS NOT NULL
                            AND b.prev_bar_close > al.lo_thresh
                            AND b.low <= al.lo_thresh)
                        OR (b.price_bar_seq > 1
                            AND (b.prev_bar_close IS NULL
                                OR b.prev_bar_close <= al.lo_thresh)
                            AND b.high >= al.hi_thresh)
                    )
                ) OR (
                    al.side = 'low' AND (
                        (b.price_bar_seq = 1
                            AND (b.open <= al.lo_thresh OR b.low <= al.lo_thresh))
                        OR (b.price_bar_seq > 1
                            AND b.prev_bar_close IS NOT NULL
                            AND b.prev_bar_close < al.hi_thresh
                            AND b.high >= al.hi_thresh)
                        OR (b.price_bar_seq > 1
                            AND (b.prev_bar_close IS NULL
                                OR b.prev_bar_close >= al.hi_thresh)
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
                    MIN(b.sec_since_open) FILTER (
                        WHERE b.open IS NOT NULL
                    )::INTEGER AS rth_open_sec_since_open,
                    max(b.high) AS intraday_high_so_far,
                    min(b.low) AS intraday_low_so_far,
                    arg_max(b.close, b.sec_since_open) FILTER (
                        WHERE b.close IS NOT NULL
                          AND b.sec_since_open < tp.sec_since_open
                    ) AS prev_bar_close,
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
                a.rth_open_sec_since_open,
                a.intraday_high_so_far,
                a.intraday_low_so_far,
                a.prev_bar_close,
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
                    MIN(CASE WHEN open IS NOT NULL THEN sec_since_open END) OVER (
                        PARTITION BY composite_figi
                        ORDER BY sec_since_open
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    )::INTEGER AS rth_open_sec_since_open,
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
                    ) AS prev_bar_close,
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
    return bar_cols, col_idx, bar_rows, has_touched_points_table


def _compute_first_touch_events(
    trading_date: dt.date,
    *,
    levels_by_figi: dict[str, dict[str, Any]],
    col_idx: dict[str, int],
    bar_rows: list[tuple[Any, ...]],
    eps: float,
    retouch_mode: str,
    excursion_frac: float,
    cooldown_s: int,
) -> list[dict[str, Any]]:
    """Run causal touch state machine per instrument across `1td`/`5td`/`20td`/`60td` levels."""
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

        touch_count: dict[tuple[str, int], int] = defaultdict(int)
        armed: dict[tuple[str, int], bool] = {k: True for k in active_levels}
        away_since: dict[tuple[str, int], int | None] = {k: None for k in active_levels}
        away_side: dict[tuple[str, int], str | None] = {k: None for k in active_levels}

        for row in inst_bars:
            sec = int(row[col_idx["sec_since_open"]])
            b_open = float(row[col_idx["open"]])
            b_high = float(row[col_idx["high"]])
            b_low = float(row[col_idx["low"]])
            b_close = float(row[col_idx["close"]])
            prev_close_rth = (
                None
                if row[col_idx["prev_bar_close"]] is None
                else float(row[col_idx["prev_bar_close"]])
            )
            is_first_bar = int(row[col_idx["price_bar_seq"]]) == 1

            touched_this_bar: set[tuple[str, int]] = set()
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
                        prev_bar_close=prev_close_rth,
                        is_first_price_bar=is_first_bar,
                        eps=eps,
                    )
                    if approach is not None:
                        hits.append((w, l_px, l_dt, approach))

                if not hits:
                    continue

                for w, _l_px, _l_dt, _app in hits:
                    key = (side, w)
                    touch_count[key] += 1
                    armed[key] = False
                    away_since[key] = None
                    away_side[key] = None
                    touched_this_bar.add(key)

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

                if primary_approach == "from_below" or (
                    primary_approach == "gapped_beyond" and side == "high"
                ):
                    overshoot_bps = ((b_high - primary_px) / primary_px) * 10_000.0
                else:
                    overshoot_bps = ((primary_px - b_low) / primary_px) * 10_000.0

                rth_open_px = (
                    None
                    if row[col_idx["rth_open_price"]] is None
                    else float(row[col_idx["rth_open_price"]])
                )
                rth_open_sec = (
                    None
                    if row[col_idx["rth_open_sec_since_open"]] is None
                    else int(row[col_idx["rth_open_sec_since_open"]])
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
                        "rth_open_sec_since_open": rth_open_sec,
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

            if retouch_mode == "cooldown":
                for (side, w), (l_px, _l_dt) in active_levels.items():
                    key = (side, w)
                    if armed[key] or key in touched_this_bar:
                        continue
                    if l_px <= 0 or (b_low <= l_px <= b_high):
                        dist_away = 0.0
                    else:
                        dist_away = min(abs(b_low - l_px), abs(b_high - l_px)) / l_px
                    if dist_away >= excursion_frac:
                        cur_side = "above" if b_low > l_px else "below"
                        started = away_since[key]
                        if started is None or away_side[key] != cur_side:
                            away_since[key] = sec
                            away_side[key] = cur_side
                        elif (sec - started) >= cooldown_s:
                            armed[key] = True
                            away_since[key] = None
                            away_side[key] = None
                    else:
                        away_since[key] = None
                        away_side[key] = None

    del bar_rows, bars_by_figi
    return raw_candidates


def _attach_local_burst_features(
    con: duckdb.DuckDBPyConnection,
    *,
    bars_sql: str,
    raw_candidates: list[dict[str, Any]],
    has_touched_points_table: bool,
    z_eps: float,
) -> None:
    """Attach causal intraday local volume-burst z-scores and ratios to touch events."""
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


def _enrich_events_with_tod_baselines(
    trading_date: dt.date,
    raw_candidates: list[dict[str, Any]],
    *,
    config: SignalsConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_bars_sizes: dict[str, int] | None,
    rollup_cache_dir: Path | None,
    scratch_root: Path | None,
    bin_width_s: int,
    z_eps: float,
) -> None:
    """Compute lossless on-demand TOD volume baselines and attach z/rz/rvol features."""
    sess_duration_s = session_info(trading_date).session_duration_s
    # On-demand lossless TOD baselines computed ONLY for touched (figi, bin_end_s) points.
    needed_tod_bins: set[tuple[str, int]] = set()
    for cand in raw_candidates:
        f_id = str(cand["composite_figi"])
        sec = int(cand["sec_since_open"])
        bin_lo = ((sec - 1) // bin_width_s) * bin_width_s
        bin_hi = min(sess_duration_s, bin_lo + bin_width_s)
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
        bin_hi = min(sess_duration_s, bin_lo + bin_width_s)
        alpha = (sec - bin_lo) / float(bin_width_s) if bin_width_s > 0 else 1.0

        tod_hi = tod_lookup.get((figi, bin_hi)) or {}
        tod_lo = tod_lookup.get((figi, bin_lo)) if bin_lo >= bin_width_s else None

        for w in _TOD_WINDOWS:
            for win_label, win_s, prof_key, obs_key in (
                ("10s", 10, "v10s", "vol_10s"),
                ("60s", 60, "v60s", "vol_60s"),
                ("300s", 300, "v300s", "vol_300s"),
            ):
                if sec < win_s:
                    cand[f"vol_z_{win_label}_{w}td"] = None
                    cand[f"vol_rz_{win_label}_{w}td"] = None
                    continue
                obs_v = float(cand[obs_key])
                # Avoid blending isolated opening-auction (bin_lo == win_s) or closing-auction
                # (bin_hi == sess_duration_s for v10s) bins into rolling-window baselines.
                if (
                    win_label == "10s"
                    and bin_hi == sess_duration_s
                    and sec < sess_duration_s
                    and tod_lo is not None
                ):
                    lm = tod_lo.get(f"{prof_key}_log_mean_{w}td")
                    ls = tod_lo.get(f"{prof_key}_log_std_{w}td")
                    lmed = tod_lo.get(f"{prof_key}_log_med_{w}td")
                    lmad = tod_lo.get(f"{prof_key}_log_mad_{w}td")
                else:
                    use_lerp = tod_lo is not None and bin_lo != win_s
                    lm = (
                        _lerp(
                            tod_lo.get(f"{prof_key}_log_mean_{w}td"),
                            tod_hi.get(f"{prof_key}_log_mean_{w}td"),
                            alpha,
                        )
                        if (use_lerp and tod_lo is not None)
                        else tod_hi.get(f"{prof_key}_log_mean_{w}td")
                    )
                    ls = (
                        _lerp(
                            tod_lo.get(f"{prof_key}_log_std_{w}td"),
                            tod_hi.get(f"{prof_key}_log_std_{w}td"),
                            alpha,
                        )
                        if (use_lerp and tod_lo is not None)
                        else tod_hi.get(f"{prof_key}_log_std_{w}td")
                    )
                    lmed = (
                        _lerp(
                            tod_lo.get(f"{prof_key}_log_med_{w}td"),
                            tod_hi.get(f"{prof_key}_log_med_{w}td"),
                            alpha,
                        )
                        if (use_lerp and tod_lo is not None)
                        else tod_hi.get(f"{prof_key}_log_med_{w}td")
                    )
                    lmad = (
                        _lerp(
                            tod_lo.get(f"{prof_key}_log_mad_{w}td"),
                            tod_hi.get(f"{prof_key}_log_mad_{w}td"),
                            alpha,
                        )
                        if (use_lerp and tod_lo is not None)
                        else tod_hi.get(f"{prof_key}_log_mad_{w}td")
                    )
                cand[f"vol_z_{win_label}_{w}td"] = _safe_z(obs_v, lm, ls, z_eps)
                cand[f"vol_rz_{win_label}_{w}td"] = _safe_z(obs_v, lmed, lmad, z_eps)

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

        if sec < 60:
            cand["rvol_60s_20td"] = None
        else:
            v60_mean_20 = (
                _lerp(tod_lo.get("v60s_mean_20td"), tod_hi.get("v60s_mean_20td"), alpha)
                if (tod_lo is not None and bin_lo != 60)
                else tod_hi.get("v60s_mean_20td")
            )
            cand["rvol_60s_20td"] = _safe_ratio(float(cand["vol_60s"]), v60_mean_20)
        # Do not scale bin_idx=0 vcum_mean_20td by alpha=sec/10 (opening auctions cluster at s=1).
        c_mean_20 = (
            _lerp(
                tod_lo.get("vcum_mean_20td"),
                tod_hi.get("vcum_mean_20td"),
                alpha,
            )
            if tod_lo is not None
            else tod_hi.get("vcum_mean_20td")
        )
        cand["cum_rvol_20td"] = _safe_ratio(float(cand["cum_vol"]), c_mean_20)


def _write_and_verify_level_touches(
    raw_candidates: list[dict[str, Any]],
    *,
    config: SignalsConfig,
    duck_tmp: Path,
    out_local: Path,
) -> tuple[int, int, int]:
    """Write ZSTD Parquet, verify integrity and catalog columns, and return counts/size."""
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
        ("rth_open_sec_since_open", "INTEGER"),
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
        schema_errs = validate_parquet_schema(out_local, LEVEL_TOUCHES_DATASET_ID)
        if schema_errs:
            raise RuntimeError(
                f"level_touches schema drift: {'; '.join(schema_errs)}"
            )

        row = out_con.execute(
            f"SELECT COUNT(*), COUNT(DISTINCT composite_figi) "
            f"FROM read_parquet({_quote_sql_str(str(out_local))})"
        ).fetchone()
        assert row is not None
        row_count, distinct_inst = row
    finally:
        out_con.close()
    out_size = os.path.getsize(out_local)
    return int(row_count), int(distinct_inst), int(out_size)


def _commit_level_touches_receipt(
    out_storage: StorageBackend,
    *,
    trading_date: dt.date,
    out_local: Path,
    out_rel: str,
    version: int,
    retouch_mode: str,
    config_hash: str,
    input_fps: dict[str, str],
    row_count: int,
    distinct_inst: int,
    out_size: int,
) -> DetectorBuildResult:
    """Upload verified Parquet and construct the immutable stage receipt result."""
    output_uri = out_storage.upload_file(out_local, out_rel)
    receipt = StageReceipt(
        stage=LEVEL_TOUCHES_STAGE,
        trading_date=trading_date.isoformat(),
        schema_version=LEVEL_TOUCHES_SCHEMA_VERSION,
        config_hash=config_hash,
        inputs_hash=hash_input_fingerprints(input_fps),
        input_fingerprints=input_fps,
        output_uri=output_uri,
        output_size_bytes=out_size,
        row_count=row_count,
        distinct_instruments=distinct_inst,
        built_at_utc=dt.datetime.now(dt.UTC).isoformat(),
        extra={
            "version": version,
            "retouch_mode": retouch_mode,
        },
    )
    return DetectorBuildResult(
        detector=LEVEL_TOUCHES_STAGE,
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=out_size,
        row_count=row_count,
        distinct_instruments=distinct_inst,
        receipt=receipt,
    )


def detect_level_touches_for_date(
    trading_date: dt.date,
    *,
    config: SignalsConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    signals_storage: StorageBackend | None = None,
    known_bars_sizes: dict[str, int] | None = None,
    rollup_cache_dir: Path | None = None,
    scratch_root: Path | None = None,
) -> DetectorBuildResult:
    """Detect structural level-touch signals + attach causal on-demand TOD z-scores."""
    if signals_storage is None:
        raise ValueError(
            "detect_level_touches_for_date requires explicit signals_storage "
            "(no derived_storage fallback)"
        )
    out_storage = signals_storage
    version = int(config.level_touches.version)
    out_rel = level_touches_rel_path(trading_date, version=version)
    config_hash = level_touches_config_hash(config)

    eps = float(config.level_touches.touch_epsilon_bps) / 10_000.0
    retouch_mode = config.level_touches.retouch_mode.strip().lower()
    if retouch_mode not in {"none", "cooldown"}:
        raise ValueError(
            f"Unsupported retouch_mode={retouch_mode!r}; expected 'none' or 'cooldown'."
        )
    excursion_frac = float(config.level_touches.retouch_excursion_bps) / 10_000.0
    cooldown_s = int(config.level_touches.retouch_cooldown_s)
    z_eps = float(config.level_touches.z_eps)
    bin_width_s = int(config.tod.tod_bin_width_s)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="sig_lt_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        bars_local, levels_local, input_fps = _stage_level_touches_inputs(
            trading_date,
            config=config,
            derived_storage=derived_storage,
            refdata=refdata,
            known_bars_sizes=known_bars_sizes,
            in_dir=tmp / "in",
        )
        out_local = tmp / "level_touches.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            bars_sql = _quote_sql_str(str(bars_local))
            levels_sql = _quote_sql_str(str(levels_local))

            level_rel = con.sql(f"SELECT * FROM read_parquet({levels_sql})")
            level_cols = list(level_rel.columns)
            levels_by_figi: dict[str, dict[str, Any]] = {}
            for row in level_rel.fetchall():
                rec = dict(zip(level_cols, row, strict=True))
                levels_by_figi[str(rec["composite_figi"])] = rec

            _bar_cols, col_idx, bar_rows, has_touched_points_table = _load_candidate_bars(
                con,
                bars_sql=bars_sql,
                levels_sql=levels_sql,
                retouch_mode=retouch_mode,
                eps=eps,
            )
            raw_candidates = _compute_first_touch_events(
                trading_date,
                levels_by_figi=levels_by_figi,
                col_idx=col_idx,
                bar_rows=bar_rows,
                eps=eps,
                retouch_mode=retouch_mode,
                excursion_frac=excursion_frac,
                cooldown_s=cooldown_s,
            )
            del bar_rows
            _attach_local_burst_features(
                con,
                bars_sql=bars_sql,
                raw_candidates=raw_candidates,
                has_touched_points_table=has_touched_points_table,
                z_eps=z_eps,
            )
        finally:
            con.close()

        if bars_local.is_relative_to(tmp) and bars_local.exists():
            bars_local.unlink(missing_ok=True)
        gc.collect()

        _enrich_events_with_tod_baselines(
            trading_date,
            raw_candidates,
            config=config,
            derived_storage=derived_storage,
            refdata=refdata,
            known_bars_sizes=known_bars_sizes,
            rollup_cache_dir=rollup_cache_dir,
            scratch_root=scratch_root,
            bin_width_s=bin_width_s,
            z_eps=z_eps,
        )
        row_count, distinct_inst, out_size = _write_and_verify_level_touches(
            raw_candidates,
            config=config,
            duck_tmp=duck_tmp,
            out_local=out_local,
        )
        return _commit_level_touches_receipt(
            out_storage,
            trading_date=trading_date,
            out_local=out_local,
            out_rel=out_rel,
            version=version,
            retouch_mode=retouch_mode,
            config_hash=config_hash,
            input_fps=input_fps,
            row_count=row_count,
            distinct_inst=distinct_inst,
            out_size=out_size,
        )


class LevelTouchesDetector:
    """Built-in detector plugin emitting `signals.level_touches`."""

    name = LEVEL_TOUCHES_STAGE
    dataset_id = LEVEL_TOUCHES_DATASET_ID
    schema_version = LEVEL_TOUCHES_SCHEMA_VERSION
    depends_on: tuple[str, ...] = ()
    aliases: tuple[str, ...] = ("candidates",)
    uses_rollup_cache = True
    description = (
        "Structural first-touch events across 1td/5td/20td/60td highs/lows with dense "
        "clock-second volume and on-demand TOD z-scores."
    )

    def output_prefix(self, config: SignalsConfig) -> str:
        return f"level_touches/v={int(config.level_touches.version)}/"

    def output_rel_path(self, trading_date: dt.date, config: SignalsConfig) -> str:
        return level_touches_rel_path(trading_date, version=int(config.level_touches.version))

    def config_hash(self, config: SignalsConfig) -> str:
        return level_touches_config_hash(config)

    def input_fingerprints(self, trading_date: dt.date, ctx: DetectorContext) -> dict[str, str]:
        return level_touches_input_fingerprints(
            trading_date,
            config=ctx.config,
            derived_storage=ctx.derived_storage,
            refdata=ctx.refdata(require_splits=True),
            known_bars_sizes=ctx.known_derived_sizes,
        )

    def build_date(self, trading_date: dt.date, ctx: DetectorContext) -> DetectorBuildResult:
        return detect_level_touches_for_date(
            trading_date,
            config=ctx.config,
            derived_storage=ctx.derived_storage,
            signals_storage=ctx.signals_storage,
            refdata=ctx.refdata(require_splits=True),
            known_bars_sizes=ctx.known_derived_sizes,
            rollup_cache_dir=ctx.rollup_cache_dir,
            scratch_root=ctx.scratch_root,
        )

    def validate_date(
        self,
        trading_date: dt.date,
        *,
        config: SignalsConfig,
        signals_storage: StorageBackend,
        con: duckdb.DuckDBPyConnection,
        tmp_dir: Path,
    ) -> list[ValidationIssue]:
        issues: list[ValidationIssue] = []
        day_iso = trading_date.isoformat()
        rel = self.output_rel_path(trading_date, config)
        local = stage_local_input(signals_storage, rel, tmp_dir)
        schema_errs = validate_parquet_schema(local, self.dataset_id)
        if schema_errs:
            issues.append(
                ValidationIssue(
                    self.name,
                    day_iso,
                    "catalog_schema",
                    f"Catalog schema drift: {'; '.join(schema_errs)}",
                )
            )
            if any(err.startswith("missing column ") for err in schema_errs):
                return issues
        sql_path = _quote_sql_str(str(local))

        dup_row = con.execute(
            f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM read_parquet({sql_path})"
        ).fetchone()
        assert dup_row is not None
        (dup_ev,) = dup_row
        if dup_ev > 0:
            issues.append(
                ValidationIssue(
                    self.name,
                    day_iso,
                    "unique_event_id",
                    f"Found {dup_ev} duplicate event_id rows.",
                )
            )

        sess = session_info(trading_date)
        desc_rows = con.execute(f"DESCRIBE SELECT * FROM read_parquet({sql_path})").fetchall()
        cols_types = {str(r[0]): str(r[1]).upper() for r in desc_rows}
        finite_preds = [
            f"({col} IS NOT NULL AND NOT isfinite({col}))"
            for col, dtype in cols_types.items()
            if "DOUBLE" in dtype or "FLOAT" in dtype
        ]
        frac_preds = [
            f"({col} IS NOT NULL AND ({col} < 0.0 OR {col} > 1.0 + 1e-9))"
            for col in ("iso_vol_frac_60s", "odd_lot_vol_frac_60s")
            if col in cols_types
        ]
        extra_preds = [*finite_preds, *frac_preds]
        extra_sql = ("OR " + " OR ".join(extra_preds)) if extra_preds else ""

        bad_row = con.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet({sql_path})
            WHERE primary_level_date >= trading_date
               OR sec_since_open < 1
               OR sec_since_open > {sess.session_duration_s}
               OR signal_ts_ns <= {sess.rth_open_ts_ns}
               OR signal_ts_ns > {sess.rth_close_ts_ns}
               OR vol_10s > vol_60s
               OR vol_60s > vol_300s
               OR vol_300s > cum_vol
               OR level_count_touched != len(levels_touched)
               OR approach_side NOT IN ('from_below', 'from_above', 'gapped_beyond')
               OR level_side NOT IN ('high', 'low')
               {extra_sql}
            """
        ).fetchone()
        assert bad_row is not None
        (bad_cand,) = bad_row
        if bad_cand > 0:
            issues.append(
                ValidationIssue(
                    self.name,
                    day_iso,
                    "structural_invariants",
                    f"Found {bad_cand} candidate rows failing causality/RTH/volume/finite/"
                    "schema checks.",
                )
            )
        return issues
