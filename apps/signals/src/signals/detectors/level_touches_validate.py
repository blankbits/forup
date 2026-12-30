"""Hardened schema, causality, parity, and value-bound validators for `apps/signals`."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
from forup_lake.calendar import NS_PER_SECOND, session_info
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.paths import level_touches_rel_path, nbbo_features_rel_path
from forup_lake.storage import StorageBackend, stage_local_input

from signals.config import SignalsConfig
from signals.registry import ValidationIssue

_LT_NOT_NULL_COLS: tuple[str, ...] = (
    "event_id",
    "trading_date",
    "composite_figi",
    "ticker",
    "signal_ts_ns",
    "sec_since_open",
    "level_side",
    "approach_side",
    "levels_touched",
    "level_count_touched",
    "min_window_td",
    "max_window_td",
    "primary_level_price",
    "primary_level_date",
    "primary_level_age_td",
    "touch_rank",
    "episode_id",
    "is_first_touch_max_window",
    "trigger_open",
    "trigger_high",
    "trigger_low",
    "trigger_close",
    "overshoot_bps",
    "intraday_high_so_far",
    "intraday_low_so_far",
    "vol_10s",
    "vol_60s",
    "vol_300s",
    "cum_vol",
    "dollar_vol_60s",
    "cum_dollar_vol",
    "trade_count_10s",
    "trade_count_60s",
    "has_later_corrected_trade",
    "history_td_count",
    "split_adjusted_any",
)

_NBBO_FLOAT_COLS: tuple[str, ...] = (
    "bid_price",
    "ask_price",
    "mid_price",
    "spread_bps",
    "bid_ask_imbalance",
    "trade_vs_mid_bps",
    "level_vs_mid_bps",
    "quote_age_ms",
)


def _lt_early_tod_preds(cols_types: dict[str, str]) -> list[str]:
    preds: list[str] = []
    for win_s, label in ((10, "10s"), (60, "60s"), (300, "300s")):
        for w in (5, 20, 60):
            for col in (f"vol_z_{label}_{w}td", f"vol_rz_{label}_{w}td"):
                if col in cols_types:
                    preds.append(f"(sec_since_open < {win_s} AND {col} IS NOT NULL)")
    if "rvol_60s_20td" in cols_types:
        preds.append("(sec_since_open < 60 AND rvol_60s_20td IS NOT NULL)")
    return preds


def validate_level_touches_date(
    detector_name: str,
    dataset_id: str,
    trading_date: dt.date,
    *,
    config: SignalsConfig,
    signals_storage: StorageBackend,
    con: duckdb.DuckDBPyConnection,
    tmp_dir: Path,
) -> list[ValidationIssue]:
    """Validate `signals.level_touches` for one trading date (SIG-1)."""
    issues: list[ValidationIssue] = []
    day_iso = trading_date.isoformat()
    rel = level_touches_rel_path(trading_date, version=int(config.level_touches.version))
    local = stage_local_input(signals_storage, rel, tmp_dir)
    schema_errs = validate_parquet_schema(local, dataset_id)
    if schema_errs:
        issues.append(
            ValidationIssue(
                detector_name,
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
    if dup_row[0] > 0:
        issues.append(
            ValidationIssue(
                detector_name,
                day_iso,
                "unique_event_id",
                f"Found {dup_row[0]} duplicate event_id rows.",
            )
        )

    sess = session_info(trading_date)
    desc_rows = con.execute(f"DESCRIBE SELECT * FROM read_parquet({sql_path})").fetchall()
    cols_types = {str(r[0]): str(r[1]).upper() for r in desc_rows}
    preds: list[str] = [
        *(f"{c} IS NULL" for c in _LT_NOT_NULL_COLS if c in cols_types),
        f"trading_date != DATE '{day_iso}'",
        "primary_level_date >= trading_date",
        "sec_since_open < 1",
        f"sec_since_open > {sess.session_duration_s}",
        f"signal_ts_ns != ({sess.rth_open_ts_ns} + sec_since_open::BIGINT * {NS_PER_SECOND})",
        "signal_ts_ns <= " + str(sess.rth_open_ts_ns),
        "signal_ts_ns > " + str(sess.rth_close_ts_ns),
        "trigger_open <= 0 OR trigger_high <= 0 OR trigger_low <= 0 OR trigger_close <= 0",
        "primary_level_price <= 0 OR intraday_low_so_far <= 0 OR intraday_high_so_far <= 0",
        "trigger_low > trigger_high + 1e-9",
        "trigger_open < trigger_low - 1e-9 OR trigger_open > trigger_high + 1e-9",
        "trigger_close < trigger_low - 1e-9 OR trigger_close > trigger_high + 1e-9",
        "intraday_low_so_far > trigger_low + 1e-9 OR trigger_high > intraday_high_so_far + 1e-9",
        "vol_10s < 0 OR vol_60s < 0 OR vol_300s < 0 OR cum_vol < 0",
        "dollar_vol_60s < 0 OR cum_dollar_vol < 0",
        "vol_10s > vol_60s OR vol_60s > vol_300s OR vol_300s > cum_vol",
        "level_count_touched != len(levels_touched)",
        "approach_side NOT IN ('from_below', 'from_above', 'gapped_beyond')",
        "level_side NOT IN ('high', 'low')",
    ]
    if "rth_open_sec_since_open" in cols_types:
        preds.append(
            "(rth_open_sec_since_open IS NOT NULL "
            "AND (rth_open_sec_since_open < 1 OR rth_open_sec_since_open > sec_since_open))"
        )
    for col in ("rvol_60s_20td", "cum_rvol_20td", "local_burst_60s_ratio"):
        if col in cols_types:
            preds.append(f"({col} IS NOT NULL AND {col} < 0)")
    for col, dtype in cols_types.items():
        if "DOUBLE" in dtype or "FLOAT" in dtype:
            preds.append(f"({col} IS NOT NULL AND NOT isfinite({col}))")
    for col in ("iso_vol_frac_60s", "odd_lot_vol_frac_60s"):
        if col in cols_types:
            preds.append(f"({col} IS NOT NULL AND ({col} < 0.0 OR {col} > 1.0 + 1e-9))")
    preds.extend(_lt_early_tod_preds(cols_types))

    bad_row = con.execute(
        f"SELECT COUNT(*) FROM read_parquet({sql_path}) WHERE {' OR '.join(preds)}"
    ).fetchone()
    assert bad_row is not None
    if bad_row[0] > 0:
        issues.append(
            ValidationIssue(
                detector_name,
                day_iso,
                "structural_invariants",
                f"Found {bad_row[0]} candidate rows failing causality/RTH/volume/finite/"
                "null/TOD-gating checks.",
            )
        )
    return issues


def validate_level_touches_nbbo_date(
    detector_name: str,
    dataset_id: str,
    trading_date: dt.date,
    *,
    config: SignalsConfig,
    signals_storage: StorageBackend,
    con: duckdb.DuckDBPyConnection,
    tmp_dir: Path,
) -> list[ValidationIssue]:
    """Validate `signals.features.level_touches_nbbo` for one trading date (SIG-2)."""
    issues: list[ValidationIssue] = []
    day_iso = trading_date.isoformat()
    version = int(config.level_touches.version)
    rel = nbbo_features_rel_path(trading_date, version=version)
    local = stage_local_input(signals_storage, rel, tmp_dir)
    schema_errs = validate_parquet_schema(local, dataset_id)
    if schema_errs:
        issues.append(
            ValidationIssue(
                detector_name,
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
    if dup_row[0] > 0:
        issues.append(
            ValidationIssue(
                detector_name,
                day_iso,
                "unique_event_id",
                f"Found {dup_row[0]} duplicate event_id rows.",
            )
        )

    sess = session_info(trading_date)
    nbbo_cols = {
        str(r[0])
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({sql_path})").fetchall()
    }
    max_age_ms = float(config.level_touches.max_nbbo_quote_age_ms)
    preds: list[str] = [
        "event_id IS NULL OR trading_date IS NULL OR composite_figi IS NULL "
        "OR ticker IS NULL OR signal_ts_ns IS NULL OR is_stale_quote IS NULL",
        f"trading_date != DATE '{day_iso}'",
        f"(quote_bucket_end_ts IS NOT NULL AND quote_bucket_end_ts <= {sess.rth_open_ts_ns})",
        "(quote_bucket_end_ts IS NOT NULL AND quote_bucket_end_ts > signal_ts_ns)",
        "(bid_price IS NOT NULL AND bid_price <= 0)",
        "(ask_price IS NOT NULL AND ask_price <= 0)",
        "(bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price)",
        "(spread_bps IS NOT NULL AND spread_bps < 0)",
        "(quote_age_ms IS NOT NULL AND quote_age_ms < 0)",
        *(f"({c} IS NOT NULL AND NOT isfinite({c}))" for c in _NBBO_FLOAT_COLS if c in nbbo_cols),
        "(quote_bucket_end_ts IS NOT NULL AND (bid_price IS NULL OR ask_price IS NULL "
        "OR mid_price IS NULL OR bid_size IS NULL OR bid_size <= 0 "
        "OR ask_size IS NULL OR ask_size <= 0))",
    ]
    if "quote_last_sip_ts" in nbbo_cols:
        preds.extend(
            [
                "(quote_last_sip_ts IS NOT NULL AND quote_last_sip_ts > signal_ts_ns)",
                "(quote_bucket_end_ts IS NOT NULL AND quote_last_sip_ts IS NOT NULL "
                "AND quote_last_sip_ts >= quote_bucket_end_ts)",
            ]
        )
    if "is_locked" in nbbo_cols:
        preds.append(
            "(quote_bucket_end_ts IS NOT NULL AND bid_price IS NOT NULL AND ask_price IS NOT NULL "
            "AND is_locked IS DISTINCT FROM (bid_price = ask_price))"
        )
    if "bid_ask_imbalance" in nbbo_cols:
        preds.append("(bid_ask_imbalance IS NOT NULL AND ABS(bid_ask_imbalance) > 1.0 + 1e-9)")
    if {"is_stale_quote", "quote_age_ms"}.issubset(nbbo_cols):
        preds.append(
            "(is_stale_quote IS DISTINCT FROM "
            f"(quote_age_ms IS NULL OR quote_age_ms > {max_age_ms}))"
        )

    bad_row = con.execute(
        f"SELECT COUNT(*) FROM read_parquet({sql_path}) WHERE {' OR '.join(preds)}"
    ).fetchone()
    assert bad_row is not None
    if bad_row[0] > 0:
        issues.append(
            ValidationIssue(
                detector_name,
                day_iso,
                "strict_nbbo_causality",
                f"Found {bad_row[0]} rows failing NBBO causality/finite/spread/imbalance/stale/"
                "partial-NULL/locked invariants.",
            )
        )

    cand_rel = level_touches_rel_path(trading_date, version=version)
    if not signals_storage.exists(cand_rel):
        issues.append(
            ValidationIssue(
                detector_name,
                day_iso,
                "orphan_nbbo_features",
                f"Missing parent level_touches file: {cand_rel}",
            )
        )
        return issues

    cand_local = stage_local_input(signals_storage, cand_rel, tmp_dir, reuse_cached=True)
    cand_sql = _quote_sql_str(str(cand_local))
    mismatch_row = con.execute(
        f"""
        SELECT COUNT(*)
        FROM read_parquet({cand_sql}) AS c
        FULL OUTER JOIN read_parquet({sql_path}) AS n ON c.event_id = n.event_id
        WHERE c.event_id IS NULL OR n.event_id IS NULL
           OR c.trading_date IS DISTINCT FROM n.trading_date
           OR c.composite_figi IS DISTINCT FROM n.composite_figi
           OR upper(c.ticker) IS DISTINCT FROM upper(n.ticker)
           OR c.signal_ts_ns IS DISTINCT FROM n.signal_ts_ns
        """
    ).fetchone()
    assert mismatch_row is not None
    if mismatch_row[0] > 0:
        issues.append(
            ValidationIssue(
                detector_name,
                day_iso,
                "event_id_parity",
                f"Found {mismatch_row[0]} unmatched or mismatched rows vs level_touches.",
            )
        )
    return issues
