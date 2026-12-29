"""Causal 1-second equal-weight universe benchmark (`derived/benchmarks/ew_sp500_1s/v=1/`).

Builds a dense RTH 1-second equal-weight return series (`sec_since_open = 1 .. session_duration_s`)
strictly from point-in-time active universe constituents in `derived/bars/trades_1s/v=3/`:
- Zero backward backfill: each constituent enters `active_constituents` at its first causal RTH
  price-eligible print with `0.0` return.
- Carry-forward on quiet seconds: non-trading seconds contribute `0.0` return for active names.
- Excludes warmup-only symbols (`refdata.active_members(trading_date)`).
"""

from __future__ import annotations

import datetime as dt
import math
import tempfile
from dataclasses import dataclass
from pathlib import Path

import duckdb
from forup_lake.calendar import NS_PER_SECOND, session_info
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import (
    configure_duckdb_from_config,
    parquet_copy_options_from_config,
)
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.manifest import StageReceipt, hash_input_fingerprints
from forup_lake.paths import ew_benchmark_rel_path, trades_1s_rel_path
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import StorageBackend, stage_local_input, verify_local_parquet

from derived_market_data.bars import TRADES_1S_STAGE
from derived_market_data.config import DerivedMarketDataConfig

EW_BENCHMARK_STAGE = "ew_sp500_1s"
EW_BENCHMARK_SCHEMA_VERSION = 1
_MAX_ABS_CONSTITUENT_LOG_RET = math.log(2.0)  # Symmetric [0.5x, 2.0x] 1s step log-return clip


@dataclass(frozen=True)
class BenchmarkBuildResult:
    trading_date: dt.date
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    receipt: StageReceipt


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: DerivedMarketDataConfig, temp_dir: Path
) -> None:
    configure_duckdb_from_config(con, config.parquet, temp_dir, preserve_insertion_order=False)


def _parquet_copy_options(config: DerivedMarketDataConfig) -> str:
    return parquet_copy_options_from_config(config.parquet)


def build_ew_benchmark_1s_for_date(
    trading_date: dt.date,
    *,
    config: DerivedMarketDataConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_bars_sizes: dict[str, int] | None = None,
    scratch_root: Path | None = None,
) -> BenchmarkBuildResult:
    """Build dense causal 1s equal-weight benchmark Parquet for one trading date."""
    sess = session_info(trading_date)
    active = refdata.active_members(trading_date)
    if not active:
        raise ValueError(
            f"Universe {refdata.universe_id} has zero active members on {trading_date.isoformat()}"
        )

    bars_rel = trades_1s_rel_path(trading_date)
    if known_bars_sizes is not None:
        bars_size = known_bars_sizes.get(bars_rel)
        if bars_size is None:
            raise FileNotFoundError(
                f"Missing {TRADES_1S_STAGE} for {trading_date.isoformat()}: "
                f"{derived_storage.uri_for(bars_rel)}"
            )
    else:
        if not derived_storage.exists(bars_rel):
            raise FileNotFoundError(
                f"Missing {TRADES_1S_STAGE} for {trading_date.isoformat()}: "
                f"{derived_storage.uri_for(bars_rel)}"
            )
        bars_size = derived_storage.file_size(bars_rel) or 0

    out_rel = ew_benchmark_rel_path(trading_date, universe_id=config.universe.universe_id)
    input_fps = {
        "trades_1s_size": str(bars_size),
        "memberships_sha256": refdata.memberships_sha256[:16],
    }
    inputs_hash = hash_input_fingerprints(input_fps)
    config_hash = config.stage_config_hash(EW_BENCHMARK_STAGE)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    universe_count = len(active)
    day_iso = trading_date.isoformat()

    with tempfile.TemporaryDirectory(prefix="dmd_ew_bench_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        bars_local = stage_local_input(derived_storage, bars_rel, tmp)
        out_local = tmp / "data.parquet"
        duckdb_tmp = tmp / "duckdb_tmp"
        duckdb_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duckdb_tmp)
            con.execute("CREATE TEMP TABLE active_members (composite_figi VARCHAR NOT NULL)")
            con.executemany(
                "INSERT INTO active_members (composite_figi) VALUES (?)",
                [(figi,) for figi, _ticker in active],
            )

            bars_sql = _quote_sql_str(str(bars_local))
            day_sql = _quote_sql_str(day_iso)
            select_sql = f"""
                WITH eligible AS (
                    SELECT
                        b.composite_figi,
                        CAST(b.sec_since_open AS INTEGER) AS sec_since_open,
                        b.close::DOUBLE AS close,
                        COALESCE(b.has_later_corrected_trade, false) AS has_later_corrected_trade
                    FROM read_parquet({bars_sql}) AS b
                    SEMI JOIN active_members AS m
                      ON b.composite_figi = m.composite_figi
                    WHERE b.is_rth = true
                      AND b.sec_since_open BETWEEN 1 AND {sess.session_duration_s}
                      AND b.close IS NOT NULL
                      AND isfinite(b.close)
                      AND b.close > 0
                      AND b.price_eligible_count > 0
                ),
                rth_dollar_vol AS (
                    SELECT
                        CAST(b.sec_since_open AS INTEGER) AS sec_since_open,
                        SUM(b.dollar_volume)::DOUBLE AS ew_dollar_volume_1s
                    FROM read_parquet({bars_sql}) AS b
                    SEMI JOIN active_members AS m
                      ON b.composite_figi = m.composite_figi
                    WHERE b.is_rth = true
                      AND b.sec_since_open BETWEEN 1 AND {sess.session_duration_s}
                      AND b.dollar_volume IS NOT NULL
                      AND isfinite(b.dollar_volume)
                      AND b.dollar_volume >= 0
                    GROUP BY CAST(b.sec_since_open AS INTEGER)
                ),
                steps AS (
                    SELECT
                        composite_figi,
                        sec_since_open,
                        has_later_corrected_trade,
                        LAG(close) OVER (
                            PARTITION BY composite_figi
                            ORDER BY sec_since_open
                        ) AS prev_close,
                        close
                    FROM eligible
                ),
                step_rets AS (
                    SELECT
                        composite_figi,
                        sec_since_open,
                        has_later_corrected_trade,
                        prev_close,
                        CASE
                            WHEN prev_close IS NOT NULL AND prev_close > 0
                            THEN (close / prev_close) - 1.0
                            ELSE 0.0
                        END AS raw_step_ret,
                        CASE
                            WHEN prev_close IS NOT NULL AND prev_close > 0
                            THEN LN(close / prev_close)
                            ELSE 0.0
                        END AS raw_log_ret
                    FROM steps
                ),
                per_sec AS (
                    SELECT
                        sec_since_open,
                        SUM(CASE WHEN prev_close IS NULL THEN 1 ELSE 0 END)::BIGINT
                            AS new_entrants,
                        COUNT(DISTINCT composite_figi)::UINTEGER AS traded_constituents,
                        COUNT(DISTINCT composite_figi) FILTER (
                            WHERE has_later_corrected_trade
                        )::UINTEGER AS corrected_constituents,
                        COUNT(DISTINCT composite_figi) FILTER (
                            WHERE prev_close IS NOT NULL AND prev_close > 0
                              AND ABS(raw_log_ret) > {_MAX_ABS_CONSTITUENT_LOG_RET}
                        )::UINTEGER AS outlier_step_constituents,
                        COALESCE(MAX(ABS(raw_step_ret)), 0.0)::DOUBLE
                            AS max_constituent_abs_ret_1s,
                        SUM(
                            CASE
                                WHEN prev_close IS NOT NULL AND prev_close > 0
                                THEN LEAST(
                                    {_MAX_ABS_CONSTITUENT_LOG_RET}::DOUBLE,
                                    GREATEST(-{_MAX_ABS_CONSTITUENT_LOG_RET}::DOUBLE, raw_log_ret)
                                )
                                ELSE 0.0
                            END
                        )::DOUBLE AS sum_log_ret
                    FROM step_rets
                    GROUP BY sec_since_open
                ),
                grid AS (
                    SELECT
                        CAST(gs.sec_since_open AS INTEGER) AS sec_since_open
                    FROM range(1, {sess.session_duration_s + 1}) AS gs(sec_since_open)
                ),
                dense AS (
                    SELECT
                        g.sec_since_open,
                        COALESCE(p.new_entrants, 0) AS new_entrants,
                        COALESCE(p.traded_constituents, 0)::UINTEGER AS traded_constituents,
                        COALESCE(p.corrected_constituents, 0)::UINTEGER AS corrected_constituents,
                        COALESCE(p.outlier_step_constituents, 0)::UINTEGER
                            AS outlier_step_constituents,
                        COALESCE(p.max_constituent_abs_ret_1s, 0.0)::DOUBLE
                            AS max_constituent_abs_ret_1s,
                        COALESCE(p.sum_log_ret, 0.0)::DOUBLE AS sum_log_ret,
                        COALESCE(dv.ew_dollar_volume_1s, 0.0)::DOUBLE AS ew_dollar_volume_1s
                    FROM grid AS g
                    LEFT JOIN per_sec AS p
                      ON g.sec_since_open = p.sec_since_open
                    LEFT JOIN rth_dollar_vol AS dv
                      ON g.sec_since_open = dv.sec_since_open
                ),
                with_active AS (
                    SELECT
                        sec_since_open,
                        SUM(new_entrants) OVER (
                            ORDER BY sec_since_open
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                        )::UINTEGER AS active_constituents,
                        COALESCE(
                            SUM(new_entrants) OVER (
                                ORDER BY sec_since_open
                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                            ),
                            0
                        )::UINTEGER AS prior_active_constituents,
                        traded_constituents,
                        corrected_constituents,
                        outlier_step_constituents,
                        max_constituent_abs_ret_1s,
                        sum_log_ret,
                        ew_dollar_volume_1s
                    FROM dense
                ),
                with_ret AS (
                    SELECT
                        sec_since_open,
                        active_constituents,
                        traded_constituents,
                        corrected_constituents,
                        outlier_step_constituents,
                        max_constituent_abs_ret_1s,
                        CASE
                            WHEN prior_active_constituents > 0
                            THEN sum_log_ret / prior_active_constituents::DOUBLE
                            ELSE 0.0::DOUBLE
                        END AS ew_log_ret_1s,
                        ew_dollar_volume_1s
                    FROM with_active
                ),
                with_cum AS (
                    SELECT
                        sec_since_open,
                        active_constituents,
                        traded_constituents,
                        corrected_constituents,
                        outlier_step_constituents,
                        max_constituent_abs_ret_1s,
                        (EXP(ew_log_ret_1s) - 1.0)::DOUBLE AS ew_ret_1s,
                        SUM(ew_log_ret_1s) OVER (
                            ORDER BY sec_since_open
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                        )::DOUBLE AS ew_cum_log_ret,
                        ew_dollar_volume_1s
                    FROM with_ret
                )
                SELECT
                    DATE {day_sql} AS trading_date,
                    ({sess.rth_open_ts_ns}::BIGINT
                        + sec_since_open::BIGINT * {NS_PER_SECOND}::BIGINT) AS bucket_end_ts,
                    sec_since_open,
                    {universe_count}::UINTEGER AS universe_constituents,
                    active_constituents,
                    traded_constituents,
                    corrected_constituents,
                    outlier_step_constituents,
                    max_constituent_abs_ret_1s,
                    ew_ret_1s,
                    EXP(ew_cum_log_ret)::DOUBLE AS ew_index,
                    ew_cum_log_ret,
                    ew_dollar_volume_1s
                FROM with_cum
                ORDER BY bucket_end_ts
            """
            copy_opts = _parquet_copy_options(config)
            con.execute(
                f"COPY ({select_sql}) TO {_quote_sql_str(str(out_local))} ({copy_opts})"
            )

            ok, reason = verify_local_parquet(out_local)
            if not ok:
                raise OSError(f"Generated ew_sp500_1s failed verification ({reason}): {out_local}")
            schema_errors = validate_parquet_schema(out_local, "derived.benchmarks.ew_sp500_1s")
            if schema_errors:
                raise ValueError(f"ew_sp500_1s schema mismatch: {'; '.join(schema_errors)}")

            out_sql = _quote_sql_str(str(out_local))
            row = con.execute(
                f"SELECT COUNT(*), COALESCE(MAX(active_constituents), 0) "
                f"FROM read_parquet({out_sql})"
            ).fetchone()
            assert row is not None
            row_count, max_active = row
        finally:
            con.close()

        size_bytes = out_local.stat().st_size
        out_uri = derived_storage.upload_file(
            out_local,
            out_rel,
            metadata={
                "stage": EW_BENCHMARK_STAGE,
                "schema_version": str(EW_BENCHMARK_SCHEMA_VERSION),
                "trading_date": day_iso,
                "universe_id": config.universe.universe_id,
                "row_count": str(int(row_count)),
            },
        )

    receipt = StageReceipt(
        stage=EW_BENCHMARK_STAGE,
        trading_date=day_iso,
        schema_version=EW_BENCHMARK_SCHEMA_VERSION,
        config_hash=config_hash,
        inputs_hash=inputs_hash,
        input_fingerprints=input_fps,
        output_uri=out_uri,
        output_size_bytes=size_bytes,
        row_count=int(row_count),
        distinct_instruments=int(max_active),
        built_at_utc=dt.datetime.now(dt.UTC).isoformat(),
        extra={
            "universe_id": config.universe.universe_id,
            "universe_constituents": universe_count,
            "session_duration_s": sess.session_duration_s,
            "is_early_close": sess.is_early_close,
        },
    )
    return BenchmarkBuildResult(
        trading_date=trading_date,
        output_uri=out_uri,
        output_size_bytes=size_bytes,
        row_count=int(row_count),
        distinct_instruments=int(max_active),
        receipt=receipt,
    )
