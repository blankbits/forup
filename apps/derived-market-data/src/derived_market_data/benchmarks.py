"""Causal 1-second intraday buy-and-hold equal-weight universe benchmark (`ew_sp500_1s/v=1/`).

Builds a dense RTH 1-second equal-weight basket (`sec_since_open = 1 .. session_duration_s`)
strictly from point-in-time active universe constituents in `derived/bars/trades_1s/v=3/`:
- Zero backward backfill: each constituent enters `active_constituents` at its first causal RTH
  price-eligible print with fixed shares `q_i = I_{s_i} / P_{i, s_i}` (zero jump).
- Exact self-financing buy-and-hold wealth path: zero bid-ask bounce compounding and zero
  Value-Line volatility drag (`ew_ret_1s = ew_index[t] / ew_index[t-1] - 1`).
- Self-healing symmetric `[0.5x, 2.0x]` single-tick outlier clamp relative to last clean price.
- Excludes warmup-only symbols (`refdata.active_members(trading_date)`).
"""

from __future__ import annotations

import csv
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
_MAX_PRICE_STEP_MULT = 2.0  # Symmetric [0.5x, 2.0x] single-tick clamp
_MIN_PRICE_STEP_MULT = 0.5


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


def _compute_buy_and_hold_rows(
    *,
    session_duration_s: int,
    universe_count: int,
    rth_open_ts_ns: int,
    trading_date_iso: str,
    bar_rows: list[tuple[int, int, float, bool]],
    dvol_rows: list[tuple[int, float]],
) -> tuple[list[tuple[object, ...]], int]:
    """Compute dense 1..session_duration_s buy-and-hold equal-weight basket rows.

    `bar_rows` must be sorted by `(sec_since_open, figi_idx)` where `sec_since_open` is in
    `[1, session_duration_s]` and `figi_idx` is in `[0, universe_count)`.
    """
    n = session_duration_s
    dvol_by_sec = [0.0] * n
    for sec, dv in dvol_rows:
        if 1 <= sec <= n:
            dvol_by_sec[sec - 1] = dv

    shares = [0.0] * universe_count
    eff_price = [0.0] * universe_count
    clean_anchor = [0.0] * universe_count
    active_count = 0
    total_value = 0.0
    index_level = 1.0

    row_i = 0
    n_rows = len(bar_rows)
    out_rows: list[tuple[object, ...]] = []
    for sec in range(1, n + 1):
        traded = 0
        corrected = 0
        outliers = 0
        max_abs_step = 0.0
        new_prices: list[tuple[int, float]] = []

        while row_i < n_rows and bar_rows[row_i][0] == sec:
            _s, figi_idx, close_px, has_corr = bar_rows[row_i]
            row_i += 1
            traded += 1
            if has_corr:
                corrected += 1
            if shares[figi_idx] > 0.0:
                prev_eff = eff_price[figi_idx]
                anchor_px = clean_anchor[figi_idx]
                raw_abs_ret = abs((close_px / anchor_px) - 1.0)
                if raw_abs_ret > max_abs_step:
                    max_abs_step = raw_abs_ret
                lo = anchor_px * _MIN_PRICE_STEP_MULT
                hi = anchor_px * _MAX_PRICE_STEP_MULT
                if close_px < lo:
                    p_eff = lo
                    outliers += 1
                elif close_px > hi:
                    p_eff = hi
                    outliers += 1
                else:
                    p_eff = close_px
                    clean_anchor[figi_idx] = close_px
                total_value += shares[figi_idx] * (p_eff - prev_eff)
                eff_price[figi_idx] = p_eff
            elif close_px > 0.0 and math.isfinite(close_px):
                new_prices.append((figi_idx, close_px))

        if active_count > 0:
            new_index = total_value / active_count
            ew_ret = (new_index / index_level) - 1.0
            index_level = new_index
        else:
            ew_ret = 0.0

        for figi_idx, p_first in new_prices:
            shares[figi_idx] = index_level / p_first
            eff_price[figi_idx] = p_first
            clean_anchor[figi_idx] = p_first
            total_value += index_level
            active_count += 1

        bucket_end_ts = rth_open_ts_ns + sec * NS_PER_SECOND
        out_rows.append(
            (
                trading_date_iso,
                bucket_end_ts,
                sec,
                universe_count,
                active_count,
                traded,
                corrected,
                outliers,
                max_abs_step,
                ew_ret,
                index_level,
                math.log(index_level),
                dvol_by_sec[sec - 1],
            )
        )

    return out_rows, active_count


def build_ew_benchmark_1s_for_date(
    trading_date: dt.date,
    *,
    config: DerivedMarketDataConfig,
    derived_storage: StorageBackend,
    refdata: RefdataSnapshot,
    known_bars_sizes: dict[str, int] | None = None,
    scratch_root: Path | None = None,
) -> BenchmarkBuildResult:
    """Build dense causal 1s buy-and-hold equal-weight benchmark Parquet for one trading date."""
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
        csv_local = tmp / "ew_rows.csv"
        duckdb_tmp = tmp / "duckdb_tmp"
        duckdb_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duckdb_tmp)
            con.execute(
                "CREATE TEMP TABLE active_members ("
                "composite_figi VARCHAR NOT NULL, figi_idx INTEGER NOT NULL)"
            )
            con.executemany(
                "INSERT INTO active_members (composite_figi, figi_idx) VALUES (?, ?)",
                [(figi, idx) for idx, (figi, _ticker) in enumerate(active)],
            )

            bars_sql = _quote_sql_str(str(bars_local))
            bar_rows = [
                (int(r[0]), int(r[1]), float(r[2]), bool(r[3]))
                for r in con.execute(
                    f"""
                    SELECT
                        CAST(b.sec_since_open AS INTEGER) AS sec_since_open,
                        m.figi_idx,
                        b.close::DOUBLE AS close,
                        COALESCE(b.has_later_corrected_trade, false) AS has_later_corrected_trade
                    FROM read_parquet({bars_sql}) AS b
                    INNER JOIN active_members AS m
                      ON b.composite_figi = m.composite_figi
                    WHERE b.is_rth = true
                      AND b.sec_since_open BETWEEN 1 AND {sess.session_duration_s}
                      AND b.close IS NOT NULL
                      AND isfinite(b.close)
                      AND b.close > 0
                      AND b.price_eligible_count > 0
                    ORDER BY sec_since_open, m.figi_idx
                    """
                ).fetchall()
            ]
            dvol_rows = [
                (int(r[0]), float(r[1]))
                for r in con.execute(
                    f"""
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
                    """
                ).fetchall()
            ]

            out_rows, max_active = _compute_buy_and_hold_rows(
                session_duration_s=sess.session_duration_s,
                universe_count=universe_count,
                rth_open_ts_ns=sess.rth_open_ts_ns,
                trading_date_iso=day_iso,
                bar_rows=bar_rows,
                dvol_rows=dvol_rows,
            )

            with csv_local.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerows(out_rows)

            csv_sql = _quote_sql_str(str(csv_local))
            copy_opts = _parquet_copy_options(config)
            con.execute(
                f"""
                COPY (
                    SELECT
                        trading_date,
                        bucket_end_ts,
                        sec_since_open,
                        universe_constituents,
                        active_constituents,
                        traded_constituents,
                        corrected_constituents,
                        outlier_step_constituents,
                        max_constituent_abs_ret_1s,
                        ew_ret_1s,
                        ew_index,
                        ew_cum_log_ret,
                        ew_dollar_volume_1s
                    FROM read_csv(
                        {csv_sql},
                        header=false,
                        columns={{
                            'trading_date': 'DATE',
                            'bucket_end_ts': 'BIGINT',
                            'sec_since_open': 'INTEGER',
                            'universe_constituents': 'UINTEGER',
                            'active_constituents': 'UINTEGER',
                            'traded_constituents': 'UINTEGER',
                            'corrected_constituents': 'UINTEGER',
                            'outlier_step_constituents': 'UINTEGER',
                            'max_constituent_abs_ret_1s': 'DOUBLE',
                            'ew_ret_1s': 'DOUBLE',
                            'ew_index': 'DOUBLE',
                            'ew_cum_log_ret': 'DOUBLE',
                            'ew_dollar_volume_1s': 'DOUBLE'
                        }}
                    )
                    ORDER BY bucket_end_ts
                ) TO {_quote_sql_str(str(out_local))} ({copy_opts})
                """
            )

            ok, reason = verify_local_parquet(out_local)
            if not ok:
                raise OSError(f"Generated ew_sp500_1s failed verification ({reason}): {out_local}")
            schema_errors = validate_parquet_schema(out_local, "derived.benchmarks.ew_sp500_1s")
            if schema_errors:
                raise ValueError(f"ew_sp500_1s schema mismatch: {'; '.join(schema_errors)}")

            row_count = len(out_rows)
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
