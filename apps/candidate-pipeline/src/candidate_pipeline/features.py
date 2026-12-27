"""Stage 2 (Optional): Causal NBBO microstructure enrichment (`<= signal_ts_ns`).

Performs a strict backward ASOF join from `derived/candidates/level_touches/v={version}/`
onto `massive/silver/us_stocks_sip/quotes_v1/` (`q.bucket_end_ts <= c.signal_ts_ns`) so every
attached quote snapshot was completely observed on or before `signal_ts_ns`.
"""

from __future__ import annotations

import datetime as dt
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

import duckdb
from forup_lake.duckdb_utils import configure_duckdb as _forup_configure_duckdb
from forup_lake.duckdb_utils import parquet_copy_options as _forup_parquet_copy_options
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str

from candidate_pipeline.config import PipelineConfig
from candidate_pipeline.manifest import StageReceipt, hash_input_fingerprints
from candidate_pipeline.storage import (
    StorageBackend,
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
    stage_local_input,
    verify_local_parquet,
)

NBBO_FEATURES_STAGE = "level_touches_nbbo"
NBBO_FEATURES_SCHEMA_VERSION = 1
RAW_QUOTES_DATASET = "us_stocks_sip/quotes_v1"


@dataclass(frozen=True)
class FeaturesBuildResult:
    trading_date: dt.date
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    receipt: StageReceipt



def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: PipelineConfig, temp_dir: Path
) -> None:
    _forup_configure_duckdb(
        con,
        threads=config.parquet.duckdb_threads,
        memory_limit=config.parquet.duckdb_memory_limit,
        temp_dir=temp_dir,
        preserve_insertion_order=False,
    )


def _parquet_copy_options(config: PipelineConfig) -> str:
    return _forup_parquet_copy_options(
        compression=config.parquet.compression,
        compression_level=config.parquet.compression_level,
        parquet_version=config.parquet.parquet_version,
        row_group_size=config.parquet.row_group_size,
    )


def enrich_level_touches_nbbo_for_date(
    trading_date: dt.date,
    *,
    config: PipelineConfig,
    massive_storage: StorageBackend,
    derived_storage: StorageBackend,
    signals_storage: StorageBackend | None = None,
    scratch_root: Path | None = None,
) -> FeaturesBuildResult:
    """Attach strictly-causal NBBO features (`<= signal_ts_ns`) to `level_touches`."""
    sig_storage = signals_storage if signals_storage is not None else derived_storage
    version = int(config.candidates.version)
    cand_rel = level_touches_rel_path(trading_date, version=version)
    quotes_rel = massive_dataset_rel_path(RAW_QUOTES_DATASET, trading_date)
    if not sig_storage.exists(cand_rel):
        raise FileNotFoundError(
            f"Missing level_touches for {trading_date.isoformat()}: "
            f"{sig_storage.uri_for(cand_rel)}"
        )
    if not massive_storage.exists(quotes_rel):
        raise FileNotFoundError(
            f"Missing quotes_v1 for {trading_date.isoformat()}: "
            f"{massive_storage.uri_for(quotes_rel)}"
        )

    out_rel = nbbo_features_rel_path(trading_date, version=version)
    input_fps = {
        "level_touches_size": str(sig_storage.file_size(cand_rel) or 0),
        "quotes_v1_size": str(massive_storage.file_size(quotes_rel) or 0),
    }
    inputs_hash = hash_input_fingerprints(input_fps)
    config_hash = config.stage_config_hash(NBBO_FEATURES_STAGE)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="cp_feat_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        cand_local = stage_local_input(sig_storage, cand_rel, tmp / "in")
        quotes_local = stage_local_input(massive_storage, quotes_rel, tmp / "in")
        out_local = tmp / "level_touches_nbbo.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            cand_sql = _quote_sql_str(str(cand_local))
            quotes_sql = _quote_sql_str(str(quotes_local))

            select_sql = f"""
                WITH c AS (
                    SELECT
                        event_id,
                        trading_date,
                        composite_figi,
                        upper(ticker) AS ticker,
                        signal_ts_ns,
                        trigger_close,
                        primary_level_price
                    FROM read_parquet({cand_sql})
                ),
                q AS (
                    SELECT
                        upper(q.ticker) AS ticker,
                        q.bucket_end_ts AS quote_bucket_end_ts,
                        q.last_sip_timestamp AS quote_last_sip_ts,
                        q.bid_price,
                        q.bid_size,
                        q.ask_price,
                        q.ask_size,
                        q.quote_updates,
                        q.is_locked
                    FROM read_parquet({quotes_sql}) AS q
                    SEMI JOIN (SELECT DISTINCT ticker FROM c) AS ct
                      ON upper(q.ticker) = ct.ticker
                ),
                joined AS (
                    SELECT
                        c.event_id,
                        c.trading_date,
                        c.composite_figi,
                        c.ticker,
                        c.signal_ts_ns,
                        q.quote_bucket_end_ts,
                        q.quote_last_sip_ts,
                        CASE
                            WHEN q.quote_last_sip_ts IS NOT NULL
                            THEN (c.signal_ts_ns - q.quote_last_sip_ts)::DOUBLE / 1000000.0
                        END AS quote_age_ms,
                        q.bid_price,
                        q.ask_price,
                        CASE
                            WHEN q.bid_price IS NOT NULL AND q.ask_price IS NOT NULL
                            THEN (q.bid_price + q.ask_price) / 2.0
                        END AS mid_price,
                        q.bid_size,
                        q.ask_size,
                        q.quote_updates,
                        q.is_locked,
                        c.trigger_close,
                        c.primary_level_price
                    FROM c
                    ASOF LEFT JOIN q
                      ON c.ticker = q.ticker
                     AND c.signal_ts_ns >= q.quote_bucket_end_ts
                )
                SELECT
                    event_id,
                    trading_date,
                    composite_figi,
                    ticker,
                    signal_ts_ns,
                    quote_bucket_end_ts,
                    quote_last_sip_ts,
                    quote_age_ms,
                    bid_price,
                    ask_price,
                    mid_price,
                    bid_size,
                    ask_size,
                    CASE
                        WHEN mid_price > 0
                        THEN ((ask_price - bid_price) / mid_price) * 10000.0
                    END AS spread_bps,
                    CASE
                        WHEN (bid_size + ask_size) > 0
                        THEN (bid_size::DOUBLE - ask_size::DOUBLE)
                             / (bid_size::DOUBLE + ask_size::DOUBLE)
                    END AS bid_ask_imbalance,
                    CASE
                        WHEN mid_price > 0
                        THEN ((trigger_close - mid_price) / mid_price) * 10000.0
                    END AS trade_vs_mid_bps,
                    CASE
                        WHEN mid_price > 0
                        THEN ((primary_level_price - mid_price) / mid_price) * 10000.0
                    END AS level_vs_mid_bps,
                    quote_updates,
                    is_locked
                FROM joined
                ORDER BY composite_figi, signal_ts_ns, event_id
            """

            copy_opts = _parquet_copy_options(config)
            con.execute(
                f"COPY ({select_sql}) TO {_quote_sql_str(str(out_local))} ({copy_opts})"
            )

            ok, reason = verify_local_parquet(out_local)
            if not ok:
                raise OSError(f"level_touches_nbbo verification failed ({reason}): {out_local}")

            row_count, distinct_inst = con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT composite_figi) "
                f"FROM read_parquet({_quote_sql_str(str(out_local))})"
            ).fetchone()
        finally:
            con.close()

        out_size = os.path.getsize(out_local)
        output_uri = sig_storage.upload_file(out_local, out_rel)

    receipt = StageReceipt(
        stage=NBBO_FEATURES_STAGE,
        trading_date=trading_date.isoformat(),
        schema_version=NBBO_FEATURES_SCHEMA_VERSION,
        config_hash=config_hash,
        inputs_hash=inputs_hash,
        input_fingerprints=input_fps,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        built_at_utc=dt.datetime.now(dt.UTC).isoformat(),
        extra={"version": version},
    )
    return FeaturesBuildResult(
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        receipt=receipt,
    )
