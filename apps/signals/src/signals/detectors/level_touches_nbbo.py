"""Detector: Causal NBBO microstructure enrichment (`<= signal_ts_ns`) for `level_touches`.

Performs a strict backward ASOF join from `signals/level_touches/v={version}/`
onto `massive/silver/us_stocks_sip/quotes_v1/` (`q.bucket_end_ts <= c.signal_ts_ns`) so every
attached quote snapshot was completely observed on or before `signal_ts_ns`.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import tempfile
from pathlib import Path

import duckdb
from forup_lake.calendar import session_info
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import (
    configure_duckdb_from_config,
    parquet_copy_options_from_config,
)
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.manifest import StageReceipt, hash_input_fingerprints
from forup_lake.paths import (
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
)
from forup_lake.storage import StorageBackend, stage_local_input, verify_local_parquet

from signals.config import SignalsConfig
from signals.registry import DetectorBuildResult, DetectorContext, ValidationIssue

NBBO_FEATURES_STAGE = "level_touches_nbbo"
NBBO_FEATURES_DATASET_ID = "signals.features.level_touches_nbbo"
NBBO_FEATURES_SCHEMA_VERSION = 1
RAW_QUOTES_DATASET = "us_stocks_sip/quotes_v1"


def _configure_duckdb(
    con: duckdb.DuckDBPyConnection, config: SignalsConfig, temp_dir: Path
) -> None:
    configure_duckdb_from_config(con, config.parquet, temp_dir, preserve_insertion_order=False)


def _parquet_copy_options(config: SignalsConfig) -> str:
    return parquet_copy_options_from_config(config.parquet)


def nbbo_features_config_hash(config: SignalsConfig) -> str:
    """Canonical SHA-256 config digest for `level_touches_nbbo` receipts."""
    payload = {
        "universe": {
            "universe_id": config.universe.universe_id,
            "warmup_td": config.universe.warmup_td,
        },
        "candidates_version": config.level_touches.version,
        "quote_policy": "rth_valid_nbbo_v4",
        "max_nbbo_quote_age_ms": config.level_touches.max_nbbo_quote_age_ms,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def nbbo_features_input_fingerprints(
    trading_date: dt.date,
    *,
    config: SignalsConfig,
    massive_storage: StorageBackend,
    signals_storage: StorageBackend,
) -> dict[str, str]:
    """Compute consistent upstream input fingerprints for `level_touches_nbbo`."""
    version = int(config.level_touches.version)
    return {
        "level_touches_size": str(
            signals_storage.file_size(level_touches_rel_path(trading_date, version=version)) or 0
        ),
        "quotes_v1_size": str(
            massive_storage.file_size(massive_dataset_rel_path(RAW_QUOTES_DATASET, trading_date))
            or 0
        ),
    }


def enrich_level_touches_nbbo_for_date(
    trading_date: dt.date,
    *,
    config: SignalsConfig,
    massive_storage: StorageBackend,
    signals_storage: StorageBackend,
    scratch_root: Path | None = None,
) -> DetectorBuildResult:
    """Attach strictly-causal NBBO features (`<= signal_ts_ns`) to `level_touches`."""
    sess = session_info(trading_date)
    max_age_ms = float(config.level_touches.max_nbbo_quote_age_ms)
    version = int(config.level_touches.version)
    cand_rel = level_touches_rel_path(trading_date, version=version)
    quotes_rel = massive_dataset_rel_path(RAW_QUOTES_DATASET, trading_date)
    if not signals_storage.exists(cand_rel):
        raise FileNotFoundError(
            f"Missing level_touches for {trading_date.isoformat()}: "
            f"{signals_storage.uri_for(cand_rel)}"
        )
    if not massive_storage.exists(quotes_rel):
        raise FileNotFoundError(
            f"Missing quotes_v1 for {trading_date.isoformat()}: "
            f"{massive_storage.uri_for(quotes_rel)}"
        )

    out_rel = nbbo_features_rel_path(trading_date, version=version)
    input_fps = nbbo_features_input_fingerprints(
        trading_date,
        config=config,
        massive_storage=massive_storage,
        signals_storage=signals_storage,
    )
    inputs_hash = hash_input_fingerprints(input_fps)
    config_hash = nbbo_features_config_hash(config)

    base_scratch = scratch_root or (
        Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    )
    with tempfile.TemporaryDirectory(prefix="sig_nbbo_", dir=base_scratch) as tmpdir:
        tmp = Path(tmpdir)
        cand_local = stage_local_input(signals_storage, cand_rel, tmp / "in")
        quotes_local = stage_local_input(massive_storage, quotes_rel, tmp / "in")
        out_local = tmp / "level_touches_nbbo.parquet"
        duck_tmp = tmp / "ducktmp"
        duck_tmp.mkdir(parents=True, exist_ok=True)

        con = duckdb.connect(database=":memory:")
        try:
            _configure_duckdb(con, config, duck_tmp)
            cand_sql = _quote_sql_str(str(cand_local))
            quotes_sql = _quote_sql_str(str(quotes_local))

            q_cols = {
                str(r[0])
                for r in con.execute(
                    f"DESCRIBE SELECT * FROM read_parquet({quotes_sql})"
                ).fetchall()
            }
            valid_nbbo_prefix = (
                "COALESCE(q.is_valid_nbbo, false) AND "
                if "is_valid_nbbo" in q_cols
                else ""
            )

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
                        q.is_locked,
                        (
                            {valid_nbbo_prefix}isfinite(q.bid_price)
                            AND isfinite(q.ask_price)
                            AND q.bid_price > 0
                            AND q.ask_price > 0
                            AND q.bid_price <= q.ask_price
                        ) AS is_valid_row
                    FROM read_parquet({quotes_sql}) AS q
                    SEMI JOIN (SELECT DISTINCT ticker FROM c) AS ct
                      ON upper(q.ticker) = ct.ticker
                    WHERE q.bucket_end_ts > {sess.rth_open_ts_ns}
                ),
                joined AS (
                    SELECT
                        c.event_id,
                        c.trading_date,
                        c.composite_figi,
                        c.ticker,
                        c.signal_ts_ns,
                        CASE WHEN q.is_valid_row THEN q.quote_bucket_end_ts END
                            AS quote_bucket_end_ts,
                        CASE WHEN q.is_valid_row THEN q.quote_last_sip_ts END
                            AS quote_last_sip_ts,
                        CASE
                            WHEN q.is_valid_row AND q.quote_last_sip_ts IS NOT NULL
                            THEN (c.signal_ts_ns - q.quote_last_sip_ts)::DOUBLE / 1000000.0
                        END AS quote_age_ms,
                        CASE WHEN q.is_valid_row THEN q.bid_price END AS bid_price,
                        CASE WHEN q.is_valid_row THEN q.ask_price END AS ask_price,
                        CASE
                            WHEN q.is_valid_row
                             AND q.bid_price > 0
                             AND q.ask_price > 0
                             AND q.bid_price <= q.ask_price
                            THEN (q.bid_price + q.ask_price) / 2.0
                        END AS mid_price,
                        CASE WHEN q.is_valid_row THEN q.bid_size END AS bid_size,
                        CASE WHEN q.is_valid_row THEN q.ask_size END AS ask_size,
                        CASE WHEN q.is_valid_row THEN q.quote_updates END AS quote_updates,
                        CASE
                            WHEN q.is_valid_row AND q.quote_bucket_end_ts IS NOT NULL
                            THEN (COALESCE(q.is_locked, false) OR q.bid_price >= q.ask_price)
                        END AS is_locked,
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
                    (quote_age_ms IS NULL OR quote_age_ms > {max_age_ms}) AS is_stale_quote,
                    bid_price,
                    ask_price,
                    mid_price,
                    bid_size,
                    ask_size,
                    CASE
                        WHEN bid_price > 0
                         AND ask_price > 0
                         AND bid_price <= ask_price
                         AND mid_price > 0
                        THEN ((ask_price - bid_price) / mid_price) * 10000.0
                    END AS spread_bps,
                    CASE
                        WHEN (bid_size + ask_size) > 0
                        THEN (bid_size::DOUBLE - ask_size::DOUBLE)
                             / (bid_size::DOUBLE + ask_size::DOUBLE)
                    END AS bid_ask_imbalance,
                    CASE
                        WHEN bid_price > 0
                         AND ask_price > 0
                         AND bid_price <= ask_price
                         AND mid_price > 0
                        THEN ((trigger_close - mid_price) / mid_price) * 10000.0
                    END AS trade_vs_mid_bps,
                    CASE
                        WHEN bid_price > 0
                         AND ask_price > 0
                         AND bid_price <= ask_price
                         AND mid_price > 0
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
            schema_errs = validate_parquet_schema(out_local, NBBO_FEATURES_DATASET_ID)
            if schema_errs:
                raise RuntimeError(
                    f"level_touches_nbbo schema drift: {'; '.join(schema_errs)}"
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
        output_uri = signals_storage.upload_file(out_local, out_rel)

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
    return DetectorBuildResult(
        detector=NBBO_FEATURES_STAGE,
        trading_date=trading_date,
        output_uri=output_uri,
        output_size_bytes=int(out_size),
        row_count=int(row_count),
        distinct_instruments=int(distinct_inst),
        receipt=receipt,
    )


class LevelTouchesNbboDetector:
    """Built-in detector plugin emitting `signals.features.level_touches_nbbo`."""

    name = NBBO_FEATURES_STAGE
    dataset_id = NBBO_FEATURES_DATASET_ID
    schema_version = NBBO_FEATURES_SCHEMA_VERSION
    depends_on: tuple[str, ...] = ("level_touches",)
    aliases: tuple[str, ...] = ("features", "nbbo")
    uses_rollup_cache = False
    description = "Causal NBBO microstructure snapshot attached to each level_touches event."

    def output_prefix(self, config: SignalsConfig) -> str:
        return f"features/level_touches_nbbo/v={int(config.level_touches.version)}/"

    def output_rel_path(self, trading_date: dt.date, config: SignalsConfig) -> str:
        return nbbo_features_rel_path(trading_date, version=int(config.level_touches.version))

    def config_hash(self, config: SignalsConfig) -> str:
        return nbbo_features_config_hash(config)

    def input_fingerprints(self, trading_date: dt.date, ctx: DetectorContext) -> dict[str, str]:
        return nbbo_features_input_fingerprints(
            trading_date,
            config=ctx.config,
            massive_storage=ctx.massive_storage,
            signals_storage=ctx.signals_storage,
        )

    def build_date(self, trading_date: dt.date, ctx: DetectorContext) -> DetectorBuildResult:
        return enrich_level_touches_nbbo_for_date(
            trading_date,
            config=ctx.config,
            massive_storage=ctx.massive_storage,
            signals_storage=ctx.signals_storage,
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

        nbbo_cols = {
            str(r[0])
            for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({sql_path})").fetchall()
        }
        last_sip_check = (
            "OR (quote_last_sip_ts IS NOT NULL AND quote_last_sip_ts > signal_ts_ns)"
            if "quote_last_sip_ts" in nbbo_cols
            else ""
        )
        max_age_ms = float(config.level_touches.max_nbbo_quote_age_ms)
        float_checks = [
            f"({col} IS NOT NULL AND NOT isfinite({col}))"
            for col in (
                "bid_price",
                "ask_price",
                "mid_price",
                "spread_bps",
                "bid_ask_imbalance",
                "trade_vs_mid_bps",
                "level_vs_mid_bps",
                "quote_age_ms",
            )
            if col in nbbo_cols
        ]
        extra_preds = list(float_checks)
        if "bid_ask_imbalance" in nbbo_cols:
            extra_preds.append(
                "(bid_ask_imbalance IS NOT NULL AND ABS(bid_ask_imbalance) > 1.0 + 1e-9)"
            )
        if {"is_stale_quote", "quote_age_ms"}.issubset(nbbo_cols):
            extra_preds.append(
                "(is_stale_quote IS DISTINCT FROM "
                f"(quote_age_ms IS NULL OR quote_age_ms > {max_age_ms}))"
            )
        extra_sql = ("OR " + " OR ".join(extra_preds)) if extra_preds else ""
        bad_row = con.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet({sql_path})
            WHERE (quote_bucket_end_ts IS NOT NULL AND quote_bucket_end_ts > signal_ts_ns)
               {last_sip_check}
               OR (bid_price IS NOT NULL AND bid_price <= 0)
               OR (ask_price IS NOT NULL AND ask_price <= 0)
               OR (bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price)
               OR (spread_bps IS NOT NULL AND spread_bps < 0)
               OR (quote_age_ms IS NOT NULL AND quote_age_ms < 0)
               {extra_sql}
            """
        ).fetchone()
        assert bad_row is not None
        (bad_nbbo,) = bad_row
        if bad_nbbo > 0:
            issues.append(
                ValidationIssue(
                    self.name,
                    day_iso,
                    "strict_nbbo_causality",
                    f"Found {bad_nbbo} rows failing NBBO causality/finite/spread/imbalance/stale "
                    "invariants.",
                )
            )

        cand_rel = level_touches_rel_path(trading_date, version=config.level_touches.version)
        if signals_storage.exists(cand_rel):
            cand_local = stage_local_input(signals_storage, cand_rel, tmp_dir, reuse_cached=True)
            cand_sql = _quote_sql_str(str(cand_local))
            mismatch_row = con.execute(
                f"""
                SELECT COUNT(*)
                FROM (SELECT DISTINCT event_id FROM read_parquet({cand_sql})) AS c
                FULL OUTER JOIN (SELECT DISTINCT event_id FROM read_parquet({sql_path})) AS n
                  ON c.event_id = n.event_id
                WHERE c.event_id IS NULL OR n.event_id IS NULL
                """
            ).fetchone()
            assert mismatch_row is not None
            (unmatched_ev,) = mismatch_row
            if unmatched_ev > 0:
                issues.append(
                    ValidationIssue(
                        self.name,
                        day_iso,
                        "event_id_parity",
                        f"Found {unmatched_ev} unmatched event_id rows vs level_touches.",
                    )
                )
        return issues
