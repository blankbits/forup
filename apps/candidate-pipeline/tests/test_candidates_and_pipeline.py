"""End-to-end tests for Stage 1C `level_touches`, Stage 2 `nbbo`, validator, and CLI."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from candidate_pipeline.bars import RAW_TRADES_DATASET
from candidate_pipeline.calendar import NS_PER_SECOND, prior_trading_days, session_info
from candidate_pipeline.cli import main as cli_main
from candidate_pipeline.config import PipelineConfig, StorageConfig
from candidate_pipeline.features import RAW_QUOTES_DATASET
from candidate_pipeline.pipeline import CandidatePipeline
from candidate_pipeline.storage import (
    LocalStorage,
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
)
from candidate_pipeline.validate import validate_derived_dates


def _seed_refdata(refdata_root: Path) -> None:
    (refdata_root / "silver").mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE universe_memberships (
                universe_id VARCHAR, symbol VARCHAR, valid_from DATE, valid_to DATE,
                name VARCHAR, instrument_id VARCHAR, share_class_figi VARCHAR, cik VARCHAR
            );
            INSERT INTO universe_memberships VALUES
                ('SP500', 'AAPL', DATE '2015-12-29', NULL, 'Apple', 'BBG_AAPL', 'SC_A', NULL),
                ('SP500', 'MSFT', DATE '2015-12-29', NULL, 'Microsoft', 'BBG_MSFT', 'SC_M', NULL);
            """
        )
        mem_out = refdata_root / "silver" / "universe_memberships.parquet"
        con.execute(f"COPY universe_memberships TO '{mem_out}' (FORMAT PARQUET)")
        con.execute(
            """
            CREATE TABLE splits (
                split_id VARCHAR, composite_figi VARCHAR, ticker VARCHAR, execution_date DATE,
                split_from DOUBLE, split_to DOUBLE, split_ratio DOUBLE,
                price_factor DOUBLE, volume_factor DOUBLE, adjustment_type VARCHAR,
                vendor_historical_adjustment_factor DOUBLE, figi_resolution_source VARCHAR,
                validation_status VARCHAR, observed_price_jump_ratio DOUBLE, source VARCHAR
            );
            """
        )
        con.execute(
            f"COPY splits TO '{refdata_root / 'silver' / 'splits.parquet'}' (FORMAT PARQUET)"
        )
    finally:
        con.close()


def _write_trades(
    massive_storage: LocalStorage,
    day: dt.date,
    rows: list[tuple[str, int, int, str, int, float, int, str | None]],
) -> None:
    rel = massive_dataset_rel_path(RAW_TRADES_DATASET, day)
    dest = Path(massive_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE t (
                ticker VARCHAR, sip_timestamp BIGINT, sequence_number BIGINT,
                id VARCHAR, correction SMALLINT, price DOUBLE, size UINTEGER,
                conditions VARCHAR
            )
            """
        )
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def _write_quotes(
    massive_storage: LocalStorage,
    day: dt.date,
    rows: list[tuple[str, int, int, float, int, float, int, int, bool]],
) -> None:
    rel = massive_dataset_rel_path(RAW_QUOTES_DATASET, day)
    dest = Path(massive_storage.uri_for(rel))
    dest.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE q (
                ticker VARCHAR, bucket_end_ts BIGINT, last_sip_timestamp BIGINT,
                bid_price DOUBLE, bid_size UINTEGER, ask_price DOUBLE, ask_size UINTEGER,
                quote_updates UINTEGER, is_locked BOOLEAN
            )
            """
        )
        con.executemany("INSERT INTO q VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        con.execute(f"COPY q TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def test_end_to_end_level_touches_range_windows_collapse_and_causal_nbbo(tmp_path: Path) -> None:
    _seed_refdata(tmp_path / "refdata")
    massive = LocalStorage(tmp_path / "massive")

    target_day = dt.date(2025, 1, 10)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=False)

    # Seed 5 prior days:
    # - AAPL: steady highs ramping up so day T-1 sets BOTH 1td_high and 5td_high = 105.0!
    #   Steady volume 100 at sec 10, 50, 100, 200, 300.
    # - MSFT: steady highs 200.0..204.0, lows 195.0..199.0 (1td_high=204, 5td_high=204).
    for idx, d in enumerate(prior5):
        t0 = session_info(d).rth_open_ts_ns
        a_hi = 101.0 + idx  # 101, 102, 103, 104, 105 -> both 1td_high & 5td_high == 105.0!
        a_lo = 99.0
        m_hi = 200.0 + idx  # 200..204
        m_lo = 195.0 + idx  # 195..199
        rows = [
            ("AAPL", t0 + 9 * NS_PER_SECOND + 100, 1, f"a1_{idx}", 0, a_lo, 100, ""),
            ("AAPL", t0 + 199 * NS_PER_SECOND + 100, 2, f"a2_{idx}", 0, a_hi, 100 + idx * 10, ""),
            ("MSFT", t0 + 9 * NS_PER_SECOND + 100, 3, f"m1_{idx}", 0, m_lo, 100, ""),
            ("MSFT", t0 + 199 * NS_PER_SECOND + 100, 4, f"m2_{idx}", 0, m_hi, 100, ""),
        ]
        _write_trades(massive, d, rows)

    # Target day trades:
    # - AAPL: opens at 103.0 at sec=10 (vol=50), trades at 104.0 at sec=100 (vol=500),
    #   then quiet until sec=200 (100s later!) where it breaks 105.5 with a burst vol=5000 (ISO)!
    #   -> Must collapse 1td_high + 5td_high into ONE row!
    #   -> Dense clock-second RANGE check at sec=200: vol_10s=5000, vol_60s=5000 (NOT 5500!),
    #      vol_300s=5550 (includes sec=100 and sec=10)!
    #   -> approach_side == 'from_below'
    # - MSFT: gaps open ABOVE 204.0 at 206.0 at sec=1 (approach_side == 'gapped_beyond'),
    #   and also has a later-cancelled correction=8 print at sec=1!
    t0 = session_info(target_day).rth_open_ts_ns
    target_trades = [
        ("AAPL", t0 + 9 * NS_PER_SECOND + 100, 1, "ta1", 0, 103.0, 50, ""),
        ("AAPL", t0 + 99 * NS_PER_SECOND + 100, 2, "ta2", 0, 104.0, 500, ""),
        ("AAPL", t0 + 199 * NS_PER_SECOND + 100, 3, "ta3", 0, 105.5, 5000, "14"),
        # Second touch of 105.0 at sec=250 must NOT fire in retouch_mode='none'
        ("AAPL", t0 + 249 * NS_PER_SECOND + 100, 4, "ta4", 0, 106.0, 100, ""),
        # MSFT gaps beyond 1td_high & 5td_high at sec=1 with a correction=8 print present
        ("MSFT", t0 + 100, 5, "tm1", 8, 206.0, 300, ""),
    ]
    _write_trades(massive, target_day, target_trades)

    # Quotes for Stage 2 NBBO enrichment:
    # - AAPL quote at sec=200 (bucket_end_ts == signal_ts_ns): bid=105.40, ask=105.60
    # - AAPL FUTURE quote at sec=201 (bucket_end_ts == signal_ts_ns + 1s): bid=109.00, ask=109.10
    #   (MUST NOT be joined!)
    target_quotes = [
        (
            "AAPL",
            t0 + 200 * NS_PER_SECOND,
            t0 + 200 * NS_PER_SECOND - 5_000_000,
            105.40,
            400,
            105.60,
            100,
            12,
            False,
        ),
        (
            "AAPL",
            t0 + 201 * NS_PER_SECOND,
            t0 + 201 * NS_PER_SECOND - 1_000_000,
            109.00,
            100,
            109.10,
            100,
            5,
            False,
        ),
    ]
    _write_quotes(massive, target_day, target_quotes)

    config = PipelineConfig(storage=StorageConfig(root_uri=str(tmp_path)))
    pipe = CandidatePipeline(config)

    # Build bars for all 5 prior days + target day, then baselines, candidates, and NBBO features.
    bar_sum = pipe.run_stage("trades_1s", [*prior5, target_day])
    assert bar_sum.failed == 0
    assert bar_sum.built == 6

    summaries = pipe.run_stages(["baselines", "candidates", "features"], [target_day])
    assert all(s.failed == 0 and s.built == 1 for s in summaries)

    # Idempotency: re-running skips cleanly with built=0, skipped=1.
    rerun = pipe.run_stages(["bars", "baselines", "candidates", "features"], [target_day])
    assert all(s.built == 0 and s.skipped == 1 and s.failed == 0 for s in rerun)

    # Inspect candidates Parquet.
    cand_path = pipe.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        rows = con.sql(
            f"SELECT * FROM read_parquet('{cand_path}') ORDER BY composite_figi, signal_ts_ns"
        ).fetchall()
        cols = [
            d[0]
            for d in con.execute(f"SELECT * FROM read_parquet('{cand_path}') LIMIT 0").description
        ]
    finally:
        con.close()

    assert len(rows) == 2  # Exactly 1 collapsed high touch for AAPL + 1 gap touch for MSFT!
    by_figi = {
        dict(zip(cols, r, strict=True))["composite_figi"]: dict(zip(cols, r, strict=True))
        for r in rows
    }

    a = by_figi["BBG_AAPL"]
    assert a["sec_since_open"] == 200
    assert a["level_side"] == "high"
    assert a["approach_side"] == "from_below"
    assert a["levels_touched"] == ["1td_high", "5td_high"]
    assert a["max_window_td"] == 5
    assert a["level_count_touched"] == 2
    assert a["primary_level_price"] == pytest.approx(105.0)
    # Dense clock-second RANGE check (never row-count!):
    assert a["vol_10s"] == 5000
    assert a["vol_60s"] == 5000
    assert a["vol_300s"] == 5550
    assert a["cum_vol"] == 5550
    assert a["iso_vol_frac_60s"] == pytest.approx(1.0)
    # Volume burst z-scores must be strongly positive!
    assert a["vol_z_10s_5td"] is not None and a["vol_z_10s_5td"] > 2.0
    assert a["local_burst_10s_vs_300s_z"] is not None and a["local_burst_10s_vs_300s_z"] > 2.0
    assert a["has_later_corrected_trade"] is False

    m = by_figi["BBG_MSFT"]
    assert m["sec_since_open"] == 1
    assert m["approach_side"] == "gapped_beyond"
    assert m["levels_touched"] == ["1td_high", "5td_high"]
    assert m["has_later_corrected_trade"] is True

    # Inspect Stage 2 NBBO features: strictly causal (joined sec=200, NEVER future sec=201!).
    nbbo_path = pipe.signals_storage.uri_for(nbbo_features_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        nb_rows = con.sql(
            f"SELECT composite_figi, signal_ts_ns, quote_bucket_end_ts, bid_price, ask_price, "
            f"mid_price, bid_ask_imbalance FROM read_parquet('{nbbo_path}') "
            f"ORDER BY composite_figi"
        ).fetchall()
    finally:
        con.close()
    assert len(nb_rows) == 2
    a_nb = nb_rows[0]
    assert a_nb[0] == "BBG_AAPL"
    assert a_nb[2] == a_nb[1]  # Exact causal sec=200 quote, NOT sec=201!
    assert a_nb[3] == pytest.approx(105.40)
    assert a_nb[4] == pytest.approx(105.60)
    assert a_nb[5] == pytest.approx(105.50)
    assert a_nb[6] == pytest.approx((400 - 100) / 500)

    # Cross-table QA validator passes with zero issues.
    report = validate_derived_dates(
        [target_day],
        config=config,
        derived_storage=pipe.derived_storage,
        signals_storage=pipe.signals_storage,
    )
    assert report.ok, f"Unexpected validation issues: {report.issues}"

    # CLI smoke checks: status & validate exit 0.
    assert cli_main(["--storage-uri", str(tmp_path), "status"]) == 0
    assert (
        cli_main(
            ["--storage-uri", str(tmp_path), "validate", "--dates", target_day.isoformat()]
        )
        == 0
    )


def test_sharding_and_cooldown_retouch_with_from_above_pullback(tmp_path: Path) -> None:
    _seed_refdata(tmp_path / "refdata")
    massive = LocalStorage(tmp_path / "massive")

    target_day = dt.date(2025, 1, 10)
    prior5 = prior_trading_days(target_day, 5, exclude_early_close=False)
    for idx, d in enumerate(prior5):
        t0 = session_info(d).rth_open_ts_ns
        _write_trades(
            massive,
            d,
            [
                ("AAPL", t0 + 9 * NS_PER_SECOND + 100, 1, f"al_{idx}", 0, 95.0, 100, ""),
                ("AAPL", t0 + 19 * NS_PER_SECOND + 100, 2, f"ah_{idx}", 0, 100.0, 100, ""),
            ],
        )

    # Target day:
    # - sec=1: gaps ABOVE 100.0 at 102.0 -> touch_rank=1, approach_side='gapped_beyond'
    # - sec=10..80: stays >= 102.0 (>= 200 bps away for 70s >= 60s cooldown) -> re-arms!
    # - sec=90: pulls back down to 100.0 from above -> touch_rank=2, approach_side='from_above'!
    t0 = session_info(target_day).rth_open_ts_ns
    _write_trades(
        massive,
        target_day,
        [
            ("AAPL", t0 + 100, 1, "t1", 0, 102.0, 100, ""),
            ("AAPL", t0 + 9 * NS_PER_SECOND + 100, 2, "t2", 0, 102.0, 100, ""),
            ("AAPL", t0 + 79 * NS_PER_SECOND + 100, 3, "t3", 0, 102.0, 100, ""),
            ("AAPL", t0 + 89 * NS_PER_SECOND + 100, 4, "t4", 0, 100.0, 200, ""),
        ],
    )

    from dataclasses import replace

    from candidate_pipeline.config import CandidatesConfig

    config = PipelineConfig(
        storage=StorageConfig(root_uri=str(tmp_path)),
        candidates=replace(
            CandidatesConfig(),
            retouch_mode="cooldown",
            retouch_excursion_bps=25.0,
            retouch_cooldown_s=60,
        ),
    )
    pipe = CandidatePipeline(config)

    # Modulo sharding across 2 shards builds all 6 bar dates with zero overlap.
    all_bar_dates = [*prior5, target_day]
    s0 = pipe.run_stage("trades_1s", all_bar_dates, shard_index=0, shard_count=2)
    s1 = pipe.run_stage("trades_1s", all_bar_dates, shard_index=1, shard_count=2)
    assert s0.failed == 0 and s1.failed == 0
    assert s0.built == 3 and s1.built == 3

    summaries = pipe.run_stages(["baselines", "candidates"], [target_day])
    assert all(s.failed == 0 and s.built == 1 for s in summaries)

    cand_path = pipe.signals_storage.uri_for(level_touches_rel_path(target_day, version=1))
    con = duckdb.connect(":memory:")
    try:
        rows = con.sql(
            f"SELECT sec_since_open, level_side, approach_side, touch_rank, "
            f"is_first_touch_max_window "
            f"FROM read_parquet('{cand_path}') ORDER BY sec_since_open"
        ).fetchall()
    finally:
        con.close()

    assert rows == [
        (1, "high", "gapped_beyond", 1, True),
        (90, "high", "from_above", 2, False),
    ]
