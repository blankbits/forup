"""Tests for `forup_lake` catalog, paths, storage, DuckDB utils, manifest, refdata & mini-lake."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from forup_lake.catalog import (
    get_dataset,
    list_datasets,
    load_catalog,
    render_markdown_catalog,
    validate_parquet_columns,
    validate_parquet_schema,
)
from forup_lake.duckdb_utils import (
    bulk_insert_unnest,
    configure_duckdb,
    parquet_copy_options,
    quote_sql_str,
)
from forup_lake.manifest import StageManifest, StageReceipt, hash_input_fingerprints
from forup_lake.paths import (
    ew_benchmark_rel_path,
    level_touches_rel_path,
    nbbo_features_rel_path,
    normalize_lake_root_uri,
    resolve_lake_uris,
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import LocalStorage, verify_local_parquet
from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake


def test_catalog_loads_and_renders_markdown() -> None:
    specs = load_catalog()
    assert len(specs) >= 15
    assert get_dataset("derived.bars.trades_1s").schema_version == 3
    lt = get_dataset("signals.level_touches")
    assert lt.domain_prefix == "signals"
    assert lt.schema_version == 2
    assert lt.path_version == 1
    assert lt.effective_path_version == 1
    assert get_dataset("signals.features.level_touches_nbbo").domain_prefix == "signals"
    exp_ids = {s.id for s in list_datasets(tier="experiments")}
    assert len(exp_ids) == 6
    assert {
        "experiments.run_trades",
        "experiments.run_daily_returns",
        "experiments.run_cv_paths",
    }.issubset(exp_ids)
    assert all(s.domain_prefix == "experiments" for s in list_datasets(tier="experiments"))
    md = render_markdown_catalog()
    assert "# `forup` Data Catalog" in md
    assert "v=1 (schema v2)" in md
    assert "signals/level_touches/v={version}/" in md
    assert "signals/features/level_touches_nbbo/v={version}/" in md
    assert "experiments/_ledger/runs/{year}/{month}/{run_id}.json" in md
    assert "massive/bronze/reference/splits.json" in md


def test_resolve_lake_uris_rejects_subfolder_root(monkeypatch: pytest.MonkeyPatch) -> None:
    from forup_lake.config import LakeStorageConfig

    for var in (
        "FORUP_STORAGE_URI",
        "FORUP_MASSIVE_URI",
        "FORUP_REFDATA_URI",
        "FORUP_DERIVED_URI",
        "FORUP_SIGNALS_URI",
        "FORUP_EXPERIMENTS_URI",
    ):
        monkeypatch.delenv(var, raising=False)

    uris = resolve_lake_uris("gs://blankbits-forup-market-data/")
    assert uris.root_uri == "gs://blankbits-forup-market-data"
    assert uris.massive_uri == "gs://blankbits-forup-market-data/massive"
    assert uris.refdata_uri == "gs://blankbits-forup-market-data/refdata"
    assert uris.derived_uri == "gs://blankbits-forup-market-data/derived"
    assert uris.signals_uri == "gs://blankbits-forup-market-data/signals"
    assert uris.experiments_uri == "gs://blankbits-forup-market-data/experiments"

    cfg = LakeStorageConfig(root_uri="gs://blankbits-forup-market-data")
    assert cfg.resolved_massive_uri() == "gs://blankbits-forup-market-data/massive"
    assert cfg.resolved_refdata_uri() == "gs://blankbits-forup-market-data/refdata"
    assert cfg.resolved_derived_uri() == "gs://blankbits-forup-market-data/derived"
    assert cfg.resolved_signals_uri() == "gs://blankbits-forup-market-data/signals"
    assert cfg.resolved_experiments_uri() == "gs://blankbits-forup-market-data/experiments"

    for bad in (
        "gs://blankbits-forup-market-data/massive",
        "gs://blankbits-forup-market-data/refdata/",
        "./data/derived",
        "gs://blankbits-forup-market-data/signals",
        "./data/experiments/",
    ):
        with pytest.raises(ValueError, match="lake root"):
            normalize_lake_root_uri(bad)


def test_canonical_derived_paths() -> None:
    from forup_lake.paths import (
        dataset_rel_path,
        ledger_lockbox_rel_path,
        ledger_run_rel_path,
        run_artifact_rel_path,
    )

    day = dt.date(2024, 6, 14)
    suf = "year=2024/month=06/date=2024-06-14/data.parquet"
    assert trades_1s_rel_path(day) == f"bars/trades_1s/v=3/{suf}"
    assert rth_daily_summary_rel_path(day) == f"rollups/rth_daily_summary/v=1/{suf}"
    assert tod_10s_daily_rel_path(day) == f"rollups/tod_10s_daily/v=1/{suf}"
    assert ew_benchmark_rel_path(day) == f"benchmarks/ew_sp500_1s/v=1/{suf}"
    assert session_levels_rel_path(day) == f"baselines/session_levels/v=1/{suf}"
    assert level_touches_rel_path(day) == f"level_touches/v=1/{suf}"
    assert dataset_rel_path("signals.level_touches", day) == f"level_touches/v=1/{suf}"
    assert (
        dataset_rel_path("signals.level_touches", day, lake_relative=True)
        == f"signals/level_touches/v=1/{suf}"
    )
    assert nbbo_features_rel_path(day) == f"features/level_touches_nbbo/v=1/{suf}"
    assert (
        ledger_run_rel_path("run-1", "2024-06-14T12:00:00+00:00")
        == "_ledger/runs/2024/06/run-1.json"
    )
    assert ledger_lockbox_rel_path("run-1") == "_ledger/lockbox_2025/run-1.json"
    assert run_artifact_rel_path("run-1", "report.json") == "runs/run-1/report.json"


def test_local_storage_and_exclusive_write(tmp_path: Path) -> None:
    st = LocalStorage(tmp_path)
    st.write_text("a/b.txt", "hello")
    assert st.read_text("a/b.txt") == "hello"
    assert st.list_files("a/") == ["a/b.txt"]

    st.copy_file("a/b.txt", "c/d.txt")
    assert st.read_text("c/d.txt") == "hello"

    st.write_text_exclusive("immut.json", "{}")
    with pytest.raises(FileExistsError):
        st.write_text_exclusive("immut.json", "{}")

    assert st.delete_file("a/b.txt") is True
    assert st.delete_prefix("c/") == 1


def test_duckdb_utils_and_mini_lake_matches_catalog(tmp_path: Path) -> None:
    from forup_lake.paths import refdata_memberships_rel_path, refdata_splits_rel_path

    assert quote_sql_str("O'Brien") == "'O''Brien'"
    con = duckdb.connect(database=":memory:")
    try:
        configure_duckdb(con, threads=1, memory_limit="256MB", temp_dir=tmp_path / "duck")
        con.execute("CREATE TEMP TABLE t (a INT, b VARCHAR)")
        bulk_insert_unnest(con, "t", ("INT", "VARCHAR"), [(1, "x"), (2, "y")])
        assert con.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 2
        assert "COMPRESSION ZSTD" in parquet_copy_options()
    finally:
        con.close()

    lake = build_mini_lake(tmp_path / "lake")
    day = MINI_LAKE_DATES[-1]
    assert day.year == 2024
    ref_dir = lake / "refdata"
    der = lake / "derived"
    sig = lake / "signals"
    checks = [
        (ref_dir / refdata_memberships_rel_path(), "refdata.silver.universe_memberships"),
        (ref_dir / refdata_splits_rel_path(), "refdata.silver.splits"),
        (der / trades_1s_rel_path(day), "derived.bars.trades_1s"),
        (der / rth_daily_summary_rel_path(day), "derived.rollups.rth_daily_summary"),
        (der / tod_10s_daily_rel_path(day), "derived.rollups.tod_10s_daily"),
        (der / ew_benchmark_rel_path(day), "derived.benchmarks.ew_sp500_1s"),
        (der / session_levels_rel_path(day), "derived.baselines.session_levels"),
        (sig / level_touches_rel_path(day), "signals.level_touches"),
        (sig / nbbo_features_rel_path(day), "signals.features.level_touches_nbbo"),
    ]
    for path, ds_id in checks:
        ok, reason = verify_local_parquet(path)
        assert ok, f"{ds_id}: {reason}"
        missing = validate_parquet_columns(path, ds_id)
        assert missing == [], f"{ds_id} missing columns: {missing}"
        schema_errs = validate_parquet_schema(path, ds_id)
        assert schema_errs == [], f"{ds_id} schema mismatches: {schema_errs}"

    # Verify validate_parquet_schema catches both missing columns and type mismatches.
    bad_pq = tmp_path / "bad_splits.parquet"
    con_bad = duckdb.connect(database=":memory:")
    try:
        con_bad.execute(
            "CREATE TABLE t (composite_figi VARCHAR, ticker VARCHAR, "
            "execution_date DATE, price_factor VARCHAR)"
        )
        con_bad.execute(f"COPY t TO {quote_sql_str(str(bad_pq))} (FORMAT PARQUET)")
    finally:
        con_bad.close()
    bad_errs = validate_parquet_schema(bad_pq, "refdata.silver.splits")
    assert any("price_factor" in e and "DOUBLE" in e and "VARCHAR" in e for e in bad_errs)
    assert any("missing column 'volume_factor'" in e for e in bad_errs)

    # Verify validate_parquet_schema rejects undeclared extra columns unless allow_extra=True.
    extra_pq = tmp_path / "extra_tod.parquet"
    con_extra = duckdb.connect(database=":memory:")
    try:
        con_extra.execute(
            "CREATE TABLE t (trading_date DATE, composite_figi VARCHAR, "
            "bin_idx SMALLINT, settled_volume BIGINT, bonus_col DOUBLE)"
        )
        con_extra.execute(f"COPY t TO {quote_sql_str(str(extra_pq))} (FORMAT PARQUET)")
    finally:
        con_extra.close()
    extra_errs = validate_parquet_schema(extra_pq, "derived.rollups.tod_10s_daily")
    assert any("undeclared column 'bonus_col'" in e for e in extra_errs)
    assert (
        validate_parquet_schema(
            extra_pq, "derived.rollups.tod_10s_daily", allow_extra=True
        )
        == []
    )

    ref = RefdataSnapshot.load(LocalStorage(ref_dir))
    assert len(ref.active_members(day)) == 3

    manifest = StageManifest.load("trades_1s", LocalStorage(der))
    fp_hash = hash_input_fingerprints({"a": "1"})
    receipt = StageReceipt(
        stage="trades_1s",
        trading_date=day.isoformat(),
        schema_version=3,
        config_hash="cfg",
        inputs_hash=fp_hash,
        input_fingerprints={"a": "1"},
        output_uri=str(der / trades_1s_rel_path(day)),
        output_size_bytes=(der / trades_1s_rel_path(day)).stat().st_size,
        row_count=12,
        distinct_instruments=3,
        built_at_utc="2024-06-14T20:00:00+00:00",
    )
    manifest.save_receipt(receipt)
    reloaded = StageManifest.load("trades_1s", LocalStorage(der))
    should_build, reason = reloaded.check_existing(
        day,
        schema_version=3,
        config_hash="cfg",
        inputs_hash=fp_hash,
        output_rel_path=trades_1s_rel_path(day),
    )
    assert should_build is False and reason == "up_to_date"


def test_stage_local_input_gcs_avoids_data_parquet_collision(tmp_path: Path) -> None:
    from forup_lake.storage import stage_local_input

    class _FakeGCS:
        root_uri = "gs://test-bucket/derived"

        def __init__(self) -> None:
            self.payloads = {
                "bars/trades_1s/v=3/year=2024/month=06/date=2024-06-14/data.parquet": b"bars",
                "baselines/session_levels/v=1/year=2024/month=06/date=2024-06-14/data.parquet": (
                    b"levels"
                ),
            }

        def uri_for(self, relative_path: str) -> str:
            return f"{self.root_uri}/{relative_path}"

        def download_file(self, relative_path: str, local_path: Path) -> Path:
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_path.write_bytes(self.payloads[relative_path])
            return local_path

    fake = _FakeGCS()
    bars_p = stage_local_input(
        fake,  # type: ignore[arg-type]
        "bars/trades_1s/v=3/year=2024/month=06/date=2024-06-14/data.parquet",
        tmp_path,
    )
    levels_p = stage_local_input(
        fake,  # type: ignore[arg-type]
        "baselines/session_levels/v=1/year=2024/month=06/date=2024-06-14/data.parquet",
        tmp_path,
    )
    assert bars_p != levels_p
    assert bars_p.read_bytes() == b"bars"
    assert levels_p.read_bytes() == b"levels"


def test_parquet_config_v2_and_copy_options() -> None:
    from forup_lake.config import ParquetConfig
    from forup_lake.duckdb_utils import parquet_copy_options_from_config

    cfg = ParquetConfig()
    assert cfg.parquet_version == "V2"
    opts = parquet_copy_options_from_config(cfg)
    assert "PARQUET_VERSION V2" in opts


def test_bars_scope_members_excludes_warmup_rename_for_active_figi() -> None:
    from forup_lake.refdata import MembershipInterval

    day = dt.date(2024, 2, 20)
    rename_day = dt.date(2024, 3, 1)
    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "PEAK", dt.date(2020, 1, 1), rename_day, "BBG000BKYDP9"),
            MembershipInterval("SP500", "DOC", rename_day, None, "BBG000BKYDP9"),
            MembershipInterval("SP500", "NEWC", rename_day, None, "BBG_NEW_CO"),
        ],
        splits=[],
        memberships_sha256="m",
        splits_sha256="s",
    )
    scoped = ref.bars_scope_members(
        day,
        warmup_td=60,
        future_days_fn=lambda d, n: [d + dt.timedelta(days=i) for i in range(1, n + 1)],
    )
    # Renamed ticker DOC shares active FIGI BBG000BKYDP9 -> excluded on 2024-02-20;
    # genuinely new constituent BBG_NEW_CO -> included for warm-up.
    assert scoped == [("BBG_NEW_CO", "NEWC"), ("BBG000BKYDP9", "PEAK")]


def test_refdata_snapshot_excludes_out_of_scope_splits(tmp_path: Path) -> None:
    ref_dir = tmp_path / "refdata"
    silver = ref_dir / "silver"
    silver.mkdir(parents=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE m AS
            SELECT
                'SP500'::VARCHAR AS universe_id,
                'AAPL'::VARCHAR AS ticker,
                DATE '2020-01-01' AS valid_from,
                NULL::DATE AS valid_to,
                'BBG_AAPL'::VARCHAR AS composite_figi,
                '0000320193'::VARCHAR AS cik
            UNION ALL
            SELECT
                'SP500', 'NOFG', DATE '2020-01-01', NULL::DATE,
                NULL::VARCHAR, '0000999999'
            """
        )
        con.execute(
            f"COPY m TO {quote_sql_str(str(silver / 'universe_memberships.parquet'))} "
            "(FORMAT PARQUET)"
        )
        con.execute(
            """
            CREATE TABLE s AS
            SELECT 's_in'::VARCHAR AS split_id, 'BBG_AAPL'::VARCHAR AS composite_figi,
                   'AAPL'::VARCHAR AS ticker, DATE '2024-06-10' AS execution_date,
                   0.5::DOUBLE AS price_factor, 2.0::DOUBLE AS volume_factor,
                   'verified'::VARCHAR AS validation_status
            UNION ALL
            SELECT 's_small', 'BBG_AAPL', 'AAPL', DATE '2024-05-10',
                   0.99, 1.01, 'verified_small_ratio'
            UNION ALL
            SELECT 's_unv', 'BBG_AAPL', 'AAPL', DATE '2024-04-10',
                   0.5, 2.0, 'unverified_no_bars'
            UNION ALL
            SELECT 's_mis', 'BBG_AAPL', 'AAPL', DATE '2024-03-10',
                   0.5, 2.0, 'mismatch'
            UNION ALL
            SELECT 's_out', 'BBG_AAPL', 'AAPL', DATE '2021-10-04',
                   0.5, 2.0, 'out_of_scope'
            """
        )
        con.execute(
            f"COPY s TO {quote_sql_str(str(silver / 'splits.parquet'))} (FORMAT PARQUET)"
        )
    finally:
        con.close()

    snap = RefdataSnapshot.load(LocalStorage(ref_dir))
    assert [sp.split_id for sp in snap.splits] == ["s_unv", "s_small", "s_in"]
    assert snap.fallback_key_count == 1


def test_stage_local_input_reuse_cached(tmp_path: Path) -> None:
    from forup_lake.storage import stage_local_input

    class _CountingGCS:
        root_uri = "gs://test-bucket/derived"

        def __init__(self) -> None:
            self.calls = 0

        def uri_for(self, relative_path: str) -> str:
            return f"{self.root_uri}/{relative_path}"

        def download_file(self, relative_path: str, local_path: Path) -> Path:
            self.calls += 1
            local_path.parent.mkdir(parents=True, exist_ok=True)
            con = duckdb.connect(":memory:")
            try:
                con.execute("CREATE TABLE x AS SELECT 1 AS v")
                con.execute(f"COPY x TO {quote_sql_str(str(local_path))} (FORMAT PARQUET)")
            finally:
                con.close()
            return local_path

    gcs = _CountingGCS()
    rel = "bars/trades_1s/v=3/year=2024/month=06/date=2024-06-14/data.parquet"
    p1 = stage_local_input(gcs, rel, tmp_path / "cache", reuse_cached=True)  # type: ignore[arg-type]
    p2 = stage_local_input(gcs, rel, tmp_path / "cache", reuse_cached=True)  # type: ignore[arg-type]
    assert p1 == p2
    assert gcs.calls == 1


def test_discover_prior_date_inputs_strict_td_window(tmp_path: Path) -> None:
    from forup_lake.calendar import prior_trading_days, session_info
    from forup_lake.storage import discover_prior_date_inputs

    # 2024-07-05 has 2024-07-03 (early close) inside its prior 60td span.
    target = dt.date(2024, 7, 5)
    der = LocalStorage(tmp_path / "der")
    prior62 = prior_trading_days(target, 62, exclude_early_close=False)
    for d in prior62:
        rel_d = trades_1s_rel_path(d)
        dst = Path(der.uri_for(rel_d))
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(b"pq")

    disc = discover_prior_date_inputs(target, 60, der, exclude_early_close=False)
    disc_days = [d for d, *_ in disc]
    expected_60 = prior_trading_days(target, 60, exclude_early_close=False)
    assert disc_days == expected_60
    assert len(disc_days) == 60
    assert prior62[0] not in disc_days
    assert prior62[1] not in disc_days
    assert dt.date(2024, 7, 3) in disc_days
    assert sum(1 for d in disc_days if not session_info(d).is_early_close) == 59


def test_min_effective_days_policy() -> None:
    from forup_lake.calendar import min_effective_days

    assert min_effective_days(1) == 1
    assert min_effective_days(5) == 4
    assert min_effective_days(20) == 18
    assert min_effective_days(60) == 54


def test_bars_scope_members_rename_and_reuse_guards() -> None:
    from forup_lake.calendar import future_trading_days
    from forup_lake.refdata import MembershipInterval, RefdataSnapshot

    day = dt.date(2024, 6, 3)

    # Duplicate active ticker on trading_date must fail fast.
    dup_ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "AAA", dt.date(2020, 1, 1), None, "F_ONE"),
            MembershipInterval("SP500", "AAA", dt.date(2020, 1, 1), None, "F_TWO"),
        ],
        splits=[],
        memberships_sha256="m",
        splits_sha256="s",
    )
    with pytest.raises(ValueError, match="Duplicate active ticker"):
        dup_ref.bars_scope_members(day, warmup_td=60, future_days_fn=future_trading_days)

    # Future rename for active FIGI and ticker reused by another FIGI must be skipped.
    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "OLD", dt.date(2020, 1, 1), dt.date(2024, 6, 10), "F_REN"),
            MembershipInterval("SP500", "NEW", dt.date(2024, 6, 10), None, "F_REN"),
            MembershipInterval("SP500", "DEL", dt.date(2020, 1, 1), dt.date(2024, 6, 7), "F_DEL"),
            MembershipInterval("SP500", "DEL", dt.date(2024, 6, 12), None, "F_NEW"),
            MembershipInterval("SP500", "MID", dt.date(2024, 6, 5), dt.date(2024, 6, 8), "F_MID"),
            MembershipInterval("SP500", "MID", dt.date(2024, 6, 12), None, "F_NEW2"),
            MembershipInterval("SP500", "ADD", dt.date(2024, 6, 12), None, "F_ADD"),
            MembershipInterval("SP500", "ADD2", dt.date(2024, 6, 20), None, "F_ADD"),
        ],
        splits=[],
        memberships_sha256="m",
        splits_sha256="s",
    )
    scoped = ref.bars_scope_members(day, warmup_td=60, future_days_fn=future_trading_days)
    scoped_set = set(scoped)
    assert ("F_REN", "OLD") in scoped_set
    assert ("F_REN", "NEW") not in scoped_set
    assert ("F_DEL", "DEL") in scoped_set
    assert ("F_NEW", "DEL") not in scoped_set
    assert ("F_MID", "MID") in scoped_set
    assert ("F_NEW2", "MID") not in scoped_set
    assert ("F_ADD", "ADD") in scoped_set
    assert ("F_ADD", "ADD2") not in scoped_set


def test_local_storage_resolve_rejects_traversal(tmp_path: Path) -> None:
    root = tmp_path / "lake"
    root.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("nope", encoding="utf-8")

    storage = LocalStorage(root)
    with pytest.raises(ValueError, match="escapes storage root"):
        storage.read_text("../secret.txt")

    link = root / "escape.txt"
    link.symlink_to(outside)
    with pytest.raises(ValueError, match="escapes storage root"):
        storage.read_text("escape.txt")


def test_gcs_verify_parquet_file_returns_io_error() -> None:
    from unittest.mock import MagicMock

    from forup_lake.storage import GCSStorage

    gcs = object.__new__(GCSStorage)
    gcs.bucket_name = "test-bucket"
    gcs.prefix = "massive"
    gcs._prefix = "massive"
    blob = MagicMock()
    blob.size = 123
    blob.download_as_bytes.side_effect = OSError("transient network error")
    bucket = MagicMock()
    bucket.get_blob.return_value = blob
    gcs._bucket = bucket

    ok, reason = gcs.verify_parquet_file("silver/x/data.parquet", expected_size=123)
    assert ok is False
    assert reason == "io_error"


def test_active_members_prefers_newest_valid_from() -> None:
    from forup_lake.refdata import MembershipInterval, RefdataSnapshot

    snap = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "OLD", dt.date(2020, 1, 1), None, "BBG_SAME"),
            MembershipInterval("SP500", "NEW", dt.date(2023, 6, 1), None, "BBG_SAME"),
        ],
        splits=[],
        memberships_sha256="msha",
        splits_sha256="ssha",
    )
    assert snap.active_members(dt.date(2024, 6, 14)) == [("BBG_SAME", "NEW")]


def test_settled_bar_exprs_and_slice_contiguous_shard(tmp_path: Path) -> None:
    from forup_lake.duckdb_utils import settled_bar_exprs, slice_contiguous_shard

    assert slice_contiguous_shard([0, 1, 2, 3, 4], 0, 2) == [0, 1, 2]
    assert slice_contiguous_shard([0, 1, 2, 3, 4], 1, 2) == [3, 4]
    assert slice_contiguous_shard([0, 1], 2, 3) == []

    p_no_ov = tmp_path / "no_ov.parquet"
    p_with_ov = tmp_path / "with_ov.parquet"
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT
                    100.0::DOUBLE AS high,
                    90.0::DOUBLE AS low,
                    95.0::DOUBLE AS close,
                    1000::BIGINT AS volume,
                    95000.0::DOUBLE AS dollar_volume,
                    TRUE AS has_later_corrected_trade,
                    NULL::DOUBLE AS settled_high_override,
                    NULL::DOUBLE AS settled_low_override,
                    NULL::DOUBLE AS settled_close_override,
                    500::BIGINT AS settled_volume_override
            ) TO {quote_sql_str(str(p_no_ov))} (FORMAT PARQUET)
            """
        )
        no_ov_sql = quote_sql_str(str(p_no_ov))
        _sh, _sl, _sc, _sv, sdv_no_ov = settled_bar_exprs(con, no_ov_sql, table_alias="b")
        row = con.execute(
            f"SELECT {sdv_no_ov} FROM read_parquet({no_ov_sql}) b"
        ).fetchone()
        assert row == (pytest.approx(47500.0),)

        con.execute(
            f"""
            COPY (
                SELECT
                    250.0::DOUBLE AS high,
                    90.0::DOUBLE AS low,
                    95.0::DOUBLE AS close,
                    600::BIGINT AS volume,
                    135000.0::DOUBLE AS dollar_volume,
                    TRUE AS has_later_corrected_trade,
                    100.0::DOUBLE AS settled_high_override,
                    NULL::DOUBLE AS settled_low_override,
                    NULL::DOUBLE AS settled_close_override,
                    100::BIGINT AS settled_volume_override,
                    9500.0::DOUBLE AS settled_dollar_volume_override
            ) TO {quote_sql_str(str(p_with_ov))} (FORMAT PARQUET)
            """
        )
        with_ov_sql = quote_sql_str(str(p_with_ov))
        _sh2, _sl2, _sc2, _sv2, sdv_with_ov = settled_bar_exprs(
            con, with_ov_sql, table_alias="b"
        )
        row_ov = con.execute(
            f"SELECT {sdv_with_ov} FROM read_parquet({with_ov_sql}) b"
        ).fetchone()
        assert row_ov == (pytest.approx(9500.0),)
    finally:
        con.close()


def test_stage_local_input_reuse_cached_checks_expected_size(tmp_path: Path) -> None:
    from forup_lake.storage import _download_to_target, _is_usable_cached_file

    class _FakeGCS:
        def __init__(self, payload: bytes) -> None:
            self.payload = payload
            self.downloads = 0
            self.root_uri = "gs://fake-bucket"

        def download_file(self, _rel: str, dest: Path) -> Path:
            self.downloads += 1
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(self.payload)
            return dest

    target = tmp_path / "cached.bin"
    target.write_bytes(b"12345")
    assert _is_usable_cached_file(target, expected_size=5) is True
    assert _is_usable_cached_file(target, expected_size=6) is False

    fake = _FakeGCS(b"123456")
    out = _download_to_target(
        fake,  # type: ignore[arg-type]
        "foo/bar.bin",
        target,
        reuse_cached=True,
        expected_size=6,
    )
    assert out == target
    assert fake.downloads == 1
    assert target.read_bytes() == b"123456"

    # Second call with matching expected_size must reuse cache without re-downloading.
    _download_to_target(
        fake,  # type: ignore[arg-type]
        "foo/bar.bin",
        target,
        reuse_cached=True,
        expected_size=6,
    )
    assert fake.downloads == 1


def test_calendar_prior_and_future_clamp_to_xnys_bounds() -> None:
    from forup_lake.calendar import _xnys, future_trading_days, prior_trading_days

    cal = _xnys()
    first_day = cal.first_session.date()
    last_day = cal.last_session.date()

    # Near upper bound: must not raise DateOutOfBounds.
    fut = future_trading_days(last_day - dt.timedelta(days=5), 60)
    assert all(last_day - dt.timedelta(days=5) < d <= last_day for d in fut)
    assert future_trading_days(last_day, 10) == []

    # Near lower bound: must not raise DateOutOfBounds.
    prv = prior_trading_days(first_day + dt.timedelta(days=5), 60)
    assert all(first_day <= d < first_day + dt.timedelta(days=5) for d in prv)
    assert prior_trading_days(first_day, 10) == []


def test_bars_scope_members_picks_earliest_warmup_interval_chronologically() -> None:
    from forup_lake.calendar import future_trading_days
    from forup_lake.refdata import MembershipInterval, RefdataSnapshot

    # Deliberately store intervals alphabetically (AAA before ZZZ) even though
    # ZZZ is valid earlier than AAA.
    ref = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval(
                universe_id="SP500",
                composite_figi="BBG_INCOMING",
                ticker="AAA",
                valid_from=dt.date(2024, 6, 20),
                valid_to=None,
            ),
            MembershipInterval(
                universe_id="SP500",
                composite_figi="BBG_BASE",
                ticker="MSFT",
                valid_from=dt.date(2020, 1, 1),
                valid_to=None,
            ),
            MembershipInterval(
                universe_id="SP500",
                composite_figi="BBG_INCOMING",
                ticker="ZZZ",
                valid_from=dt.date(2024, 6, 10),
                valid_to=dt.date(2024, 6, 20),
            ),
        ],
        splits=[],
        memberships_sha256="sha",
        splits_sha256="sha",
    )
    scoped = ref.bars_scope_members(
        dt.date(2024, 6, 3), warmup_td=60, future_days_fn=future_trading_days
    )
    assert ("BBG_INCOMING", "ZZZ") in scoped
    assert ("BBG_INCOMING", "AAA") not in scoped


def test_gcs_prefix_boundaries_and_delete_not_found() -> None:
    import sys
    import types

    from forup_lake.storage import GCSStorage

    class _FakeNotFound(Exception):
        pass

    fake_exc_mod = types.ModuleType("google.api_core.exceptions")
    fake_exc_mod.NotFound = _FakeNotFound  # type: ignore[attr-defined]
    fake_core_mod = types.ModuleType("google.api_core")
    fake_core_mod.exceptions = fake_exc_mod  # type: ignore[attr-defined]
    orig_core = sys.modules.get("google.api_core")
    orig_exc = sys.modules.get("google.api_core.exceptions")
    sys.modules["google.api_core"] = fake_core_mod
    sys.modules["google.api_core.exceptions"] = fake_exc_mod

    class _FakeBlob:
        def __init__(self, name: str, size: int = 10, missing: bool = False) -> None:
            self.name = name
            self.size = size
            self.metadata = {"k": name}
            self._missing = missing
            self.deleted = False

        def delete(self) -> None:
            if self._missing:
                raise _FakeNotFound(self.name)
            self.deleted = True

    class _FakeBucket:
        def __init__(self, blobs: list[_FakeBlob]) -> None:
            self._blobs = blobs

        def list_blobs(self, prefix: str = "") -> list[_FakeBlob]:
            return [b for b in self._blobs if b.name.startswith(prefix)]

    blobs = [
        _FakeBlob("lake/_meta/_runs/run-1/run.json"),
        _FakeBlob("lake/_meta/_runs/run-1/gone.json", missing=True),
        _FakeBlob("lake/_meta/_runs/run-10/run.json"),
    ]
    storage = GCSStorage.__new__(GCSStorage)
    storage._root_uri = "gs://bucket/lake"
    storage._bucket_name = "bucket"
    storage._prefix = "lake"
    storage._bucket = _FakeBucket(blobs)

    try:
        assert storage.list_files("_meta/_runs/run-1") == [
            "_meta/_runs/run-1/gone.json",
            "_meta/_runs/run-1/run.json",
        ]
        assert list(storage.list_metadata("_meta/_runs/run-1").keys()) == [
            "_meta/_runs/run-1/run.json",
            "_meta/_runs/run-1/gone.json",
        ]
        assert storage.delete_prefix("_meta/_runs/run-1") == 1
        assert blobs[0].deleted is True
        assert blobs[2].deleted is False
    finally:
        if orig_core is None:
            sys.modules.pop("google.api_core", None)
        else:
            sys.modules["google.api_core"] = orig_core
        if orig_exc is None:
            sys.modules.pop("google.api_core.exceptions", None)
        else:
            sys.modules["google.api_core.exceptions"] = orig_exc


def test_stage_manifest_save_receipt_does_not_mutate_on_write_error(tmp_path: Path) -> None:
    from forup_lake.manifest import StageManifest, StageReceipt
    from forup_lake.storage import LocalStorage

    class _FailingStorage(LocalStorage):
        def write_text(
            self,
            relative_path: str,
            content: str,
            *,
            content_type: str = "application/json",
            metadata: dict[str, str] | None = None,
        ) -> str:
            raise OSError("transient write error")

    manifest = StageManifest("bars_1s", _FailingStorage(tmp_path))
    receipt = StageReceipt(
        stage="bars_1s",
        trading_date="2024-01-02",
        schema_version=1,
        config_hash="cfg",
        inputs_hash="inp",
        input_fingerprints={},
        output_uri="file:///tmp/data.parquet",
        output_size_bytes=100,
        row_count=10,
        distinct_instruments=1,
        built_at_utc="2024-01-02T21:00:00Z",
    )
    with pytest.raises(OSError, match="transient write error"):
        manifest.save_receipt(receipt)
    assert "2024-01-02" not in manifest.fingerprints


def test_stage_local_input_raises_on_missing_local_file(tmp_path: Path) -> None:
    from forup_lake.storage import LocalStorage, stage_local_input

    storage = LocalStorage(tmp_path)
    with pytest.raises(FileNotFoundError, match="missing.parquet"):
        stage_local_input(storage, "silver/missing.parquet", tmp_path / "stage")


def test_refdata_dual_class_cik_fallback_preserves_both_tickers(tmp_path: Path) -> None:
    import duckdb

    from forup_lake.refdata import RefdataSnapshot
    from forup_lake.storage import LocalStorage

    ref_root = tmp_path / "refdata"
    mem_path = ref_root / "silver" / "universe_memberships.parquet"
    mem_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE m (
                universe_id VARCHAR, ticker VARCHAR, valid_from DATE, valid_to DATE,
                name VARCHAR, composite_figi VARCHAR, share_class_figi VARCHAR, cik VARCHAR
            );
            INSERT INTO m VALUES
              ('SP500', 'FOX',  DATE '2015-12-29', DATE '2019-03-19',
               '21CF B', NULL, NULL, '0001308161'),
              ('SP500', 'FOXA', DATE '2015-12-29', DATE '2019-03-19',
               '21CF A', NULL, NULL, '0001308161');
            """
        )
        con.execute(f"COPY m TO '{mem_path}' (FORMAT PARQUET)")
    finally:
        con.close()

    snap = RefdataSnapshot.load(LocalStorage(ref_root), universe_id="SP500", require_splits=False)
    active = snap.active_members(dt.date(2016, 1, 4))
    assert sorted(tkr for _k, tkr in active) == ["FOX", "FOXA"]
    assert len({k for k, _tkr in active}) == 2

