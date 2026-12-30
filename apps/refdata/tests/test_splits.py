"""Unit tests for Massive splits Bronze caching, Silver normalization, and validation."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import duckdb
import pytest

from refdata.build import build_refdata
from refdata.client import RefdataClient
from refdata.splits import (
    SPLITS_BRONZE_REL_PATH,
    SPLITS_SILVER_REL_PATH,
    normalize_and_resolve_splits,
    sync_splits,
    validate_splits,
)

SEEDS_ROOT = Path(__file__).resolve().parents[1] / "seeds"


def _write_day_agg(
    massive_root: Path,
    trading_date: dt.date,
    rows: list[tuple[str, float, float]],
) -> None:
    dest = (
        massive_root
        / "silver"
        / "us_stocks_sip"
        / "day_aggs_v1"
        / f"year={trading_date:%Y}"
        / f"month={trading_date:%m}"
        / f"date={trading_date:%Y-%m-%d}"
        / "data.parquet"
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE t (ticker VARCHAR, open DOUBLE, close DOUBLE)")
        con.executemany("INSERT INTO t VALUES (?, ?, ?)", rows)
        con.execute(f"COPY t TO '{dest}' (FORMAT PARQUET)")
    finally:
        con.close()


def test_normalize_resolves_pit_figi_warmup_and_rejects_conflicts() -> None:
    memberships = [
        ("SP500", "NVDA", dt.date(2015, 12, 29), None, "BBG000BBJQV0", None),
        ("SP500", "UA", dt.date(2015, 12, 29), dt.date(2016, 12, 7), "BBG000BXM6V2", None),
        ("SP500", "UA", dt.date(2016, 12, 7), dt.date(2022, 6, 21), "BBG009DTD8H2", None),
        ("SP500", "NEWC", dt.date(2024, 6, 1), None, "BBG000NEW001", None),
    ]
    raw = [
        {
            "id": "nvda-2024",
            "ticker": "NVDA",
            "execution_date": "2024-06-10",
            "split_from": 1,
            "split_to": 10,
            "adjustment_type": "forward_split",
            "historical_adjustment_factor": 0.1,
        },
        # Reused ticker UA resolved strictly by execution_date!
        {
            "id": "ua-class-a",
            "ticker": "UA",
            "execution_date": "2016-04-08",
            "split_from": 1,
            "split_to": 2,
            "adjustment_type": "forward_split",
        },
        # Warm-up split 30 days before NEWC enters SP500.
        {
            "id": "newc-pre",
            "ticker": "NEWC",
            "execution_date": "2024-05-02",
            "split_from": 5,
            "split_to": 1,
            "adjustment_type": "reverse_split",
        },
        # Out-of-universe ticker left unresolved without failing.
        {
            "id": "other-1",
            "ticker": "ZZZZ",
            "execution_date": "2024-05-02",
            "split_from": 1,
            "split_to": 2,
        },
    ]

    records, unresolved = normalize_and_resolve_splits(raw, memberships)
    assert not unresolved
    by_id = {r.split_id: r for r in records}

    assert by_id["nvda-2024"].composite_figi == "BBG000BBJQV0"
    assert by_id["nvda-2024"].price_factor == pytest.approx(0.1)
    assert by_id["nvda-2024"].volume_factor == pytest.approx(10.0)
    assert by_id["nvda-2024"].figi_resolution_source == "universe_memberships"

    assert by_id["ua-class-a"].composite_figi == "BBG000BXM6V2"

    assert by_id["newc-pre"].composite_figi == "BBG000NEW001"
    assert by_id["newc-pre"].price_factor == pytest.approx(5.0)
    assert by_id["newc-pre"].volume_factor == pytest.approx(0.2)
    assert by_id["newc-pre"].figi_resolution_source == "universe_memberships_warmup"

    assert by_id["other-1"].composite_figi is None
    assert by_id["other-1"].validation_status == "out_of_scope"

    # Distinct same-day corporate actions (e.g. dual REIT stock dividends) are both retained,
    # while identical split_id records are deduplicated cleanly.
    compounding = raw + [
        raw[0],  # duplicate split_id -> deduplicated
        {
            "id": "nvda-2024-div",
            "ticker": "NVDA",
            "execution_date": "2024-06-10",
            "split_from": 100,
            "split_to": 102,
            "adjustment_type": "stock_dividend",
        },
    ]
    comp_records, _ = normalize_and_resolve_splits(compounding, memberships)
    assert len(comp_records) == len(records) + 1


def test_sync_splits_from_bronze_and_two_way_day_aggs_validation(tmp_path: Path) -> None:
    refdata_dir = tmp_path / "refdata"
    massive_dir = tmp_path / "massive"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)

    # Seed Bronze JSON with a verified split (NVDA 10:1) and a small stock dividend.
    bronze_path = massive_dir / SPLITS_BRONZE_REL_PATH
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    bronze_payload = {
        "fetched_at_utc": "2026-12-24T00:00:00+00:00",
        "endpoint": "https://api.massive.com/stocks/v1/splits",
        "params": {"limit": 5000, "sort": "execution_date.asc"},
        "page_count": 1,
        "record_count": 2,
        "results": [
            {
                "id": "nvda-10-1",
                "ticker": "NVDA",
                "execution_date": "2024-06-10",
                "split_from": 1,
                "split_to": 10,
                "adjustment_type": "forward_split",
                "historical_adjustment_factor": 0.1,
            },
            {
                "id": "aapl-tiny-div",
                "ticker": "AAPL",
                "execution_date": "2024-06-10",
                "split_from": 100,
                "split_to": 102,
                "adjustment_type": "stock_dividend",
                "historical_adjustment_factor": 0.980392,
            },
        ],
    }
    bronze_path.write_text(json.dumps(bronze_payload), encoding="utf-8")

    # Write unadjusted day_aggs_v1 for 2024-06-07 (prev_td) and 2024-06-10 (execution_date):
    # - NVDA drops ~10x (1200 -> 120.5) => verified
    # - AAPL moves 200 -> 197 => verified_small_ratio
    # - MSFT drops 50% (400 -> 195) with NO split => flagged as unexplained_jump!
    _write_day_agg(
        massive_dir,
        dt.date(2024, 6, 7),
        [("NVDA", 1190.0, 1200.0), ("AAPL", 199.0, 200.0), ("MSFT", 398.0, 400.0)],
    )
    _write_day_agg(
        massive_dir,
        dt.date(2024, 6, 10),
        [("NVDA", 120.5, 121.0), ("AAPL", 197.0, 198.0), ("MSFT", 195.0, 196.0)],
    )

    res = sync_splits(
        storage_uri=refdata_dir,
        massive_uri=massive_dir,
        universe_id="SP500",
        validate_bars=True,
    )
    assert (refdata_dir / SPLITS_SILVER_REL_PATH).is_file()
    assert res.total_records == 2
    assert res.figi_resolved_count == 2
    assert res.validation is not None
    assert res.validation.verified_count == 1
    assert res.validation.verified_small_ratio_count == 1
    assert res.validation.mismatch_count == 0
    assert len(res.validation.unexplained_jumps) == 1
    assert res.validation.unexplained_jumps[0].ticker == "MSFT"

    # RefdataClient client registers `splits` view automatically and exposes splits_relation.
    meta = RefdataClient(refdata_dir)
    manifest = meta.manifest()
    assert manifest["tables"]["splits"] == SPLITS_SILVER_REL_PATH
    assert manifest["splits"]["row_count"] == 2

    con = meta.connect()
    try:
        rows = con.sql(
            "SELECT ticker, price_factor, volume_factor, validation_status "
            "FROM splits ORDER BY ticker"
        ).fetchall()
    finally:
        con.close()
    assert rows[0][0] == "AAPL"
    assert rows[0][3] == "verified_small_ratio"
    assert rows[1][0] == "NVDA"
    assert rows[1][1] == pytest.approx(0.1)
    assert rows[1][2] == pytest.approx(10.0)
    assert rows[1][3] == "verified"

    # Rebuilding universe_memberships preserves splits metadata in manifest.json.
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)
    manifest_after = RefdataClient(refdata_dir).manifest()
    assert manifest_after["tables"]["splits"] == SPLITS_SILVER_REL_PATH
    assert manifest_after["splits"]["row_count"] == 2

    # Standalone validate_splits matches sync_splits validation.
    val_report = validate_splits("SP500", storage_uri=refdata_dir, massive_uri=massive_dir)
    assert val_report.verified_count == 1
    assert val_report.mismatch_count == 0
    assert len(val_report.unexplained_jumps) == 1


def test_validate_splits_catches_off_by_one_date_mismatch(tmp_path: Path) -> None:
    refdata_dir = tmp_path / "refdata"
    massive_dir = tmp_path / "massive"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)

    bronze_path = massive_dir / SPLITS_BRONZE_REL_PATH
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    # Wrong date: recorded on 2024-06-11 when actual jump happened on 2024-06-10.
    bronze_path.write_text(
        json.dumps(
            {
                "results": [
                    {
                        "id": "nvda-off-by-1",
                        "ticker": "NVDA",
                        "execution_date": "2024-06-11",
                        "split_from": 1,
                        "split_to": 10,
                        "adjustment_type": "forward_split",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    _write_day_agg(massive_dir, dt.date(2024, 6, 7), [("NVDA", 1190.0, 1200.0)])
    _write_day_agg(massive_dir, dt.date(2024, 6, 10), [("NVDA", 120.0, 121.0)])
    _write_day_agg(massive_dir, dt.date(2024, 6, 11), [("NVDA", 121.5, 122.0)])

    res = sync_splits(
        storage_uri=refdata_dir,
        massive_uri=massive_dir,
        validate_bars=True,
    )
    assert res.validation is not None
    assert res.validation.mismatch_count == 1
    assert res.validation.mismatches[0].kind == "off_by_one_date"
    assert "2024-06-10" in res.validation.mismatches[0].detail


def test_sync_splits_offline_bronze_tickers_fallback_and_missing_error(tmp_path: Path) -> None:
    refdata_dir = tmp_path / "refdata"
    massive_dir = tmp_path / "massive"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)

    with pytest.raises(FileNotFoundError, match="massive-ingest sync-reference"):
        sync_splits(storage_uri=refdata_dir, massive_uri=massive_dir, validate_bars=False)

    # Verify offline bronze_tickers_index resolves an in-scope symbol lacking membership FIGI.
    memberships = [
        ("SP500", "MYCO", dt.date(2024, 1, 1), None, None, None),
    ]
    raw = [
        {
            "id": "myco-split",
            "ticker": "MYCO",
            "execution_date": "2024-06-10",
            "split_from": 1,
            "split_to": 2,
        }
    ]
    tickers_index = {
        "MYCO": [
            {
                "ticker": "MYCO",
                "name": "MyCo Inc.",
                "composite_figi": "BBG000MYCO01",
                "cik": "0000123456",
                "active": True,
                "list_date": "2020-01-01",
            }
        ]
    }
    records, unresolved = normalize_and_resolve_splits(
        raw,
        memberships,
        bronze_tickers_index=tickers_index,
    )
    assert not unresolved
    assert records[0].composite_figi == "BBG000MYCO01"
    assert records[0].figi_resolution_source == "massive_bronze_tickers"


def test_validate_splits_ignores_preferred_case_and_stale_prev_close(tmp_path: Path) -> None:
    refdata_dir = tmp_path / "refdata"
    massive_dir = tmp_path / "massive"
    build_refdata(seeds_root=SEEDS_ROOT, storage_uri=refdata_dir)

    bronze_path = massive_dir / SPLITS_BRONZE_REL_PATH
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    bronze_path.write_text(
        json.dumps(
            {
                "results": [
                    {
                        "id": "dd-reused-2019",
                        "ticker": "DD",
                        "execution_date": "2019-06-03",
                        "split_from": 3,
                        "split_to": 1,
                        "adjustment_type": "reverse_split",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    # AAP common stock sits smoothly ~148; lowercase AAp preferred share sits ~82.
    _write_day_agg(massive_dir, dt.date(2016, 1, 6), [("AAP", 149.0, 147.2)])
    _write_day_agg(
        massive_dir,
        dt.date(2016, 1, 7),
        [("AAP", 144.8, 148.8), ("AAp", 83.5, 82.3)],
    )
    _write_day_agg(massive_dir, dt.date(2016, 1, 8), [("AAP", 149.0, 145.6)])

    # Stale DD bar from 2017 must NOT be used as prev_close for 2019-06-03 DD.
    _write_day_agg(massive_dir, dt.date(2017, 8, 31), [("DD", 83.0, 83.93)])
    _write_day_agg(massive_dir, dt.date(2019, 6, 3), [("DD", 65.67, 76.1)])

    res = sync_splits(
        storage_uri=refdata_dir,
        massive_uri=massive_dir,
        validate_bars=True,
    )
    assert res.validation is not None
    assert res.validation.mismatch_count == 0
    assert res.validation.unverified_no_bars_count == 1
    assert not any(j.ticker == "AAP" for j in res.validation.unexplained_jumps)


def test_known_non_split_jumps_allowlist_marks_reviewed_events_ok(tmp_path: Path) -> None:
    from forup_lake.storage import LocalStorage

    from refdata.splits import (
        KnownNonSplitJump,
        load_known_non_split_jumps,
        validate_splits_against_day_aggs,
    )

    # Default reviewed allowlist contains all 8 pre-2025 entries and zero 2025+ entries.
    default_entries = load_known_non_split_jumps()
    assert len(default_entries) == 8
    assert all(day.year <= 2024 for (_tkr, day) in default_entries)

    massive_dir = tmp_path / "massive"
    _write_day_agg(
        massive_dir,
        dt.date(2024, 6, 7),
        [("AIV", 100.0, 100.0), ("MSFT", 400.0, 400.0)],
    )
    _write_day_agg(
        massive_dir,
        dt.date(2024, 6, 10),
        [("AIV", 14.0, 14.2), ("MSFT", 200.0, 202.0)],
    )
    memberships = [
        ("SP500", "AIV", dt.date(2015, 1, 1), None, "BBG000DD3510", None),
        ("SP500", "MSFT", dt.date(2015, 1, 1), None, "BBG000BPH459", None),
    ]
    allowlist = {
        ("AIV", dt.date(2024, 6, 10)): KnownNonSplitJump(
            ticker="AIV",
            composite_figi="BBG000DD3510",
            date=dt.date(2024, 6, 10),
            category="spin_off",
            reason="Test spin-off",
            reviewed_date="2026-12-27",
        )
    }
    _updated, report_mixed = validate_splits_against_day_aggs(
        [],
        memberships,
        LocalStorage(massive_dir),
        known_non_split_jumps=allowlist,
    )
    assert report_mixed.ok is False
    assert [f.ticker for f in report_mixed.allowlisted_jumps] == ["AIV"]
    assert report_mixed.allowlisted_jumps[0].kind == "allowlisted_non_split_jump"
    assert [f.ticker for f in report_mixed.unexplained_jumps] == ["MSFT"]

    allowlist[("MSFT", dt.date(2024, 6, 10))] = KnownNonSplitJump(
        ticker="MSFT",
        composite_figi="BBG000BPH459",
        date=dt.date(2024, 6, 10),
        category="special_dividend",
        reason="Test special dividend",
        reviewed_date="2026-12-27",
    )
    _updated, report_ok = validate_splits_against_day_aggs(
        [],
        memberships,
        LocalStorage(massive_dir),
        known_non_split_jumps=allowlist,
    )
    assert report_ok.ok is True
    assert len(report_ok.allowlisted_jumps) == 2
    assert report_ok.unexplained_jumps == []
    d = report_ok.to_dict()
    assert d["allowlisted_jump_count"] == 2
    assert len(d["allowlisted_jumps"]) == 2


def test_out_of_scope_split_on_vacated_ticker_is_unresolved() -> None:
    # FI was renamed out before 2021-10-04; the split belongs to a different issuer reusing FI.
    memberships = [
        ("SP500", "FI", dt.date(2023, 6, 1), None, "BBG000FISV01", None),
    ]
    raw = [
        {
            "id": "fi-out-of-scope-2021",
            "ticker": "FI",
            "execution_date": "2021-10-04",
            "split_from": 1,
            "split_to": 2,
            "adjustment_type": "forward_split",
        }
    ]
    records, unresolved = normalize_and_resolve_splits(raw, memberships)
    assert not unresolved
    assert len(records) == 1
    assert records[0].composite_figi is None
    assert records[0].figi_resolution_source == "unresolved"
    assert records[0].validation_status == "out_of_scope"


def test_splits_warmup_ambiguous_guard_and_figi_date_dedup(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    # Reused ticker UA has two different FIGIs -> warmup branch must NOT guess UA's newer FIGI.
    memberships = [
        ("SP500", "UA", dt.date(2015, 1, 1), dt.date(2016, 12, 7), "BBG_OLD_UA", None),
        ("SP500", "UA", dt.date(2017, 6, 1), None, "BBG_NEW_UA", None),
        ("SP500", "AAPL", dt.date(2015, 1, 1), None, "BBG_AAPL", None),
    ]
    raw = [
        # Gap day between UA intervals (within warmup window of 2017-06-01): must stay unresolved.
        {
            "id": "ua-gap-split",
            "ticker": "UA",
            "execution_date": "2017-05-15",
            "split_from": 1,
            "split_to": 2,
            "adjustment_type": "forward_split",
        },
        # Two distinct split IDs for (BBG_AAPL, 2024-06-10) -> keep first, warn & drop second.
        {
            "id": "aapl-dup-1",
            "ticker": "AAPL",
            "execution_date": "2024-06-10",
            "split_from": 1,
            "split_to": 4,
            "adjustment_type": "forward_split",
        },
        {
            "id": "aapl-dup-2",
            "ticker": "AAPL",
            "execution_date": "2024-06-10",
            "split_from": 1,
            "split_to": 4,
            "adjustment_type": "forward_split",
        },
    ]
    # Default strict_in_scope_figi=True must fail closed on ambiguous warmup split.
    with pytest.raises(ValueError, match=r"unresolved in-scope.*UA@2017-05-15"):
        normalize_and_resolve_splits([raw[0]], memberships)

    with caplog.at_level(logging.WARNING):
        records, unresolved = normalize_and_resolve_splits(
            raw, memberships, strict_in_scope_figi=False
        )
    assert any(f.ticker == "UA" and f.date == "2017-05-15" for f in unresolved)
    by_id = {r.split_id: r for r in records}
    assert by_id["ua-gap-split"].composite_figi is None
    assert "aapl-dup-1" in by_id
    assert "aapl-dup-2" not in by_id
    assert any("aapl-dup-2" in m for m in caplog.messages)


def test_sibling_figi_multi_universe_and_conflicting_duplicate_dedup(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    from forup_lake.storage import LocalStorage

    from refdata.splits import validate_splits_against_day_aggs

    # WLTW renamed to WTW on 2022-01-10; a 2016 split filed under post-rename WTW must resolve
    # to BBG_WTW via sibling FIGI lookup. Non-SP500 NDX member QQQM must NOT be marked out_of_scope.
    memberships = [
        ("SP500", "WLTW", dt.date(2016, 1, 5), dt.date(2022, 1, 10), "BBG_WTW", None),
        ("SP500", "WTW", dt.date(2022, 1, 10), None, "BBG_WTW", None),
        ("SP500", "SLG", dt.date(2015, 12, 29), dt.date(2022, 1, 1), "BBG_SLG", None),
        ("NDX", "QQQM", dt.date(2020, 1, 1), None, "BBG_QQQM", None),
    ]
    raw = [
        {
            "id": "wtw-post-rename-2016",
            "ticker": "WTW",
            "execution_date": "2016-01-05",
            "split_from": 2.649,
            "split_to": 1.0,
            "adjustment_type": "reverse_split",
        },
        {
            "id": "qqqm-ndx-split",
            "ticker": "QQQM",
            "execution_date": "2023-05-01",
            "split_from": 1.0,
            "split_to": 2.0,
            "adjustment_type": "forward_split",
        },
        {
            "id": "slg-dup-a",
            "ticker": "SLG",
            "execution_date": "2020-12-14",
            "split_from": 1.0,
            "split_to": 1.0343,
            "adjustment_type": "stock_dividend",
        },
        {
            "id": "slg-dup-b",
            "ticker": "SLG",
            "execution_date": "2020-12-14",
            "split_from": 1.0,
            "split_to": 1.0279,
            "adjustment_type": "stock_dividend",
        },
    ]
    records, unresolved = normalize_and_resolve_splits(raw, memberships, universe_id="SP500")
    assert not unresolved
    by_id = {r.split_id: r for r in records}
    assert by_id["wtw-post-rename-2016"].composite_figi == "BBG_WTW"
    assert by_id["wtw-post-rename-2016"].figi_resolution_source == "universe_memberships_figi"
    assert by_id["qqqm-ndx-split"].validation_status == "unverified_no_bars"

    # Write SLG day aggs around 2020-12-14 with observed open/prev_close = 0.9954
    # (closer to 1/1.0279 = 0.9729 than 1/1.0343 = 0.9668).
    massive_dir = tmp_path / "massive"
    _write_day_agg(massive_dir, dt.date(2020, 12, 11), [("SLG", 100.0, 100.0)])
    _write_day_agg(massive_dir, dt.date(2020, 12, 14), [("SLG", 99.54, 100.0)])
    with caplog.at_level(logging.WARNING):
        validated, report = validate_splits_against_day_aggs(
            records, memberships, LocalStorage(massive_dir), universe_id="SP500"
        )
    assert report.mismatch_count == 0
    val_ids = {s.split_id for s in validated}
    assert "slg-dup-b" in val_ids
    assert "slg-dup-a" not in val_ids
    assert any("slg-dup-a" in m for m in caplog.messages)


def test_sibling_figi_active_ticker_bar_lookup_and_recycled_demotion(tmp_path: Path) -> None:
    from forup_lake.storage import LocalStorage

    from refdata.splits import validate_splits_against_day_aggs

    memberships = [
        ("SP500", "FISV", dt.date(2015, 12, 29), dt.date(2023, 6, 7), "BBG_FISV", None),
        ("SP500", "FI", dt.date(2023, 6, 7), None, "BBG_FISV", None),
        ("SP500", "WLTW", dt.date(2016, 1, 5), dt.date(2022, 1, 10), "BBG_WTW", None),
        ("SP500", "WTW", dt.date(2022, 1, 10), None, "BBG_WTW", None),
    ]
    raw = [
        {
            "id": "fi-recycled-2021",
            "ticker": "FI",
            "execution_date": "2021-10-04",
            "split_from": 6.0,
            "split_to": 1.0,
            "adjustment_type": "reverse_split",
        },
        {
            "id": "wtw-day1-2016",
            "ticker": "WTW",
            "execution_date": "2016-01-05",
            "split_from": 2.649,
            "split_to": 1.0,
            "adjustment_type": "reverse_split",
        },
    ]
    records, unresolved = normalize_and_resolve_splits(raw, memberships, universe_id="SP500")
    assert not unresolved

    massive_dir = tmp_path / "massive"
    # Weight Watchers WTW bar on 2016-01-04..2016-01-05 must NOT be matched to WLTW day-1 split.
    _write_day_agg(massive_dir, dt.date(2016, 1, 4), [("WTW", 21.34, 21.72)])
    _write_day_agg(
        massive_dir, dt.date(2016, 1, 5), [("WTW", 22.70, 21.05), ("WLTW", 123.43, 125.84)]
    )
    # Recycled FI crash on 2021-10-01 must NOT trigger reverse-check unexplained jump,
    # and FISV flat move on 2021-10-04 contradicts FI 6->1 so FI split is demoted.
    _write_day_agg(massive_dir, dt.date(2021, 9, 30), [("FI", 10.0, 10.0), ("FISV", 109.0, 109.0)])
    _write_day_agg(
        massive_dir, dt.date(2021, 10, 1), [("FI", 2.99, 3.15), ("FISV", 109.03, 109.78)]
    )
    _write_day_agg(massive_dir, dt.date(2021, 10, 4), [("FISV", 109.62, 108.26)])

    validated, report = validate_splits_against_day_aggs(
        records, memberships, LocalStorage(massive_dir), universe_id="SP500"
    )
    assert report.ok is True
    assert report.mismatch_count == 0
    assert report.unexplained_jumps == []

    by_id = {s.split_id: s for s in validated}
    fi = by_id["fi-recycled-2021"]
    assert fi.composite_figi is None
    assert fi.figi_resolution_source == "unresolved"
    assert fi.validation_status == "out_of_scope"
    assert fi.observed_price_jump_ratio is None

    wtw = by_id["wtw-day1-2016"]
    assert wtw.composite_figi == "BBG_WTW"
    assert wtw.validation_status == "unverified_no_bars"
    assert wtw.observed_price_jump_ratio is None

    # Idempotency check: re-validating the updated splits gives the exact same clean outcome.
    validated2, report2 = validate_splits_against_day_aggs(
        validated, memberships, LocalStorage(massive_dir), universe_id="SP500"
    )
    assert report2.ok is True
    assert report2.mismatch_count == 0
    assert report2.unexplained_jumps == []
    by_id2 = {s.split_id: s for s in validated2}
    assert by_id2["fi-recycled-2021"].validation_status == "out_of_scope"
    assert by_id2["fi-recycled-2021"].composite_figi is None


def test_recycled_ticker_warmup_respects_resolved_figi(tmp_path: Path) -> None:
    memberships = [
        ("SP500", "FOO", dt.date(2022, 4, 1), None, "BBG_B", "0000000002"),
    ]
    bronze_index = {
        "FOO": [
            {
                "ticker": "FOO",
                "composite_figi": "BBG_A",
                "active": False,
                "delisted_utc": "2022-02-01T00:00:00Z",
                "last_updated_utc": "2022-02-01T00:00:00Z",
            }
        ]
    }
    raw_splits = [
        {
            "id": "foo-old-issuer",
            "ticker": "FOO",
            "execution_date": "2022-01-15",
            "split_from": 1,
            "split_to": 2,
        }
    ]
    records, findings = normalize_and_resolve_splits(
        raw_splits,
        memberships,
        universe_id="SP500",
        bronze_tickers_index=bronze_index,
        strict_in_scope_figi=True,
    )
    assert not findings
    assert len(records) == 1
    assert records[0].composite_figi == "BBG_A"
    assert records[0].validation_status == "out_of_scope"
    # Confirm _MembershipResolver rejects BBG_A during BBG_B's 120d warm-up window.
    from forup_lake.storage import LocalStorage

    from refdata.splits import _MembershipResolver, validate_splits_against_day_aggs

    resolver = _MembershipResolver(memberships, universe_id="SP500")
    assert resolver.is_in_scope("FOO", dt.date(2022, 1, 15), resolved_figi="BBG_A") is False
    assert resolver.is_in_scope("FOO", dt.date(2022, 1, 15), resolved_figi="BBG_B") is True

    # Confirm validate_splits_against_day_aggs preserves out_of_scope for BBG_A.
    massive_dir = tmp_path / "massive"
    _write_day_agg(massive_dir, dt.date(2022, 1, 14), [("FOO", 20.0, 20.0)])
    _write_day_agg(massive_dir, dt.date(2022, 1, 15), [("FOO", 20.0, 20.0)])
    validated, report = validate_splits_against_day_aggs(
        records, memberships, LocalStorage(massive_dir), universe_id="SP500"
    )
    assert report.ok is True
    assert report.splits_checked == 0
    assert report.mismatch_count == 0
    assert validated[0].validation_status == "out_of_scope"
    assert validated[0].composite_figi == "BBG_A"


def test_audit3_refdata_warmup_veto_dedup_and_small_ratio(tmp_path: Path) -> None:
    from forup_lake.storage import LocalStorage

    from refdata.splits import _MembershipResolver, validate_splits_against_day_aggs

    memberships = [
        ("SP500", "PEAK", dt.date(2015, 12, 29), dt.date(2024, 3, 4), "BBG_PEAK", None),
        ("SP500", "DOC", dt.date(2024, 3, 4), None, "BBG_PEAK", None),
        ("SP500", "AAPL", dt.date(2015, 12, 29), None, "BBG_AAPL", None),
    ]
    resolver = _MembershipResolver(memberships, universe_id="SP500")
    # REF-1: DOC during 120d pre-rename window while BBG_PEAK is active under PEAK.
    assert resolver.is_ticker_in_scope("DOC", dt.date(2024, 1, 15)) is False
    figi_doc, src_doc = resolver.resolve("DOC", dt.date(2024, 1, 15))
    assert figi_doc == "BBG_PEAK"
    assert src_doc == "universe_memberships_figi"  # NOT universe_memberships_warmup!

    # REF-2: Bronze tickers veto prevents attaching unrelated delisted entity to BBG_PEAK.
    bronze_veto = {
        "DOC": [
            {
                "ticker": "DOC",
                "composite_figi": "BBG_OLD_DOC",
                "cik": "0001574540",
                "active": False,
                "list_date": "2013-07-19",
                "delisted_utc": "2024-03-04T04:00:00Z",
            }
        ]
    }
    v_figi, v_src = resolver.resolve(
        "DOC", dt.date(2024, 1, 15), bronze_tickers_index=bronze_veto
    )
    assert v_figi == "BBG_OLD_DOC"
    assert v_src == "massive_bronze_tickers"

    # REF-2: Small-ratio recycled split where DOC jumped ~0.85 while PEAK stayed ~1.00.
    raw = [
        {
            "id": "doc-small-dup-1",
            "ticker": "DOC",
            "execution_date": "2024-01-15",
            "split_from": 1.0,
            "split_to": 1.18,
            "adjustment_type": "stock_dividend",
        },
        {
            "id": "doc-small-dup-2",
            "ticker": "DOC",
            "execution_date": "2024-01-15",
            "split_from": 1.0,
            "split_to": 1.19,
            "adjustment_type": "stock_dividend",
        },
        # REF-4: Exact same ratio under two different adjustment_types -> deduplicated.
        {
            "id": "aapl-xtype-1",
            "ticker": "AAPL",
            "execution_date": "2024-06-10",
            "split_from": 1.0,
            "split_to": 2.0,
            "adjustment_type": "forward_split",
        },
        {
            "id": "aapl-xtype-2",
            "ticker": "AAPL",
            "execution_date": "2024-06-10",
            "split_from": 1.0,
            "split_to": 2.0,
            "adjustment_type": "stock_dividend",
        },
    ]
    records, unresolved = normalize_and_resolve_splits(raw, memberships, universe_id="SP500")
    assert not unresolved
    aapl_recs = [r for r in records if r.composite_figi == "BBG_AAPL"]
    assert len(aapl_recs) == 1

    massive_dir = tmp_path / "massive"
    _write_day_agg(massive_dir, dt.date(2024, 1, 12), [("PEAK", 20.0, 20.0), ("DOC", 10.0, 10.0)])
    _write_day_agg(massive_dir, dt.date(2024, 1, 15), [("PEAK", 20.02, 20.1), ("DOC", 8.45, 8.5)])
    _write_day_agg(massive_dir, dt.date(2024, 6, 7), [("AAPL", 200.0, 200.0)])
    _write_day_agg(massive_dir, dt.date(2024, 6, 10), [("AAPL", 100.2, 101.0)])
    validated, report = validate_splits_against_day_aggs(
        records, memberships, LocalStorage(massive_dir), universe_id="SP500"
    )
    assert report.ok is True
    doc_vals = [s for s in validated if s.ticker == "DOC"]
    assert len(doc_vals) == 1
    assert doc_vals[0].composite_figi is None
    assert doc_vals[0].validation_status == "out_of_scope"


def test_bronze_cik_namespace_veto() -> None:
    from refdata.splits import _MembershipResolver

    # 1. Same-issuer delisted warmup (RAI pattern): BBG in memberships, CIK-only in Bronze
    #    with delisted_utc AFTER valid_from -> must NOT veto warmup attribution.
    memberships_rai = [
        ("SP500", "RAI", dt.date(2015, 12, 29), dt.date(2017, 7, 25), "BBG000BBB3K1", None),
    ]
    bronze_rai = {
        "RAI": [
            {
                "ticker": "RAI",
                "cik": "0001275283",
                "active": False,
                "delisted_utc": "2017-07-26T04:00:00Z",
            }
        ]
    }
    res_rai = _MembershipResolver(memberships_rai, universe_id="SP500")
    figi, src = res_rai.resolve("RAI", dt.date(2015, 9, 1), bronze_tickers_index=bronze_rai)
    assert figi == "BBG000BBB3K1"
    assert src == "universe_memberships_warmup"

    # 2. Prior-delisted recycled ticker with CIK-only Bronze record (delisted_utc < valid_from)
    #    must STILL veto warmup attribution to the newer SP500 member.
    memberships_rec = [
        ("SP500", "NEWX", dt.date(2022, 4, 1), None, "BBG_NEWX", "0000000002"),
    ]
    bronze_rec = {
        "NEWX": [
            {
                "ticker": "NEWX",
                "cik": "0000000001",
                "active": False,
                "delisted_utc": "2022-02-01T00:00:00Z",
            }
        ]
    }
    res_rec = _MembershipResolver(memberships_rec, universe_id="SP500")
    figi2, src2 = res_rec.resolve("NEWX", dt.date(2022, 1, 15), bronze_tickers_index=bronze_rec)
    assert figi2 == "CIK:0000000001:NEWX"
    assert src2 == "massive_bronze_tickers"

    # 3. Same-issuer CIK mismatch (when membership key HAS known CIKs) vetoes even if not delisted.
    bronze_cik_mismatch = {
        "RAI": [
            {
                "ticker": "RAI",
                "cik": "0009999999",
                "active": False,
                "delisted_utc": "2018-01-01T00:00:00Z",
            }
        ]
    }
    res_rai_cik = _MembershipResolver(
        [
            (
                "SP500",
                "RAI",
                dt.date(2015, 12, 29),
                dt.date(2017, 7, 25),
                "BBG000BBB3K1",
                "0001275283",
            )
        ],
        universe_id="SP500",
    )
    figi3, src3 = res_rai_cik.resolve(
        "RAI", dt.date(2015, 9, 1), bronze_tickers_index=bronze_cik_mismatch
    )
    assert figi3 == "CIK:0009999999:RAI"
    assert src3 == "massive_bronze_tickers"

    # 4. Active other-ticker sibling with CIK-only Bronze record still vetoes sibling attribution.
    memberships_sib = [
        ("SP500", "OLDT", dt.date(2020, 1, 1), dt.date(2024, 3, 4), "BBG_SIB", None),
        ("SP500", "NEWT", dt.date(2024, 3, 4), None, "BBG_SIB", None),
    ]
    bronze_sib = {
        "NEWT": [
            {
                "ticker": "NEWT",
                "cik": "0001111111",
                "active": False,
                "delisted_utc": "2024-03-04T04:00:00Z",
            }
        ]
    }
    res_sib = _MembershipResolver(memberships_sib, universe_id="SP500")
    figi4, src4 = res_sib.resolve("NEWT", dt.date(2024, 1, 15), bronze_tickers_index=bronze_sib)
    assert figi4 == "CIK:0001111111:NEWT"
    assert src4 == "massive_bronze_tickers"


