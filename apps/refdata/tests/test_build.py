"""Unit tests for the canonical seed loader and Silver Parquet builder."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from refdata.build import (
    MembershipInterval,
    build_refdata,
    discover_seed_dirs,
    load_universe_seed,
    validate_no_overlaps,
)

SEEDS_ROOT = Path(__file__).resolve().parents[1] / "seeds"
SEEDS_SP500 = SEEDS_ROOT / "sp500"


def test_real_sp500_canonical_seed_loads_cleanly() -> None:
    uid, intervals, cov_start, cov_end, sources = load_universe_seed(SEEDS_SP500)
    assert uid == "SP500"
    assert cov_start == dt.date(2015, 12, 29)
    assert cov_end == dt.date(2026, 12, 22)
    assert sorted(p.name for p in sources) == ["coverage.json", "memberships.csv"]
    assert len(intervals) == 785

    start_active = [
        iv
        for iv in intervals
        if iv.valid_from <= cov_start and (iv.valid_to is None or cov_start < iv.valid_to)
    ]
    end_active = [
        iv
        for iv in intervals
        if iv.valid_from <= cov_end and (iv.valid_to is None or cov_end < iv.valid_to)
    ]
    assert len(start_active) == 504
    assert len(end_active) == 503
    # Every active constituent has a verified composite_figi.
    assert all(iv.composite_figi for iv in end_active)


def test_ua_swap_and_post_2021_renames_preserved() -> None:
    _uid, intervals, _start, _end, _sources = load_universe_seed(SEEDS_SP500)
    by_sym: dict[str, list[MembershipInterval]] = {}
    for iv in intervals:
        by_sym.setdefault(iv.symbol, []).append(iv)

    # Under Armour same-day swap on 2016-12-07 and exit on 2022-06-21.
    ua = by_sym["UA"]
    assert len(ua) == 2
    assert (ua[0].valid_from, ua[0].valid_to, ua[0].composite_figi) == (
        dt.date(2015, 12, 29),
        dt.date(2016, 12, 7),
        "BBG000BXM6V2",
    )
    assert (ua[1].valid_from, ua[1].valid_to, ua[1].composite_figi) == (
        dt.date(2016, 12, 7),
        dt.date(2022, 6, 21),
        "BBG009DTD8H2",
    )
    assert by_sym["UA.C"][0].composite_figi == "BBG009DTD8H2"
    assert by_sym["UAA"][0].composite_figi == "BBG000BXM6V2"

    # Round-trip rename: FISV -> FI -> FISV.
    assert [(iv.valid_from, iv.valid_to) for iv in by_sym["FISV"]] == [
        (dt.date(2015, 12, 29), dt.date(2023, 6, 7)),
        (dt.date(2025, 11, 11), None),
    ]
    assert [(iv.valid_from, iv.valid_to) for iv in by_sym["FI"]] == [
        (dt.date(2023, 6, 7), dt.date(2025, 11, 11)),
    ]

    # FBHS -> FBIN (2022-12-15), dropped 2022-12-19.
    assert by_sym["FBHS"][0].valid_to == dt.date(2022, 12, 15)
    assert [(iv.valid_from, iv.valid_to) for iv in by_sym["FBIN"]] == [
        (dt.date(2022, 12, 15), dt.date(2022, 12, 19)),
    ]

    # VIAC -> PARA -> PSKY -> SKYD chain.
    assert by_sym["VIAC"][0].valid_to == dt.date(2022, 2, 17)
    assert by_sym["PARA"][0].valid_to == dt.date(2025, 8, 7)
    assert by_sym["PSKY"][0].valid_to == dt.date(2026, 10, 6)
    assert by_sym["SKYD"][0].valid_to is None

    # Latest rebalance (2026-12-21): LNG, ROIV in; ARE, MOS out.
    assert by_sym["LNG"][0].valid_from == dt.date(2026, 12, 21)
    assert by_sym["ROIV"][0].valid_from == dt.date(2026, 12, 21)
    assert by_sym["ARE"][0].valid_to == dt.date(2026, 12, 21)
    assert by_sym["MOS"][0].valid_to == dt.date(2026, 12, 21)


def test_delist_lag_adjustments_tel_figi_and_name_cleanups() -> None:
    _uid, intervals, _start, _end, _sources = load_universe_seed(SEEDS_SP500)
    by_sym: dict[str, list[MembershipInterval]] = {}
    for iv in intervals:
        by_sym.setdefault(iv.symbol, []).append(iv)

    # Holiday fixes + LUK trimmed + Ensco cleaned.
    assert by_sym["EXR"][0].valid_from == dt.date(2016, 1, 19)
    assert by_sym["FTV"][0].valid_from == dt.date(2016, 7, 5)
    assert by_sym["LUK"][0].name == "Leucadia National Corporation"
    assert by_sym["ESV"][0].name == "Ensco plc"

    # TEL OpenFIGI verified & populated.
    assert by_sym["TEL"][0].composite_figi == "BBG01Q08MMR1"
    assert by_sym["TEL"][0].share_class_figi == "BBG01Q08MMX4"

    # Sample trimmed delist-lag valid_to dates aligned to Massive last bar + 1 trading day.
    assert by_sym["ATVI"][0].valid_to == dt.date(2023, 10, 13)
    assert by_sym["JNPR"][0].valid_to == dt.date(2025, 7, 2)
    assert by_sym["SIVB"][0].valid_to == dt.date(2023, 3, 10)
    assert by_sym["DAY"][0].valid_to == dt.date(2026, 2, 4)
    assert by_sym["TECH"][0].valid_to == dt.date(2026, 12, 2)


def test_discover_seed_dirs_supports_multiple_universes(tmp_path: Path) -> None:
    for name in ("ndx", "sp500"):
        d = tmp_path / name
        d.mkdir()
        (d / "coverage.json").write_text(
            json.dumps(
                {
                    "universe_id": name.upper(),
                    "coverage_start": "2024-01-02",
                    "coverage_end": "2024-01-10",
                }
            ),
            encoding="utf-8",
        )
        (d / "memberships.csv").write_text(
            "symbol,valid_from,valid_to,composite_figi,share_class_figi,cik,name\n"
            "AAPL,2024-01-02,,BBG000B9XRY4,BBG001S5N8V8,,Apple Inc.\n",
            encoding="utf-8",
        )
    # Ignored dir missing memberships.csv
    (tmp_path / "incomplete").mkdir()

    dirs = discover_seed_dirs(tmp_path)
    assert [d.name for d in dirs] == ["ndx", "sp500"]

    res = build_refdata(seeds_root=tmp_path, storage_uri=tmp_path / "refdata")
    assert set(res.universes) == {"NDX", "SP500"}


def test_load_universe_seed_rejects_overlap_and_count_bounds(tmp_path: Path) -> None:
    seed_dir = tmp_path / "mini"
    seed_dir.mkdir()
    (seed_dir / "coverage.json").write_text(
        json.dumps(
            {
                "universe_id": "MINI",
                "coverage_start": "2024-01-02",
                "coverage_end": "2024-01-10",
                "count_bounds": [2, 3],
            }
        ),
        encoding="utf-8",
    )
    (seed_dir / "memberships.csv").write_text(
        "symbol,valid_from,valid_to,composite_figi,share_class_figi,cik,name\n"
        "AAPL,2024-01-02,,,,,Apple Inc.\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="outside bounds"):
        load_universe_seed(seed_dir)


def test_validate_no_overlaps_detects_collision() -> None:
    overlapping = [
        MembershipInterval("SP500", "ABC", dt.date(2020, 1, 1), dt.date(2020, 6, 1), "ABC"),
        MembershipInterval("SP500", "ABC", dt.date(2020, 5, 1), None, "ABC"),
    ]
    with pytest.raises(ValueError, match="Overlapping"):
        validate_no_overlaps(overlapping)

    figi_overlapping = [
        MembershipInterval(
            "SP500", "OLD", dt.date(2020, 1, 1), dt.date(2020, 6, 1), "OLD", composite_figi="BBG1"
        ),
        MembershipInterval(
            "SP500", "NEW", dt.date(2020, 5, 1), None, "NEW", composite_figi="BBG1"
        ),
    ]
    with pytest.raises(ValueError, match="Overlapping.*composite_figi|BBG1"):
        validate_no_overlaps(figi_overlapping)

    sc_mismatch = [
        MembershipInterval(
            "SP500",
            "OLD",
            dt.date(2020, 1, 1),
            dt.date(2020, 6, 1),
            "OLD",
            composite_figi="BBG_EU",
            share_class_figi="BBG_SC1",
        ),
        MembershipInterval(
            "SP500",
            "NEW",
            dt.date(2020, 6, 1),
            None,
            "NEW",
            composite_figi="BBG_US",
            share_class_figi="BBG_SC1",
        ),
    ]
    with pytest.raises(ValueError, match="Inconsistent share_class_figi BBG_SC1"):
        validate_no_overlaps(sc_mismatch)

    figi_sc_mismatch = [
        MembershipInterval(
            "SP500",
            "OLD",
            dt.date(2020, 1, 1),
            dt.date(2020, 6, 1),
            "OLD",
            composite_figi="BBG_US1",
            share_class_figi="BBG_SC1",
        ),
        MembershipInterval(
            "SP500",
            "NEW",
            dt.date(2020, 6, 1),
            None,
            "NEW",
            composite_figi="BBG_US1",
            share_class_figi="BBG_SC2",
        ),
    ]
    with pytest.raises(ValueError, match="Inconsistent composite_figi BBG_US1"):
        validate_no_overlaps(figi_sc_mismatch)

    sc_overlap = [
        MembershipInterval(
            "SP500",
            "OLD",
            dt.date(2020, 1, 1),
            dt.date(2020, 7, 1),
            "OLD",
            composite_figi=None,
            share_class_figi="BBG_SC1",
        ),
        MembershipInterval(
            "SP500",
            "NEW",
            dt.date(2020, 6, 1),
            None,
            "NEW",
            composite_figi=None,
            share_class_figi="BBG_SC1",
        ),
    ]
    with pytest.raises(ValueError, match="Overlapping.*share_class_figi=BBG_SC1"):
        validate_no_overlaps(sc_overlap)


def test_figi_us_composite_fixes_sndk_and_ir_split() -> None:
    _uid, intervals, _start, _end, _sources = load_universe_seed(SEEDS_SP500)
    by_sym: dict[str, list[MembershipInterval]] = {}
    for iv in intervals:
        by_sym.setdefault(iv.symbol, []).append(iv)

    # IR split at 2020-03-02: old Ingersoll-Rand plc -> TT, Gardner Denver -> IR
    ir = by_sym["IR"]
    assert [(iv.valid_from, iv.valid_to, iv.composite_figi, iv.share_class_figi) for iv in ir] == [
        (dt.date(2015, 12, 29), dt.date(2020, 3, 2), "BBG000BM6788", "BBG001S5SBV6"),
        (dt.date(2020, 3, 2), None, "BBG002R1CW27", "BBG002R1CW36"),
    ]
    assert by_sym["TT"][0].valid_from == dt.date(2020, 3, 2)
    assert by_sym["TT"][0].composite_figi == "BBG000BM6788"
    assert by_sym["TT"][0].share_class_figi == "BBG001S5SBV6"
    assert by_sym["TT"][0].cik == "0001466258"

    # AA/ARNC/HWM continuous issuer lineage (CIK 0000004281) and FOX/FOXA 2019-03-19 split
    assert by_sym["AA"][0].composite_figi == "BBG000B9WH86"
    assert by_sym["ARNC"][0].composite_figi == "BBG00DYNJGH9"
    assert by_sym["HWM"][0].composite_figi == "BBG00DYNJGH9"
    assert by_sym["JCI"][0].valid_to == dt.date(2016, 9, 6)
    assert by_sym["FOX"][0].valid_to == dt.date(2019, 3, 19)
    assert by_sym["FOX"][0].composite_figi is None
    assert by_sym["FOX"][1].valid_from == dt.date(2019, 3, 19)
    assert by_sym["FOXA"][0].valid_to == dt.date(2019, 3, 19)
    assert by_sym["FOXA"][0].composite_figi is None
    assert by_sym["FOXA"][1].valid_from == dt.date(2019, 3, 19)

    # SNDK 2015-2016 vs 2025 spin-off have distinct FIGIs
    sndk = by_sym["SNDK"]
    assert len(sndk) == 2
    assert (sndk[0].composite_figi, sndk[0].share_class_figi) == (
        "BBG000FG3C43",
        "BBG001S60FD5",
    )
    assert (sndk[1].composite_figi, sndk[1].share_class_figi) == (
        "BBG01R388JG1",
        "BBG01R388JK6",
    )

    # Renamed chains share canonical US composite FIGIs
    for old_sym, new_sym, expected_figi in (
        ("LB", "BBWI", "BBG000BNGTQ7"),
        ("BBT", "TFC", "BBG000BYYLS8"),
        ("CBS", "VIAC", "BBG000C496P7"),
        ("CTL", "LUMN", "BBG000BGLRN3"),
        ("HCP", "PEAK", "BBG000BKYDP9"),
        ("HRS", "LHX", "BBG000BLGFJ9"),
        ("SYMC", "NLOK", "BBG000BH2JM1"),
        ("TMK", "GL", "BBG000BVD6X4"),
        ("UTX", "RTX", "BBG000BW8S60"),
    ):
        assert by_sym[old_sym][0].composite_figi == expected_figi
        assert by_sym[new_sym][0].composite_figi == expected_figi


def test_build_refdata_writes_parquet_and_manifest(tmp_path: Path) -> None:
    out_dir = tmp_path / "refdata"
    result = build_refdata(seeds_root=SEEDS_ROOT, storage_uri=out_dir)

    assert (out_dir / "silver" / "universe_memberships.parquet").is_file()
    assert (out_dir / "_meta" / "manifest.json").is_file()
    st = result.universes["SP500"]
    assert st.active_count == 503
    assert st.figi_resolved_rows == 752
    assert st.figi_total_rows == 785

