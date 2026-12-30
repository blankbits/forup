"""Unit tests for OpenFIGI and Massive FIGI resolution helpers."""

from __future__ import annotations

import datetime as dt
import io
import json
from pathlib import Path
from unittest.mock import patch

import pytest
from forup_lake.storage import LocalStorage

from refdata.figi import (
    TICKERS_BRONZE_REL_PATH,
    extract_share_class,
    load_bronze_tickers_index,
    match_bronze_ticker,
    resolve_openfigi_batch,
    resolve_universe_figis,
    select_best_openfigi_candidate,
    to_openfigi_ticker,
)


class _FakeHTTPResponse:
    def __init__(self, payload: object) -> None:
        self._buf = io.BytesIO(json.dumps(payload).encode("utf-8"))

    def read(self) -> bytes:
        return self._buf.read()

    def __enter__(self) -> _FakeHTTPResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


def test_to_openfigi_ticker_converts_dots_to_slashes() -> None:
    assert to_openfigi_ticker("BRK.B") == "BRK/B"
    assert to_openfigi_ticker("bf.b") == "BF/B"
    assert to_openfigi_ticker("UA.C") == "UA/C"
    assert to_openfigi_ticker("AAPL") == "AAPL"


def test_extract_share_class() -> None:
    assert extract_share_class("Under Armour Inc Class A") == "A"
    assert extract_share_class("UNDER ARMOUR INC-CLASS C") == "C"
    assert extract_share_class("Alphabet Inc. (Class A)") == "A"
    assert extract_share_class("Discovery, Inc. (Series C)") == "C"
    assert extract_share_class("BERKSHIRE HATHAWAY INC-CL B") == "B"
    assert extract_share_class("Apple Inc.") is None


def test_select_best_openfigi_candidate_accepts_reit() -> None:
    cands = [
        {
            "compositeFIGI": "BBG000PV27K3",
            "shareClassFIGI": "BBG001SLSXK5",
            "name": "EXTRA SPACE STORAGE INC",
            "marketSector": "Equity",
            "securityType2": "REIT",
        }
    ]
    match = select_best_openfigi_candidate("Extra Space Storage", cands)
    assert match is not None
    assert match["compositeFIGI"] == "BBG000PV27K3"


def test_select_best_openfigi_candidate_rejects_share_class_mismatch() -> None:
    cands = [
        {
            "compositeFIGI": "BBG009DTD8H2",
            "shareClassFIGI": "BBG009DTD8J0",
            "name": "UNDER ARMOUR INC-CLASS C",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        }
    ]
    match = select_best_openfigi_candidate("Under Armour Inc Class A", cands)
    assert match is None


def test_select_best_openfigi_candidate_rejects_unrelated_recycled_ticker() -> None:
    cands = [
        {
            "compositeFIGI": "BBG_UNRELATED",
            "name": "TOTALLY DIFFERENT BIOTECH CORP",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        }
    ]
    match = select_best_openfigi_candidate("Precision Castparts Corp.", cands)
    assert match is None


def test_select_best_openfigi_candidate_rejects_zero_overlap_lookalikes() -> None:
    lb_cands = [
        {
            "compositeFIGI": "BBG01N59HNH6",
            "name": "LANDBRIDGE CORP",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        }
    ]
    assert select_best_openfigi_candidate("L Brands Inc.", lb_cands) is None

    hcp_cands = [
        {
            "compositeFIGI": "BBG007PZ2T21",
            "name": "HASHICORP INC-CL A",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        }
    ]
    assert select_best_openfigi_candidate("HCP, Inc.", hcp_cands) is None


def test_select_best_openfigi_candidate_rejects_ambiguous_tie() -> None:
    cands = [
        {
            "compositeFIGI": "BBG_ONE",
            "name": "ACME HOLDINGS INC",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        },
        {
            "compositeFIGI": "BBG_TWO",
            "name": "ACME HOLDINGS CORP",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        },
    ]
    match = select_best_openfigi_candidate("Acme Holdings", cands)
    assert match is None


def test_select_best_openfigi_candidate_prefers_common_stock_over_adr() -> None:
    cands = [
        {
            "compositeFIGI": "BBG_ADR",
            "name": "LINDE PLC - ADR",
            "marketSector": "Equity",
            "securityType2": "Depositary Receipt",
        },
        {
            "compositeFIGI": "BBG_COMMON",
            "name": "LINDE PLC",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        },
    ]
    match = select_best_openfigi_candidate("Linde plc", cands)
    assert match is not None
    assert match["compositeFIGI"] == "BBG_COMMON"


def test_resolve_openfigi_batch_parses_mock_response() -> None:
    fake_payload = [
        {
            "data": [
                {
                    "compositeFIGI": "BBG000B9XRY4",
                    "shareClassFIGI": "BBG001S5N8V8",
                    "name": "APPLE INC",
                    "marketSector": "Equity",
                    "securityType2": "Common Stock",
                }
            ]
        }
    ]
    with patch("urllib.request.urlopen", return_value=_FakeHTTPResponse(fake_payload)):
        out = resolve_openfigi_batch([{"idType": "TICKER", "idValue": "AAPL"}])
    assert out == fake_payload


def test_match_bronze_ticker_disambiguates_reused_symbol_and_cik_only() -> None:
    index = {
        "UA": [
            {
                "ticker": "UA",
                "name": "Under Armour Class A (Legacy)",
                "composite_figi": "BBG000BXM6V2",
                "share_class_figi": "BBG001S7P0B9",
                "cik": "0001336917",
                "active": False,
                "delisted_utc": "2016-12-07T00:00:00Z",
            },
            {
                "ticker": "UA",
                "name": "Under Armour Class C",
                "composite_figi": "BBG009DTD8H2",
                "share_class_figi": "BBG009DTD8J0",
                "cik": "0001336917",
                "active": True,
            },
        ],
        "DOW": [
            {
                "ticker": "DOW",
                "name": "DOW CHEMICAL CO COM",
                "cik": "0000029915",
                "active": False,
                "delisted_utc": "2017-09-01T00:00:00Z",
            }
        ],
    }

    old_ua = match_bronze_ticker("UA", dt.date(2016, 4, 8), "Under Armour Class A", index)
    assert old_ua is not None
    assert old_ua["composite_figi"] == "BBG000BXM6V2"
    assert old_ua["source"] == "massive"

    new_ua = match_bronze_ticker("UA", dt.date(2020, 4, 8), "Under Armour Class C", index)
    assert new_ua is not None
    assert new_ua["composite_figi"] == "BBG009DTD8H2"

    dow = match_bronze_ticker("DOW", dt.date(2016, 6, 1), "Dow Chemical", index)
    assert dow is not None
    assert dow["composite_figi"] == ""
    assert dow["cik"] == "0000029915"
    assert dow["source"] == "massive_cik_only"


def test_resolve_universe_figis_massive_reads_offline_bronze(tmp_path: Path) -> None:
    massive_dir = tmp_path / "massive"
    storage = LocalStorage(massive_dir)
    with pytest.raises(FileNotFoundError, match="massive-ingest sync-reference"):
        load_bronze_tickers_index(storage)

    storage.write_text(
        TICKERS_BRONZE_REL_PATH,
        json.dumps(
            {
                "results": [
                    {
                        "ticker": "FB",
                        "name": "Meta Platforms, Inc.",
                        "composite_figi": "BBG000MM2P62",
                        "share_class_figi": "BBG001SQC7X5",
                        "cik": "0001326801",
                        "active": False,
                        "delisted_utc": "2022-06-09T00:00:00Z",
                    }
                ]
            }
        ),
    )

    seed_dir = tmp_path / "seed"
    seed_dir.mkdir()
    (seed_dir / "coverage.json").write_text(
        json.dumps(
            {
                "universe_id": "TEST",
                "coverage_start": "2020-01-01",
                "coverage_end": "2022-12-31",
                "count_bounds": [0, 5],
            }
        ),
        encoding="utf-8",
    )
    (seed_dir / "memberships.csv").write_text(
        "symbol,valid_from,valid_to,composite_figi,share_class_figi,cik,name\n"
        "FB,2020-01-01,2022-06-09,,,,Meta Platforms Inc.\n",
        encoding="utf-8",
    )

    summary = resolve_universe_figis(seed_dir, source="massive", massive_uri=massive_dir)
    assert summary.resolved == 1
    assert summary.unresolved == 0
    csv_text = (seed_dir / "memberships.csv").read_text(encoding="utf-8")
    assert "BBG000MM2P62" in csv_text
    assert "0001326801" in csv_text


def test_normalize_company_name_preserves_interior_single_letter() -> None:
    from refdata.figi import normalize_company_name

    assert normalize_company_name("J C PENNEY CO INC") == "J C PENNEY"
    assert normalize_company_name("Alphabet Inc Class A") == "ALPHABET"
    assert normalize_company_name("ACME CORP B") == "ACME"


def test_match_bronze_ticker_prefers_tightest_delisted_date() -> None:
    index = {
        "XYZ": [
            {
                "ticker": "XYZ",
                "name": "Acme Corp",
                "composite_figi": "BBG_ACME",
                "share_class_figi": "SC_LATER",
                "cik": "0000000001",
                "active": False,
                "delisted_utc": "2023-06-01T00:00:00Z",
            },
            {
                "ticker": "XYZ",
                "name": "Acme Corp",
                "composite_figi": "BBG_ACME",
                "share_class_figi": "SC_TIGHTER",
                "cik": "0000000001",
                "active": False,
                "delisted_utc": "2022-03-01T00:00:00Z",
            },
            {
                "ticker": "XYZ",
                "name": "Acme Corp",
                "composite_figi": "BBG_ACME",
                "share_class_figi": "SC_TOO_EARLY",
                "cik": "0000000001",
                "active": False,
                "delisted_utc": "2020-01-01T00:00:00Z",
            },
        ]
    }
    match = match_bronze_ticker("XYZ", dt.date(2021, 6, 15), "Acme Corp", index)
    assert match is not None
    assert match["composite_figi"] == "BBG_ACME"
    assert match["share_class_figi"] == "SC_TIGHTER"


def test_select_best_openfigi_candidate_skips_non_us_exch_code() -> None:
    cands = [
        {
            "compositeFIGI": "BBG007PXXS79",
            "shareClassFIGI": "BBG001S5SWL1",
            "exchCode": "EO",
            "ticker": "LBEUR",
            "name": "L BRANDS INC",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        },
        {
            "compositeFIGI": "BBG00JPVTY24",
            "exchCode": "X2",
            "ticker": "BBTUSD",
            "name": "L BRANDS INC",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        },
        {
            "compositeFIGI": "BBG004BX3JR2",
            "exchCode": "CI",
            "ticker": "LB",
            "name": "L BRANDS INC",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        },
    ]
    assert select_best_openfigi_candidate("L Brands Inc.", cands) is None

    with_us = [
        *cands,
        {
            "compositeFIGI": "BBG000BNGTQ7",
            "shareClassFIGI": "BBG001S5SWL1",
            "exchCode": "US",
            "ticker": "BBWI",
            "name": "L BRANDS INC",
            "marketSector": "Equity",
            "securityType2": "Common Stock",
        },
    ]
    match = select_best_openfigi_candidate("L Brands Inc.", with_us)
    assert match is not None
    assert match["compositeFIGI"] == "BBG000BNGTQ7"


def test_match_bronze_ticker_rejects_out_of_window_candidate() -> None:
    index = {
        "SNDK": [
            {
                "ticker": "SNDK",
                "name": "Sandisk",
                "composite_figi": "BBG01R388JG1",
                "share_class_figi": "BBG01R388JK6",
                "active": True,
                "list_date": "2025-02-24",
            }
        ]
    }
    assert match_bronze_ticker("SNDK", dt.date(2016, 2, 1), "SanDisk Corporation", index) is None
    assert match_bronze_ticker("SNDK", dt.date(2025, 12, 1), "Sandisk", index) is not None


def test_match_bronze_ticker_rejects_single_low_similarity_or_unbounded_empty_name() -> None:
    index = {
        "PARA": [
            {
                "ticker": "PARA",
                "name": "Parabolic Technologies, Inc.",
                "composite_figi": "BBG00YG9XLK3",
                "cik": "0001800000",
                "active": True,
            }
        ]
    }
    assert match_bronze_ticker("PARA", dt.date(2023, 1, 1), "Paramount Global", index) is None
    assert match_bronze_ticker("PARA", dt.date(2023, 1, 1), "", index) is None
    hit = match_bronze_ticker("PARA", dt.date(2023, 1, 1), "Parabolic Technologies", index)
    assert hit is not None and hit["composite_figi"] == "BBG00YG9XLK3"


def test_match_bronze_ticker_blank_list_date_requires_prior_delisted() -> None:
    # Prior delisted before as_of_iso -> active blank-list_date successor matches.
    with_prior = {
        "SNDK": [
            {
                "ticker": "SNDK",
                "name": "Old SanDisk",
                "composite_figi": "BBG_OLD",
                "cik": "0001000180",
                "active": False,
                "delisted_utc": "2016-05-12T04:00:00Z",
            },
            {
                "ticker": "SNDK",
                "name": "New SanDisk",
                "composite_figi": "BBG_NEW",
                "cik": "0002023554",
                "active": True,
            },
        ]
    }
    hit = match_bronze_ticker("SNDK", dt.date(2024, 2, 1), "", with_prior)
    assert hit is not None and hit["composite_figi"] == "BBG_NEW"

    # Duplicate active record or future-listed candidate only -> must still return None.
    with_dup_only = {
        "PARA": [
            {
                "ticker": "PARA",
                "composite_figi": "BBG_PARA",
                "cik": "0001800000",
                "active": True,
            },
            {
                "ticker": "PARA",
                "composite_figi": "BBG_PARA",
                "cik": "0001800000",
                "active": True,
            },
        ]
    }
    assert match_bronze_ticker("PARA", dt.date(2023, 1, 1), "", with_dup_only) is None

    with_future_only = {
        "PARA": [
            {
                "ticker": "PARA",
                "composite_figi": "BBG_PARA",
                "cik": "0001800000",
                "active": True,
            },
            {
                "ticker": "PARA",
                "composite_figi": "BBG_FUTURE",
                "cik": "0001999999",
                "active": False,
                "list_date": "2024-06-01",
            },
        ]
    }
    assert match_bronze_ticker("PARA", dt.date(2023, 1, 1), "", with_future_only) is None


