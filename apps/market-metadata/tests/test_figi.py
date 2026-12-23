"""Unit tests for OpenFIGI and Massive FIGI resolution helpers."""

from __future__ import annotations

import datetime as dt
import io
import json
from unittest.mock import patch

from market_metadata.figi import (
    extract_share_class,
    resolve_massive_ticker,
    resolve_openfigi_batch,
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


def test_resolve_massive_ticker_parses_mock_response() -> None:
    fake_payload = {
        "results": [
            {
                "ticker": "FB",
                "name": "Meta Platforms, Inc.",
                "composite_figi": "BBG000MM2P62",
                "share_class_figi": "BBG001SQC7X5",
                "cik": "0001326801",
            }
        ]
    }
    captured_headers: dict[str, str] = {}

    def _fake_urlopen(req: object, timeout: float = 20.0) -> _FakeHTTPResponse:
        del timeout
        captured_headers.update(dict(req.header_items()))  # type: ignore[attr-defined]
        assert "apiKey" not in req.full_url  # type: ignore[attr-defined]
        return _FakeHTTPResponse(fake_payload)

    with patch("urllib.request.urlopen", side_effect=_fake_urlopen):
        out = resolve_massive_ticker("FB", dt.date(2020, 6, 1), api_key="test-key")
    assert captured_headers.get("Authorization") == "Bearer test-key"
    assert out is not None
    assert out["composite_figi"] == "BBG000MM2P62"
    assert out["cik"] == "0001326801"
    assert out["source"] == "massive"


def test_resolve_massive_ticker_preserves_cik_only_match() -> None:
    fake_payload = {
        "results": [
            {
                "ticker": "DOW",
                "name": "DOW CHEMICAL CO COM",
                "cik": "0000029915",
            }
        ]
    }
    with patch("urllib.request.urlopen", return_value=_FakeHTTPResponse(fake_payload)):
        out = resolve_massive_ticker("DOW", dt.date(2016, 6, 1), api_key="test-key")
    assert out is not None
    assert out["composite_figi"] == ""
    assert out["cik"] == "0000029915"
    assert out["source"] == "massive_cik_only"
