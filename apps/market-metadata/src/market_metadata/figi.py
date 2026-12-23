"""FIGI resolution helpers backed by OpenFIGI (default) or Massive Reference API.

Resolution runs strictly offline from `market-metadata build`: `resolve_universe_figis`
populates missing `instrument_id`, `share_class_figi`, and `cik` columns directly inside
`seeds/<universe>/memberships.csv` so builds remain fast, reproducible, and free of
runtime API calls.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from difflib import SequenceMatcher
from pathlib import Path

from market_metadata.build import MEMBERSHIPS_CSV_COLUMNS, load_universe_seed

OPENFIGI_URL = "https://api.openfigi.com/v3/mapping"
ALLOWED_SECURITY_TYPES = {"Common Stock", "REIT", "Depositary Receipt"}
PREFERRED_SECURITY_TYPES = {"Common Stock", "REIT"}

_SHARE_CLASS_RE = re.compile(
    r"\b(?:class|cl|series|ser)\.?\s*[-/]?\s*([abc])\b",
    re.IGNORECASE,
)
_PAREN_NOTE_RE = re.compile(r"\((?:now|formerly)\b[^)]*\)", re.IGNORECASE)
_TOKEN_ABBREVS = {
    "INTL": "INTERNATIONAL",
    "TECH": "TECHNOLOGIES",
    "TECHNOLOGY": "TECHNOLOGIES",
    "MFG": "MANUFACTURING",
    "SYS": "SYSTEMS",
    "SVCS": "SERVICES",
    "SVC": "SERVICES",
    "FINL": "FINANCIAL",
    "PROP": "PROPERTIES",
    "PROPERTY": "PROPERTIES",
    "HLTH": "HEALTH",
    "HLTHCARE": "HEALTHCARE",
    "ELEC": "ELECTRIC",
    "COMM": "COMMUNICATIONS",
    "COMMUNICATION": "COMMUNICATIONS",
    "NATL": "NATIONAL",
    "AMER": "AMERICAN",
    "MGMT": "MANAGEMENT",
    "INDUS": "INDUSTRIES",
    "INDUSTRIAL": "INDUSTRIES",
    "PHARM": "PHARMACEUTICALS",
    "PHARMA": "PHARMACEUTICALS",
    "PHARMACEUTICAL": "PHARMACEUTICALS",
    "LABS": "LABORATORIES",
    "LAB": "LABORATORIES",
    "ENTMT": "ENTERTAINMENT",
    "RES": "RESOURCES",
    "RLTY": "REALTY",
    "TR": "TRUST",
    "HLDGS": "HOLDINGS",
    "HLDG": "HOLDINGS",
    "CORP": "CORPORATION",
    "COS": "COMPANIES",
    "COMPANY": "COMPANY",
    "COM": "COMMON",
    "N": "NEW",
}
_STOP_TOKENS = {
    "THE",
    "OF",
    "AND",
    "INC",
    "INCORPORATED",
    "CORPORATION",
    "CO",
    "COMPANY",
    "COMPANIES",
    "LTD",
    "LIMITED",
    "PLC",
    "NV",
    "SA",
    "SE",
    "AG",
    "LP",
    "LLC",
    "HOLDING",
    "HOLDINGS",
    "GROUP",
    "GRP",
    "TRUST",
    "REIT",
    "COMMON",
    "STOCK",
    "SHARES",
    "ORD",
    "ORDINARY",
    "ADR",
    "NEW",
    "DE",
    "DEL",
    "US",
    "USA",
    "CLASS",
    "CL",
    "SERIES",
    "SER",
}


@dataclass(frozen=True)
class ResolutionSummary:
    """Counts and sample unresolved entries returned by `resolve_universe_figis`."""

    total_intervals: int
    resolved: int
    skipped_existing: int
    unresolved: int
    output_path: Path
    unresolved_sample: list[tuple[str, str, str]]


def to_openfigi_ticker(symbol: str) -> str:
    """Convert dot-notation US tickers (`BRK.B`) to OpenFIGI slash format (`BRK/B`)."""
    return symbol.strip().upper().replace(".", "/")


def extract_share_class(name: str) -> str | None:
    """Extract normalized share class letter (`'A'`, `'B'`, or `'C'`) if declared."""
    match = _SHARE_CLASS_RE.search(name or "")
    return match.group(1).upper() if match else None


def normalize_company_name(name: str) -> str:
    """Normalize a company name for fuzzy matching across seed and vendor labels."""
    cleaned = _PAREN_NOTE_RE.sub(" ", name or "")
    cleaned = _SHARE_CLASS_RE.sub(" ", cleaned)
    cleaned = cleaned.replace("&", " AND ")
    cleaned = re.sub(r"[^A-Za-z0-9]+", " ", cleaned).upper()
    tokens: list[str] = []
    for raw_tok in cleaned.split():
        tok = _TOKEN_ABBREVS.get(raw_tok, raw_tok)
        if tok in _STOP_TOKENS:
            continue
        if len(tok) == 1 and tok in {"A", "B", "C"} and tokens:
            continue
        tokens.append(tok)
    return " ".join(tokens)


def score_name_match(seed_name: str, figi_name: str) -> float:
    """Compute a similarity score in `[0.0, 1.0]` between seed and OpenFIGI names."""
    norm_seed = normalize_company_name(seed_name)
    norm_figi = normalize_company_name(figi_name)
    if not norm_seed or not norm_figi:
        return 0.0
    if norm_seed == norm_figi:
        return 1.0

    seed_tokens = norm_seed.split()
    figi_tokens = norm_figi.split()
    seed_set = set(seed_tokens)
    figi_set = set(figi_tokens)
    overlap = len(seed_set & figi_set)
    jaccard = overlap / len(seed_set | figi_set) if (seed_set | figi_set) else 0.0
    seed_cov = overlap / len(seed_set) if seed_set else 0.0
    seq_ratio = SequenceMatcher(None, norm_seed, norm_figi).ratio()

    compact_seed = norm_seed.replace(" ", "")
    compact_figi = norm_figi.replace(" ", "")
    compact_ratio = SequenceMatcher(None, compact_seed, compact_figi).ratio()
    prefix_bonus = 0.0
    if len(compact_seed) >= 3 and (
        compact_figi.startswith(compact_seed) or compact_seed.startswith(compact_figi)
    ):
        prefix_bonus = 0.20

    base = max(seq_ratio, compact_ratio, 0.55 * seed_cov + 0.45 * jaccard)
    score = min(1.0, base + prefix_bonus)

    seed_class = extract_share_class(seed_name)
    figi_class = extract_share_class(figi_name)
    if seed_class and figi_class and seed_class != figi_class:
        return 0.0
    if seed_class and not figi_class:
        score = max(0.0, score - 0.15)
    return score


def select_best_openfigi_candidate(
    seed_name: str,
    candidates: list[dict],
    min_score: float = 0.45,
) -> dict | None:
    """Choose the best verified OpenFIGI candidate, or `None` if ambiguous/low-confidence."""
    seed_class = extract_share_class(seed_name)
    best_by_figi: dict[str, tuple[float, int, dict]] = {}

    for cand in candidates:
        if cand.get("marketSector") != "Equity":
            continue
        sec_type2 = cand.get("securityType2")
        if sec_type2 not in ALLOWED_SECURITY_TYPES:
            continue
        comp_figi = (cand.get("compositeFIGI") or "").strip()
        if not comp_figi:
            continue
        cand_name = str(cand.get("name") or "")
        cand_class = extract_share_class(cand_name)
        if seed_class and cand_class and seed_class != cand_class:
            continue

        score = score_name_match(seed_name, cand_name)
        if score < min_score:
            continue
        seed_tokens = set(normalize_company_name(seed_name).split())
        cand_tokens = set(normalize_company_name(cand_name).split())
        if not (seed_tokens & cand_tokens) and score < 0.60:
            continue
        type_pref = 1 if sec_type2 in PREFERRED_SECURITY_TYPES else 0
        prev = best_by_figi.get(comp_figi)
        if prev is None or (type_pref, score) > (prev[1], prev[0]):
            best_by_figi[comp_figi] = (score, type_pref, cand)

    if not best_by_figi:
        return None

    ranked = sorted(
        best_by_figi.values(),
        key=lambda item: (item[1], item[0]),
        reverse=True,
    )
    if len(ranked) >= 2:
        top_score, top_pref, _ = ranked[0]
        sec_score, sec_pref, _ = ranked[1]
        if top_pref == sec_pref and (top_score - sec_score) < 0.12:
            # Ambiguous tie between distinct composite FIGIs.
            return None
    return ranked[0][2]


def resolve_openfigi_batch(
    items: list[dict],
    api_key: str | None = None,
    timeout: float = 20.0,
    max_retries: int = 5,
) -> list[dict]:
    """POST one batch of jobs to OpenFIGI `/v3/mapping`, retrying HTTP 429 with backoff."""
    if not items:
        return []
    payload = json.dumps(items).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["X-OPENFIGI-APIKEY"] = api_key

    attempt = 0
    while True:
        req = urllib.request.Request(OPENFIGI_URL, data=payload, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                parsed = json.loads(raw)
                if not isinstance(parsed, list):
                    raise RuntimeError(f"Unexpected OpenFIGI response type: {type(parsed)}")
                return parsed
        except urllib.error.HTTPError as exc:
            if exc.code == 429 and attempt < max_retries:
                retry_after = exc.headers.get("Retry-After")
                if retry_after:
                    try:
                        sleep_s = float(retry_after)
                    except ValueError:
                        sleep_s = min(60.0, 4.0 * (2**attempt))
                else:
                    sleep_s = min(60.0, 4.0 * (2**attempt))
                attempt += 1
                time.sleep(max(1.0, sleep_s))
                continue
            body = exc.read().decode("utf-8", errors="replace")[:300]
            raise RuntimeError(f"OpenFIGI HTTP {exc.code}: {body}") from exc


def resolve_massive_ticker(
    symbol: str,
    as_of_date: dt.date,
    api_key: str,
    base_url: str = "https://api.massive.com",
    timeout: float = 20.0,
    max_retries: int = 5,
) -> dict | None:
    """Lookup a ticker on Massive `/v3/reference/tickers` at `as_of_date`."""
    headers = {"Authorization": f"Bearer {api_key}"}
    for active_flag in ("true", "false"):
        params = urllib.parse.urlencode(
            {
                "ticker": symbol,
                "date": as_of_date.isoformat(),
                "market": "stocks",
                "active": active_flag,
                "limit": 10,
            }
        )
        url = f"{base_url.rstrip('/')}/v3/reference/tickers?{params}"
        attempt = 0
        while True:
            req = urllib.request.Request(url, headers=headers, method="GET")
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                break
            except urllib.error.HTTPError as exc:
                if exc.code == 429 and attempt < max_retries:
                    retry_after = exc.headers.get("Retry-After")
                    if retry_after:
                        try:
                            sleep_s = float(retry_after)
                        except ValueError:
                            sleep_s = min(60.0, 4.0 * (2**attempt))
                    else:
                        sleep_s = min(60.0, 4.0 * (2**attempt))
                    attempt += 1
                    time.sleep(max(1.0, sleep_s))
                    continue
                body = exc.read().decode("utf-8", errors="replace")[:300]
                raise RuntimeError(f"Massive HTTP {exc.code}: {body}") from exc

        results = payload.get("results") or []
        exact = [r for r in results if str(r.get("ticker", "")).upper() == symbol.upper()]
        if exact:
            match = exact[0]
            comp_figi = str(match.get("composite_figi") or "")
            cik = str(match.get("cik") or "")
            if comp_figi or cik:
                return {
                    "composite_figi": comp_figi,
                    "share_class_figi": str(match.get("share_class_figi") or ""),
                    "cik": cik,
                    "matched_name": str(match.get("name") or ""),
                    "source": "massive" if comp_figi else "massive_cik_only",
                }
    return None


def _midpoint_date(valid_from: dt.date, valid_to: dt.date | None, fallback_end: dt.date) -> dt.date:
    end = valid_to if valid_to is not None else fallback_end
    if end <= valid_from:
        return valid_from
    return valid_from + dt.timedelta(days=(end - valid_from).days // 2)


def _write_memberships_csv(path: Path, rows: list[dict[str, str]]) -> None:
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    try:
        with tmp.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=MEMBERSHIPS_CSV_COLUMNS,
                lineterminator="\n",
            )
            writer.writeheader()
            for row in sorted(rows, key=lambda r: (r["symbol"], r["valid_from"])):
                writer.writerow(row)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def resolve_universe_figis(
    seed_dir: Path,
    source: str = "openfigi",
    *,
    resume: bool = True,
    limit: int | None = None,
    sleep_seconds: float | None = None,
    api_key: str | None = None,
) -> ResolutionSummary:
    """Resolve missing FIGI/CIK fields directly in `seed_dir/memberships.csv`."""
    if source not in {"openfigi", "massive"}:
        raise ValueError(f"Unsupported FIGI source {source!r}; expected 'openfigi' or 'massive'")

    _uid, intervals, _cov_start, cov_end, _files = load_universe_seed(seed_dir)
    csv_path = seed_dir / "memberships.csv"

    rows_by_key: dict[tuple[str, str], dict[str, str]] = {}
    pending = []
    skipped_existing = 0

    for iv in intervals:
        key = (iv.symbol, iv.valid_from.isoformat())
        rows_by_key[key] = {
            "symbol": iv.symbol,
            "valid_from": iv.valid_from.isoformat(),
            "valid_to": iv.valid_to.isoformat() if iv.valid_to is not None else "",
            "instrument_id": iv.instrument_id or "",
            "share_class_figi": iv.share_class_figi or "",
            "cik": iv.cik or "",
            "name": iv.name,
        }
        if resume and (iv.instrument_id or iv.cik):
            skipped_existing += 1
            continue
        pending.append(iv)

    if limit is not None:
        pending = pending[: max(0, limit)]

    if source == "openfigi":
        resolved_key = api_key if api_key is not None else os.environ.get("OPENFIGI_API_KEY")
        batch_size = 100 if resolved_key else 10
        delay = (
            sleep_seconds
            if sleep_seconds is not None
            else (0.35 if resolved_key else 2.6)
        )
        for batch_start in range(0, len(pending), batch_size):
            batch = pending[batch_start : batch_start + batch_size]
            jobs = [
                {
                    "idType": "TICKER",
                    "idValue": to_openfigi_ticker(iv.symbol),
                    "exchCode": "US",
                    "marketSecDes": "Equity",
                    "includeUnlistedEquities": True,
                }
                for iv in batch
            ]
            responses = resolve_openfigi_batch(jobs, api_key=resolved_key)
            for iv, resp in zip(batch, responses, strict=False):
                key = (iv.symbol, iv.valid_from.isoformat())
                candidates = resp.get("data") if isinstance(resp, dict) else None
                match = (
                    select_best_openfigi_candidate(iv.name, candidates)
                    if isinstance(candidates, list)
                    else None
                )
                if match is not None:
                    rows_by_key[key]["instrument_id"] = str(match.get("compositeFIGI") or "")
                    rows_by_key[key]["share_class_figi"] = str(match.get("shareClassFIGI") or "")
            _write_memberships_csv(csv_path, list(rows_by_key.values()))
            if batch_start + batch_size < len(pending) and delay > 0:
                time.sleep(delay)
    else:
        resolved_key = api_key if api_key is not None else os.environ.get("MASSIVE_API_KEY")
        if not resolved_key:
            raise RuntimeError("MASSIVE_API_KEY must be set when using --source massive")
        delay = sleep_seconds if sleep_seconds is not None else 0.1
        for iv in pending:
            key = (iv.symbol, iv.valid_from.isoformat())
            mid = _midpoint_date(iv.valid_from, iv.valid_to, cov_end)
            match = resolve_massive_ticker(iv.symbol, mid, api_key=resolved_key)
            if match is not None:
                if match["composite_figi"]:
                    rows_by_key[key]["instrument_id"] = match["composite_figi"]
                    rows_by_key[key]["share_class_figi"] = match["share_class_figi"]
                if match["cik"]:
                    rows_by_key[key]["cik"] = match["cik"]
            _write_memberships_csv(csv_path, list(rows_by_key.values()))
            if delay > 0:
                time.sleep(delay)

    resolved_count = sum(1 for r in rows_by_key.values() if r["instrument_id"])
    unresolved_sample = [
        (r["symbol"], r["valid_from"], r["name"])
        for r in sorted(rows_by_key.values(), key=lambda x: (x["symbol"], x["valid_from"]))
        if not r["instrument_id"]
    ][:25]

    return ResolutionSummary(
        total_intervals=len(rows_by_key),
        resolved=resolved_count,
        skipped_existing=skipped_existing,
        unresolved=len(rows_by_key) - resolved_count,
        output_path=csv_path,
        unresolved_sample=unresolved_sample,
    )
