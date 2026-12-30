"""FIGI resolution helpers backed by OpenFIGI or offline Massive Bronze tickers.

Resolution runs strictly offline from `refdata build`: `resolve_universe_figis`
populates missing `composite_figi`, `share_class_figi`, and `cik` columns directly inside
`seeds/<universe>/memberships.csv` so builds remain fast, reproducible, and free of
runtime API calls. All Massive API access is centralized in `apps/massive-ingest`;
`--source massive` consumes `<massive_uri>/bronze/reference/tickers.json` offline.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import os
import re
import time
import urllib.error
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any

from forup_lake.paths import massive_reference_tickers_rel_path, resolve_lake_uris
from forup_lake.storage import StorageBackend, create_storage_backend

from refdata.build import MEMBERSHIPS_CSV_COLUMNS, load_universe_seed

OPENFIGI_URL = "https://api.openfigi.com/v3/mapping"
TICKERS_BRONZE_REL_PATH = massive_reference_tickers_rel_path()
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
        tokens.append(tok)
    if len(tokens) >= 2 and tokens[-1] in {"A", "B", "C"}:
        tokens.pop()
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
        exch_code = str(cand.get("exchCode") or "").strip().upper()
        if exch_code and exch_code != "US":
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


def load_bronze_tickers_index(
    massive_storage: StorageBackend,
) -> dict[str, list[dict[str, Any]]]:
    """Load `<massive_uri>/bronze/reference/tickers.json` indexed by uppercase ticker."""
    raw = massive_storage.read_text(TICKERS_BRONZE_REL_PATH)
    if raw is None:
        target = massive_storage.uri_for(TICKERS_BRONZE_REL_PATH)
        raise FileNotFoundError(
            f"Bronze tickers reference not found at {target}. "
            "Run `massive-ingest sync-reference --datasets reference/tickers_v3` first."
        )
    payload = json.loads(raw)
    results = payload.get("results") if isinstance(payload, dict) else payload
    if not isinstance(results, list):
        raise ValueError(f"Unexpected Bronze tickers payload at {TICKERS_BRONZE_REL_PATH}")

    index: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in results:
        if not isinstance(item, dict):
            continue
        ticker = str(item.get("ticker") or "").strip().upper()
        if not ticker:
            continue
        index[ticker].append(item)
    return dict(index)


def match_bronze_ticker(
    symbol: str,
    as_of_date: dt.date | str,
    company_name: str,
    tickers_by_symbol: dict[str, list[dict[str, Any]]],
) -> dict[str, str] | None:
    """Resolve `(symbol, as_of_date, company_name)` offline from Bronze tickers."""
    as_of_iso = as_of_date.isoformat() if isinstance(as_of_date, dt.date) else str(as_of_date)[:10]
    sym_upper = symbol.strip().upper()
    candidates: list[dict[str, Any]] = []
    variants = dict.fromkeys(
        (sym_upper, sym_upper.replace(".", "-"), sym_upper.replace("-", "."))
    )
    for variant in variants:
        candidates.extend(tickers_by_symbol.get(variant, ()))
    if not candidates:
        return None
    seed_class = extract_share_class(company_name) if company_name.strip() else None
    if seed_class:
        candidates = [
            rec
            for rec in candidates
            if not (
                (cand_class := extract_share_class(str(rec.get("name") or "")))
                and cand_class != seed_class
            )
        ]
        if not candidates:
            return None

    def _rank(rec: dict[str, Any]) -> tuple[int, float, int, int, int]:
        delisted_raw = str(rec.get("delisted_utc") or "").strip()
        delisted_date = delisted_raw[:10] if len(delisted_raw) >= 10 else ""
        list_raw = str(rec.get("list_date") or "").strip()
        list_date = list_raw[:10] if len(list_raw) >= 10 else ""
        is_active = bool(rec.get("active", False))

        # Strong date-window check: prefer records alive on `as_of_iso`.
        date_ok = 1
        if delisted_date and delisted_date < as_of_iso:
            date_ok = 0
        if list_date and list_date > as_of_iso:
            date_ok = 0

        name_score = (
            score_name_match(company_name, str(rec.get("name") or ""))
            if company_name.strip()
            else 0.0
        )
        has_figi = 1 if str(rec.get("composite_figi") or "").strip() else 0
        active_score = 1 if is_active else 0
        # Prefer tightest delisted_date >= as_of_iso (or active if no delisted_date).
        delisted_digits = delisted_date.replace("-", "")
        recency = (
            -int(delisted_digits)
            if (len(delisted_digits) == 8 and delisted_digits.isdigit())
            else 0
        )
        return (date_ok, round(name_score, 4), has_figi, active_score, recency)

    ranked = sorted(candidates, key=_rank, reverse=True)
    # Refuse to guess between distinct historical entities sharing a ticker symbol.
    best = ranked[0]
    top_rank = _rank(best)
    if top_rank[0] == 0:
        return None
    best_figi = str(best.get("composite_figi") or "").strip()
    best_cik = str(best.get("cik") or "").strip()
    if not (best_figi or best_cik):
        return None
    if company_name.strip():
        if top_rank[1] < 0.45:
            return None
        if len(ranked) > 1:
            second_rank = _rank(ranked[1])
            distinct_ids = {
                (str(r.get("composite_figi") or "").strip(), str(r.get("cik") or "").strip())
                for r in ranked
            }
            if len(distinct_ids) > 1 and top_rank[0] == second_rank[0]:
                if (top_rank[1] - second_rank[1]) < 0.12:
                    return None
    else:
        best_list_date = str(best.get("list_date") or "").strip()
        best_delisted = str(best.get("delisted_utc") or "").strip()
        other_alive = False
        if len(ranked) > 1:
            alive_ids = {
                (str(r.get("composite_figi") or "").strip(), str(r.get("cik") or "").strip())
                for r in ranked
                if _rank(r)[0] == top_rank[0]
                and (str(r.get("composite_figi") or "").strip() or str(r.get("cik") or "").strip())
            }
            if len(alive_ids) > 1:
                return None
            other_alive = any(
                r is not best
                and _rank(r)[0] == top_rank[0]
                and (
                    str(r.get("composite_figi") or "").strip(),
                    str(r.get("cik") or "").strip(),
                )
                != (best_figi, best_cik)
                for r in ranked
            )
        has_prior_delisted = any(
            str(r.get("delisted_utc") or "").strip()[:10]
            and str(r.get("delisted_utc") or "").strip()[:10] < as_of_iso
            for r in ranked
            if r is not best
        )
        if (
            bool(best.get("active", False))
            and not best_list_date
            and not best_delisted
            and (not has_prior_delisted or other_alive)
        ):
            return None

    return {
        "composite_figi": best_figi,
        "share_class_figi": str(best.get("share_class_figi") or "").strip(),
        "cik": best_cik,
        "matched_name": str(best.get("name") or ""),
        "source": "massive" if best_figi else "massive_cik_only",
    }


def _midpoint_date(valid_from: dt.date, valid_to: dt.date | None, fallback_end: dt.date) -> dt.date:
    end = valid_to if valid_to is not None else fallback_end
    if end <= valid_from:
        return valid_from
    return valid_from + dt.timedelta(days=(end - valid_from).days // 2)


def _write_memberships_csv(path: Path, rows: list[dict[str, str]]) -> None:
    import threading

    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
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
    massive_uri: str | Path | None = None,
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
            "composite_figi": iv.composite_figi or "",
            "share_class_figi": iv.share_class_figi or "",
            "cik": iv.cik or "",
            "name": iv.name,
        }
        if resume and (iv.composite_figi or iv.cik):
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
                    rows_by_key[key]["composite_figi"] = str(match.get("compositeFIGI") or "")
                    rows_by_key[key]["share_class_figi"] = str(match.get("shareClassFIGI") or "")
            _write_memberships_csv(csv_path, list(rows_by_key.values()))
            if batch_start + batch_size < len(pending) and delay > 0:
                time.sleep(delay)
    else:
        resolved_massive = (
            str(massive_uri) if massive_uri is not None else resolve_lake_uris().massive_uri
        )
        massive_storage = create_storage_backend(resolved_massive)
        tickers_index = load_bronze_tickers_index(massive_storage)
        for iv in pending:
            key = (iv.symbol, iv.valid_from.isoformat())
            mid = _midpoint_date(iv.valid_from, iv.valid_to, cov_end)
            match = match_bronze_ticker(iv.symbol, mid, iv.name, tickers_index)
            if match is not None:
                if match["composite_figi"]:
                    rows_by_key[key]["composite_figi"] = match["composite_figi"]
                    rows_by_key[key]["share_class_figi"] = match["share_class_figi"]
                if match["cik"]:
                    rows_by_key[key]["cik"] = match["cik"]
        _write_memberships_csv(csv_path, list(rows_by_key.values()))

    resolved_count = sum(1 for r in rows_by_key.values() if r["composite_figi"])
    unresolved_sample = [
        (r["symbol"], r["valid_from"], r["name"])
        for r in sorted(rows_by_key.values(), key=lambda x: (x["symbol"], x["valid_from"]))
        if not r["composite_figi"]
    ][:25]

    return ResolutionSummary(
        total_intervals=len(rows_by_key),
        resolved=resolved_count,
        skipped_existing=skipped_existing,
        unresolved=len(rows_by_key) - resolved_count,
        output_path=csv_path,
        unresolved_sample=unresolved_sample,
    )
