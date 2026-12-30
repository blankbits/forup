"""Stock splits normalization, offline FIGI resolution, and daily-bar validation.

Strict vendor-raw lineage (all Massive API access lives exclusively in `apps/massive-ingest`):
1. Read untouched Bronze stock splits JSON fetched by `massive-ingest sync-reference`:
       <massive_uri>/bronze/reference/splits.json
2. Normalize, resolve each split to a canonical `composite_figi` (using
   `universe_memberships.parquet` point-in-time intervals first, then unambiguous
   warm-up ticker lookup, and optional offline `bronze/reference/tickers.json` fallback),
   validate against unadjusted `day_aggs_v1` overnight price jumps, and publish:
       <refdata_uri>/silver/splits.parquet
3. Update `<refdata_uri>/_meta/manifest.json` with `tables.splits` and summary stats.

PIT adjustment contract for downstream pipelines:
- Given target `trading_date` T and prior trading date d < T:
    price_adj(d -> T) = PRODUCT(price_factor for splits where d < execution_date <= T)
    vol_adj(d -> T)   = PRODUCT(volume_factor for splits where d < execution_date <= T)
- `vendor_historical_adjustment_factor` is retained strictly for audit/reconciliation
  and is NEVER used directly for PIT baseline adjustment.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import math
import tempfile
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import duckdb
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import parquet_copy_options, quote_sql_str
from forup_lake.paths import (
    massive_reference_splits_rel_path,
    refdata_splits_rel_path,
    resolve_lake_uris,
)
from forup_lake.storage import StorageBackend, create_storage_backend, verify_local_parquet

from refdata._common import (
    DAY_AGGS_REL_PREFIX,
    stage_day_aggs_paths,
)
from refdata._common import list_day_aggs_files as _list_day_aggs_files
from refdata.build import MANIFEST_REL_PATH, MEMBERSHIPS_REL_PATH
from refdata.figi import (
    TICKERS_BRONZE_REL_PATH,
    load_bronze_tickers_index,
    match_bronze_ticker,
)

SPLITS_BRONZE_REL_PATH = massive_reference_splits_rel_path()
SPLITS_SILVER_REL_PATH = refdata_splits_rel_path()
SPLITS_SCHEMA_VERSION = 1
LOGGER = logging.getLogger(__name__)

__all__ = [
    "DAY_AGGS_REL_PREFIX",
    "SPLITS_BRONZE_REL_PATH",
    "SPLITS_SILVER_REL_PATH",
    "SPLITS_SCHEMA_VERSION",
    "NormalizedSplit",
    "SplitsSyncResult",
    "SplitsValidationReport",
    "SplitValidationFinding",
    "sync_splits",
    "validate_splits",
]

DEFAULT_JUMP_TOLERANCE = 1.25  # +/-25% overnight move tolerance on split execution_date
DEFAULT_SMALL_RATIO_LO = 0.95
DEFAULT_SMALL_RATIO_HI = 1.05
DEFAULT_UNEXPLAINED_DROP = 0.60
DEFAULT_UNEXPLAINED_JUMP = 1.80
DEFAULT_WARMUP_CALENDAR_DAYS = 120
MAX_OVERNIGHT_GAP_CALENDAR_DAYS = 10

DEFAULT_KNOWN_NON_SPLIT_JUMPS_PATH = (
    Path(__file__).resolve().parents[2] / "seeds" / "known_non_split_jumps.json"
)


@dataclass(frozen=True)
class KnownNonSplitJump:
    """Reviewed corporate event or market shock that explains a large overnight price move."""

    ticker: str
    composite_figi: str
    date: dt.date
    category: str
    reason: str
    reviewed_date: str


def load_known_non_split_jumps(
    path: Path | None = None,
) -> dict[tuple[str, dt.date], KnownNonSplitJump]:
    """Load reviewed non-split jump events keyed by `(TICKER, date)`."""
    target = path if path is not None else DEFAULT_KNOWN_NON_SPLIT_JUMPS_PATH
    if not target.is_file():
        return {}
    raw = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError(f"Expected JSON list in {target}")
    entries: dict[tuple[str, dt.date], KnownNonSplitJump] = {}
    for item in raw:
        ticker = str(item["ticker"]).strip().upper()
        day = dt.date.fromisoformat(str(item["date"]).strip())
        figi = str(item.get("composite_figi") or "").strip()
        entries[(ticker, day)] = KnownNonSplitJump(
            ticker=ticker,
            composite_figi=figi,
            date=day,
            category=str(item["category"]).strip(),
            reason=str(item["reason"]).strip(),
            reviewed_date=str(item.get("reviewed_date") or "").strip(),
        )
    return entries


@dataclass(frozen=True)
class NormalizedSplit:
    """One normalized corporate split record ready for Silver Parquet publication."""

    split_id: str
    composite_figi: str | None
    ticker: str
    execution_date: dt.date
    split_from: float
    split_to: float
    split_ratio: float
    price_factor: float
    volume_factor: float
    adjustment_type: str
    vendor_historical_adjustment_factor: float | None
    figi_resolution_source: str
    validation_status: str
    observed_price_jump_ratio: float | None
    source: str = "massive"


@dataclass(frozen=True)
class SplitValidationFinding:
    """Discrepancy identified during two-way validation against unadjusted `day_aggs_v1`."""

    # "ratio_mismatch" | "off_by_one_date" | "unexplained_jump" | "allowlisted_non_split_jump"
    kind: str
    is_error: bool
    ticker: str
    composite_figi: str | None
    date: str
    expected_price_factor: float | None
    observed_ratio: float | None
    detail: str


@dataclass(frozen=True)
class SplitsValidationReport:
    """Two-way validation report for splits against unadjusted `day_aggs_v1`."""

    universe_id: str
    bar_start_date: str | None
    bar_end_date: str | None
    bar_days_scanned: int
    splits_checked: int
    verified_count: int
    verified_small_ratio_count: int
    unverified_no_bars_count: int
    mismatch_count: int
    unexplained_jumps: list[SplitValidationFinding]
    mismatches: list[SplitValidationFinding]
    allowlisted_jumps: list[SplitValidationFinding] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.mismatches and not self.unexplained_jumps

    def to_dict(self) -> dict[str, Any]:
        return {
            "universe_id": self.universe_id,
            "ok": self.ok,
            "bar_start_date": self.bar_start_date,
            "bar_end_date": self.bar_end_date,
            "bar_days_scanned": self.bar_days_scanned,
            "splits_checked": self.splits_checked,
            "verified_count": self.verified_count,
            "verified_small_ratio_count": self.verified_small_ratio_count,
            "unverified_no_bars_count": self.unverified_no_bars_count,
            "mismatch_count": self.mismatch_count,
            "allowlisted_jump_count": len(self.allowlisted_jumps),
            "mismatches": [asdict(f) for f in self.mismatches],
            "unexplained_jumps": [asdict(f) for f in self.unexplained_jumps],
            "allowlisted_jumps": [asdict(f) for f in self.allowlisted_jumps],
        }


@dataclass(frozen=True)
class SplitsSyncResult:
    """Output summary returned by `sync_splits`."""

    bronze_uri: str
    silver_uri: str
    manifest_uri: str
    bronze_sha256: str
    total_records: int
    figi_resolved_count: int
    in_scope_count: int
    validation: SplitsValidationReport | None


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _parse_optional_float(value: object) -> float | None:
    if value is None or value == "":
        return None
    val = float(value) if isinstance(value, (int, float, str)) else float(str(value))
    if not math.isfinite(val):
        return None
    return val


def _load_memberships_for_resolution(
    refdata_storage: StorageBackend,
) -> list[tuple[str, str, dt.date, dt.date | None, str | None, str | None]]:
    """Read `(universe_id, ticker, valid_from, valid_to, composite_figi, cik)` rows."""
    if not refdata_storage.exists(MEMBERSHIPS_REL_PATH):
        raise FileNotFoundError(
            f"Missing universe memberships at {refdata_storage.uri_for(MEMBERSHIPS_REL_PATH)}. "
            "Run `refdata build` first."
        )
    with tempfile.TemporaryDirectory(prefix="refdata_splits_ref_") as tmpdir:
        local_parquet = Path(tmpdir) / "universe_memberships.parquet"
        refdata_storage.download_file(MEMBERSHIPS_REL_PATH, local_parquet)
        con = duckdb.connect(database=":memory:")
        try:
            rows = con.execute(
                """
                SELECT universe_id, ticker, valid_from, valid_to, composite_figi, cik
                FROM read_parquet(?)
                ORDER BY universe_id, ticker, valid_from
                """,
                [str(local_parquet)],
            ).fetchall()
        finally:
            con.close()
    return [
        (
            str(r[0]).upper(),
            str(r[1]).upper(),
            r[2] if isinstance(r[2], dt.date) else dt.date.fromisoformat(str(r[2])),
            (
                None
                if r[3] is None
                else (r[3] if isinstance(r[3], dt.date) else dt.date.fromisoformat(str(r[3])))
            ),
            str(r[4]).strip() if r[4] else None,
            str(r[5]).strip() if r[5] else None,
        )
        for r in rows
    ]


def _canonical_key(composite_figi: str | None, cik: str | None, ticker: str) -> str | None:
    if composite_figi:
        return composite_figi
    if cik:
        return f"CIK:{cik}:{ticker.upper()}"
    return None


_SymList = list[tuple[dt.date, dt.date | None, str | None]]
_SpanList = list[tuple[dt.date, dt.date | None]]


class _MembershipResolver:
    """Resolve `(ticker, execution_date)` to `composite_figi` and universe scope."""

    def __init__(
        self,
        rows: list[tuple[str, str, dt.date, dt.date | None, str | None, str | None]],
        *,
        universe_id: str = "SP500",
        warmup_calendar_days: int = DEFAULT_WARMUP_CALENDAR_DAYS,
    ) -> None:
        self.universe_id = universe_id.upper()
        self.warmup_delta = dt.timedelta(days=warmup_calendar_days)
        self._by_symbol: dict[str, _SymList] = defaultdict(list)
        self._by_symbol_all: dict[str, _SymList] = defaultdict(list)
        self._by_key: dict[str, _SpanList] = defaultdict(list)
        self._by_key_all: dict[str, _SpanList] = defaultdict(list)
        self._by_key_tickers: dict[str, list[tuple[dt.date, dt.date | None, str]]] = defaultdict(
            list
        )
        self._key_ciks: dict[str, set[str]] = defaultdict(set)
        self._unambiguous: dict[str, str] = {}
        sym_keys: dict[str, set[str]] = defaultdict(set)
        for uid, sym, vf, vt, iid, cik in rows:
            key = _canonical_key(iid, cik, sym)
            self._by_symbol_all[sym].append((vf, vt, key))
            if uid == self.universe_id:
                self._by_symbol[sym].append((vf, vt, key))
                if key:
                    self._by_key[key].append((vf, vt))
            if key:
                sym_keys[sym].add(key)
                self._by_key_all[key].append((vf, vt))
                self._by_key_tickers[key].append((vf, vt, sym))
                if cik:
                    self._key_ciks[key].add(cik)

        for sym, keys in sym_keys.items():
            if len(keys) == 1:
                self._unambiguous[sym] = next(iter(keys))

    def active_ticker_for_key(self, key: str, execution_date: dt.date) -> str | None:
        """Return the PIT active ticker for `key` on `execution_date` (or None)."""
        for vf, vt, sym in self._by_key_tickers.get(key, ()):
            if vf <= execution_date and (vt is None or execution_date < vt):
                return sym
        return None

    def _has_active_ticker_other_key(
        self, ticker: str, execution_date: dt.date, key: str
    ) -> bool:
        for vf, vt, other_key in self._by_symbol_all.get(ticker, ()):
            if other_key != key and vf <= execution_date and (vt is None or execution_date < vt):
                return True
        return False

    def _sibling_figi(self, ticker: str, execution_date: dt.date) -> str | None:
        """Resolve a split filed under a post-rename ticker to its unambiguous active FIGI."""
        key = self._unambiguous.get(ticker)
        if not key or self._has_active_ticker_other_key(ticker, execution_date, key):
            return None
        for vf, vt in self._by_key_all.get(key, ()):
            if (vf - self.warmup_delta) <= execution_date and (vt is None or execution_date < vt):
                return key
        return None

    def is_ticker_in_scope(
        self,
        ticker: str,
        execution_date: dt.date,
        *,
        resolved_figi: str | None = None,
    ) -> bool:
        """True if `ticker` itself is active or in warm-up (no sibling-FIGI expansion)."""
        for vf, vt, key in self._by_symbol.get(ticker, ()):
            if resolved_figi and key and key != resolved_figi:
                continue
            if execution_date < vf and key:
                active_tkr = self.active_ticker_for_key(key, execution_date)
                if active_tkr is not None and active_tkr != ticker:
                    continue
            lo = vf - self.warmup_delta
            if lo <= execution_date and (vt is None or execution_date < vt):
                return True
        return False

    def _in_warmup(self, vf: dt.date, vt: dt.date | None, d: dt.date) -> bool:
        return (vf - self.warmup_delta) <= d and (vt is None or d < vt)

    def is_in_scope(
        self,
        ticker: str,
        execution_date: dt.date,
        *,
        resolved_figi: str | None = None,
    ) -> bool:
        """True if `ticker` (or its unambiguous sibling FIGI) is active or in warm-up."""
        d, key = execution_date, resolved_figi
        if key and any(self._in_warmup(vf, vt, d) for vf, vt in self._by_key.get(key, ())):
            return True
        if self.is_ticker_in_scope(ticker, d, resolved_figi=key):
            return True
        sib = None if key else self._sibling_figi(ticker, d)
        return bool(sib and any(self._in_warmup(vf, vt, d) for vf, vt in self._by_key.get(sib, ())))

    def is_in_any_universe_scope(
        self,
        ticker: str,
        execution_date: dt.date,
        *,
        resolved_figi: str | None = None,
    ) -> bool:
        """True if `ticker` (or its unambiguous sibling FIGI) belongs to any loaded universe."""
        if resolved_figi and any(
            self._in_warmup(vf, vt, execution_date)
            for vf, vt in self._by_key_all.get(resolved_figi, ())
        ):
            return True
        for vf, vt, key in self._by_symbol_all.get(ticker, ()):
            if resolved_figi and key and key != resolved_figi:
                continue
            if execution_date < vf and key:
                active_tkr = self.active_ticker_for_key(key, execution_date)
                if active_tkr is not None and active_tkr != ticker:
                    continue
            if self._in_warmup(vf, vt, execution_date):
                return True
        return (not resolved_figi) and self._sibling_figi(ticker, execution_date) is not None

    def is_active_member(self, ticker: str, execution_date: dt.date) -> bool:
        return any(
            vf <= execution_date and (vt is None or execution_date < vt)
            for vf, vt, _key in self._by_symbol.get(ticker, ())
        )

    def _bronze_lookup(
        self,
        ticker: str,
        execution_date: dt.date,
        b_idx: dict[str, list[dict[str, Any]]] | None,
    ) -> tuple[str | None, dict[str, Any] | None]:
        if b_idx is None:
            return None, None
        m = match_bronze_ticker(ticker, execution_date.isoformat(), "", b_idx)
        if not m:
            return None, None
        cik = m.get("cik")
        k = m.get("composite_figi") or (f"CIK:{cik}:{ticker.upper()}" if cik else None)
        return k, m

    def _bronze_conflicts(
        self,
        key: str,
        m_key: str,
        match: dict[str, Any] | None,
        *,
        valid_from: dt.date | None = None,
        other_ticker: bool = False,
    ) -> bool:
        if m_key == key:
            return False
        if m_key.startswith("CIK:") == key.startswith("CIK:") or other_ticker:
            return True
        m_cik = str((match or {}).get("cik") or "").strip()
        known_ciks = self._key_ciks.get(key)
        if m_cik and known_ciks and m_cik not in known_ciks:
            return True
        delisted = str((match or {}).get("delisted_utc") or "").strip()[:10]
        return bool(valid_from and len(delisted) == 10 and delisted < valid_from.isoformat())

    def resolve(
        self,
        ticker: str,
        execution_date: dt.date,
        *,
        bronze_tickers_index: dict[str, list[dict[str, Any]]] | None = None,
    ) -> tuple[str | None, str]:
        """Return `(composite_figi, resolution_source)`."""
        b_idx = bronze_tickers_index
        for vf, vt, key in self._by_symbol.get(ticker, ()):
            if key and vf <= execution_date and (vt is None or execution_date < vt):
                return key, "universe_memberships"
        for vf, vt, key in self._by_symbol_all.get(ticker, ()):
            if key and vf <= execution_date and (vt is None or execution_date < vt):
                return key, "universe_memberships"
        if ticker in self._unambiguous:
            for vf, _vt, key in self._by_symbol.get(ticker, ()):
                if key and (vf - self.warmup_delta) <= execution_date < vf:
                    active_tkr = self.active_ticker_for_key(key, execution_date)
                    if active_tkr is not None and active_tkr != ticker:
                        continue
                    m_figi, m_rec = self._bronze_lookup(ticker, execution_date, b_idx)
                    if m_figi and self._bronze_conflicts(key, m_figi, m_rec, valid_from=vf):
                        return m_figi, "massive_bronze_tickers"
                    return key, "universe_memberships_warmup"
            unamb_key = self._unambiguous[ticker]
            other_tkr = self.active_ticker_for_key(unamb_key, execution_date) not in (None, ticker)
            m_figi, m_rec = self._bronze_lookup(ticker, execution_date, b_idx)
            if m_figi and self._bronze_conflicts(unamb_key, m_figi, m_rec, other_ticker=other_tkr):
                return m_figi, "massive_bronze_tickers"
            sib = self._sibling_figi(ticker, execution_date)
            if sib is not None:
                return sib, "universe_memberships_figi"
            if self.is_in_scope(ticker, execution_date):
                return unamb_key, "universe_memberships_ticker"
        if b_idx is not None and self.is_in_scope(ticker, execution_date):
            m_figi, _m_rec = self._bronze_lookup(ticker, execution_date, b_idx)
            if m_figi:
                return m_figi, "massive_bronze_tickers"
        return None, "unresolved"


def normalize_and_resolve_splits(
    raw_results: list[dict[str, Any]],
    membership_rows: list[tuple[str, str, dt.date, dt.date | None, str | None, str | None]],
    *,
    universe_id: str = "SP500",
    bronze_tickers_index: dict[str, list[dict[str, Any]]] | None = None,
    strict_in_scope_figi: bool = True,
) -> tuple[list[NormalizedSplit], list[SplitValidationFinding]]:
    """Normalize raw Massive split records, resolve `composite_figi`, and enforce invariants."""
    resolver = _MembershipResolver(membership_rows, universe_id=universe_id)

    seen_ids: set[str] = set()
    seen_figi_splits: set[tuple[str, dt.date, float]] = set()
    records: list[NormalizedSplit] = []
    unresolved_in_scope: list[SplitValidationFinding] = []

    for idx, raw in enumerate(raw_results):
        if not isinstance(raw, dict):
            raise ValueError(f"Split record #{idx} is not a JSON object")
        raw_ticker = str(raw.get("ticker") or "").strip().upper()
        raw_exec = str(raw.get("execution_date") or "").strip()
        if not raw_ticker or not raw_exec:
            continue
        exec_date = dt.date.fromisoformat(raw_exec)

        split_from = _parse_optional_float(raw.get("split_from"))
        split_to = _parse_optional_float(raw.get("split_to"))
        if split_from is None or split_to is None or split_from <= 0 or split_to <= 0:
            raise ValueError(
                f"Invalid split ratio for {raw_ticker} on {raw_exec}: "
                f"split_from={raw.get('split_from')!r}, split_to={raw.get('split_to')!r}"
            )
        if math.isclose(split_from, split_to, rel_tol=1e-12, abs_tol=1e-12):
            # Ignore degenerate 1:1 no-op vendor rows if any ever appear.
            continue

        split_id = str(raw.get("id") or "").strip() or (
            f"massive:{raw_ticker}:{raw_exec}:{split_from:g}:{split_to:g}"
        )
        if split_id in seen_ids:
            continue
        seen_ids.add(split_id)

        split_ratio = split_to / split_from
        price_factor = split_from / split_to
        volume_factor = split_ratio

        adj_type = str(raw.get("adjustment_type") or "").strip().lower()
        if not adj_type:
            adj_type = "forward_split" if split_to > split_from else "reverse_split"

        vendor_hist_factor = _parse_optional_float(raw.get("historical_adjustment_factor"))

        figi, res_source = resolver.resolve(
            raw_ticker,
            exec_date,
            bronze_tickers_index=bronze_tickers_index,
        )
        in_scope = resolver.is_in_scope(raw_ticker, exec_date, resolved_figi=figi)
        in_any_scope = resolver.is_in_any_universe_scope(
            raw_ticker, exec_date, resolved_figi=figi
        )
        if in_scope and figi is None:
            unresolved_in_scope.append(
                SplitValidationFinding(
                    kind="unresolved_figi",
                    is_error=True,
                    ticker=raw_ticker,
                    composite_figi=None,
                    date=exec_date.isoformat(),
                    expected_price_factor=price_factor,
                    observed_ratio=None,
                    detail=(
                        f"In-scope {universe_id.upper()} split could not be resolved "
                        "to composite_figi."
                    ),
                )
            )
        if figi is not None:
            fg_key = (figi, exec_date, round(price_factor, 10))
            if fg_key in seen_figi_splits:
                LOGGER.warning(
                    "Skipping duplicate split record %s for %s (%s) on %s (%s, %.6g)",
                    split_id,
                    raw_ticker,
                    figi,
                    exec_date.isoformat(),
                    adj_type,
                    price_factor,
                )
                continue
            seen_figi_splits.add(fg_key)

        rec = NormalizedSplit(
            split_id=split_id,
            composite_figi=figi,
            ticker=raw_ticker,
            execution_date=exec_date,
            split_from=split_from,
            split_to=split_to,
            split_ratio=split_ratio,
            price_factor=price_factor,
            volume_factor=volume_factor,
            adjustment_type=adj_type,
            vendor_historical_adjustment_factor=vendor_hist_factor,
            figi_resolution_source=res_source,
            validation_status="unverified_no_bars" if in_any_scope else "out_of_scope",
            observed_price_jump_ratio=None,
            source="massive",
        )
        records.append(rec)

    if strict_in_scope_figi and unresolved_in_scope:
        sample = ", ".join(f"{f.ticker}@{f.date}" for f in unresolved_in_scope[:10])
        raise ValueError(
            f"Found {len(unresolved_in_scope)} unresolved in-scope {universe_id.upper()} "
            f"split(s): {sample}"
        )

    records.sort(key=lambda r: (r.composite_figi or "", r.execution_date, r.split_id))
    return records, unresolved_in_scope


def _dedup_conflicting_splits(
    splits: list[NormalizedSplit],
    resolver: _MembershipResolver,
    jump_ratio_map: dict[tuple[str, dt.date], float],
) -> list[NormalizedSplit]:
    """Deduplicate conflicting vendor rows sharing `(composite_figi, execution_date, adj_type)`."""
    dup_groups: dict[tuple[str, dt.date, str], list[NormalizedSplit]] = defaultdict(list)
    for sp in splits:
        if sp.composite_figi is None and sp.validation_status == "out_of_scope":
            continue
        if sp.composite_figi is not None and resolver.is_in_scope(
            sp.ticker, sp.execution_date, resolved_figi=sp.composite_figi
        ):
            dup_groups[(sp.composite_figi, sp.execution_date, sp.adjustment_type)].append(sp)
    dropped_split_ids: set[str] = set()
    for (figi, exec_d, adj_t), grp in dup_groups.items():
        if len(grp) <= 1:
            continue
        obs = None
        active_tkr = resolver.active_ticker_for_key(figi, exec_d)
        probe_tkrs = ([active_tkr] if active_tkr else []) + [s.ticker for s in grp]
        for probe_tkr in probe_tkrs:
            cand = jump_ratio_map.get((probe_tkr, exec_d))
            if cand is not None and cand > 0:
                obs = cand
                break
        if obs is not None and obs > 0:
            obs_val = obs
            winner = min(
                grp,
                key=lambda s: (abs(math.log(obs_val / s.price_factor)), s.split_id),
            )
        else:
            winner = min(
                grp,
                key=lambda s: (-abs(math.log(s.price_factor)), s.split_id),
            )
        for s in grp:
            if s.split_id != winner.split_id:
                dropped_split_ids.add(s.split_id)
                LOGGER.warning(
                    "Dropping conflicting duplicate split %s for %s (%s) on %s (%s, %.6g); "
                    "keeping %s (%.6g)",
                    s.split_id,
                    s.ticker,
                    figi,
                    exec_d.isoformat(),
                    adj_t,
                    s.price_factor,
                    winner.split_id,
                    winner.price_factor,
                )
    if dropped_split_ids:
        return [sp for sp in splits if sp.split_id not in dropped_split_ids]
    return splits


def validate_splits_against_day_aggs(
    splits: list[NormalizedSplit],
    membership_rows: list[tuple[str, str, dt.date, dt.date | None, str | None, str | None]],
    massive_storage: StorageBackend,
    *,
    universe_id: str = "SP500",
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
    jump_tolerance: float = DEFAULT_JUMP_TOLERANCE,
    unexplained_drop_threshold: float = DEFAULT_UNEXPLAINED_DROP,
    unexplained_jump_threshold: float = DEFAULT_UNEXPLAINED_JUMP,
    known_non_split_jumps: dict[tuple[str, dt.date], KnownNonSplitJump] | None = None,
) -> tuple[list[NormalizedSplit], SplitsValidationReport]:
    """Run two-way validation of splits against unadjusted `day_aggs_v1` bars.

    Returns `(updated_splits, report)` where each in-scope split's `validation_status`
    and `observed_price_jump_ratio` are populated.
    """
    uid = universe_id.upper()
    allowlist = (
        known_non_split_jumps
        if known_non_split_jumps is not None
        else load_known_non_split_jumps()
    )
    resolver = _MembershipResolver(membership_rows, universe_id=uid)
    day_files = _list_day_aggs_files(massive_storage, start_date=start_date, end_date=end_date)

    if not day_files:
        splits = _dedup_conflicting_splits(splits, resolver, {})
        in_scope_count = sum(
            1
            for s in splits
            if resolver.is_in_scope(s.ticker, s.execution_date, resolved_figi=s.composite_figi)
        )
        return splits, SplitsValidationReport(
            universe_id=uid,
            bar_start_date=None,
            bar_end_date=None,
            bar_days_scanned=0,
            splits_checked=in_scope_count,
            verified_count=0,
            verified_small_ratio_count=0,
            unverified_no_bars_count=in_scope_count,
            mismatch_count=0,
            unexplained_jumps=[],
            mismatches=[],
        )

    # Identify all symbols ever relevant to the target universe so DuckDB scans stay tiny.
    scope_symbols = {
        sym for m_uid, sym, _vf, _vt, _iid, _cik in membership_rows if m_uid == uid
    }

    bar_dates = [day for day, _rel in day_files]
    bar_start, bar_end = bar_dates[0], bar_dates[-1]

    # Load unadjusted (date, ticker, open, close) for in-scope symbols.
    # For local storage, read directly; for GCS, stage the small (~350 KB/day) files into tmpdir.
    with tempfile.TemporaryDirectory(prefix="refdata_day_aggs_") as tmpdir:
        local_paths = stage_day_aggs_paths(massive_storage, day_files, tmpdir)

        con = duckdb.connect(database=":memory:")
        try:
            con.execute("CREATE TEMP TABLE scope_syms (ticker VARCHAR)")
            if scope_symbols:
                con.executemany(
                    "INSERT INTO scope_syms VALUES (?)",
                    [(s,) for s in sorted(scope_symbols)],
                )
            rows = con.execute(
                """
                SELECT CAST(
                           regexp_extract(d.filename, 'date=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1)
                           AS DATE
                       ) AS trading_date,
                       d.ticker AS ticker,
                       d.open,
                       d.close
                FROM read_parquet(?, filename=true) AS d
                SEMI JOIN scope_syms AS s ON d.ticker = s.ticker
                WHERE isfinite(d.open) AND isfinite(d.close) AND d.open > 0 AND d.close > 0
                ORDER BY trading_date, ticker
                """,
                [local_paths],
            ).fetchall()
        finally:
            con.close()

    # Build per-ticker ordered bar series and overnight ratios: (ticker, date) -> open / prev_close.
    bars_by_ticker: dict[str, list[tuple[dt.date, float, float]]] = defaultdict(list)
    for t_date, ticker, open_px, close_px in rows:
        day = t_date if isinstance(t_date, dt.date) else dt.date.fromisoformat(str(t_date))
        bars_by_ticker[str(ticker)].append((day, float(open_px), float(close_px)))

    jump_ratio_map: dict[tuple[str, dt.date], float] = {}
    date_neighbors: dict[tuple[str, dt.date], tuple[dt.date | None, dt.date | None]] = {}
    for ticker, series in bars_by_ticker.items():
        series.sort(key=lambda x: x[0])
        for i, (day, open_px, _close_px) in enumerate(series):
            raw_prev = series[i - 1][0] if i > 0 else None
            raw_next = series[i + 1][0] if i + 1 < len(series) else None
            prev_day = (
                raw_prev
                if raw_prev is not None and (day - raw_prev).days <= MAX_OVERNIGHT_GAP_CALENDAR_DAYS
                else None
            )
            next_day = (
                raw_next
                if raw_next is not None and (raw_next - day).days <= MAX_OVERNIGHT_GAP_CALENDAR_DAYS
                else None
            )
            date_neighbors[(ticker, day)] = (prev_day, next_day)
            if prev_day is not None:
                prev_close = series[i - 1][2]
                if prev_close > 0:
                    jump_ratio_map[(ticker, day)] = open_px / prev_close

    # Deduplicate vendor duplicate rows sharing (composite_figi, execution_date) with slightly
    # different ratios BEFORE demotion (so duplicate recycled-ticker rows collapse first and
    # split_factors() never double-multiplies them). Distinct same-day corporate actions with
    # different adjustment types are retained unless ratios conflict within the same type.
    splits = _dedup_conflicting_splits(splits, resolver, jump_ratio_map)

    log_tol = math.log(jump_tolerance)

    # Demote speculative sibling-FIGI matches (e.g. recycled ticker FI 2021-10-04 vs FISV)
    # when the active PIT ticker's unadjusted bar clearly contradicts the split ratio (or when
    # a small-ratio split matches the recycled ticker's jump while active_tkr stayed flat).
    figi_date_counts: dict[tuple[str, dt.date], int] = defaultdict(int)
    for sp in splits:
        if sp.composite_figi is not None and sp.validation_status != "out_of_scope":
            figi_date_counts[(sp.composite_figi, sp.execution_date)] += 1

    demoted_splits: list[NormalizedSplit] = []
    for sp in splits:
        if (
            sp.figi_resolution_source == "universe_memberships_figi"
            and sp.composite_figi is not None
            and figi_date_counts[(sp.composite_figi, sp.execution_date)] == 1
        ):
            active_tkr = resolver.active_ticker_for_key(sp.composite_figi, sp.execution_date)
            if active_tkr is not None and active_tkr != sp.ticker:
                obs = jump_ratio_map.get((active_tkr, sp.execution_date))
                recycled_obs = jump_ratio_map.get((sp.ticker, sp.execution_date))
                recycled_better = (
                    obs is not None
                    and obs > 0
                    and recycled_obs is not None
                    and recycled_obs > 0
                    and abs(math.log(recycled_obs / sp.price_factor)) <= log_tol
                    and abs(math.log(obs)) < abs(math.log(obs / sp.price_factor))
                )
                ratio_contradicted = (
                    obs is not None
                    and obs > 0
                    and abs(math.log(obs / sp.price_factor)) > log_tol
                )
                if ratio_contradicted or recycled_better:
                    prev_d, next_d = date_neighbors.get(
                        (active_tkr, sp.execution_date), (None, None)
                    )
                    adj_match = ratio_contradicted and any(
                        (adj_obs := jump_ratio_map.get((active_tkr, adj_day))) is not None
                        and adj_obs > 0
                        and abs(math.log(adj_obs / sp.price_factor)) <= log_tol
                        for adj_day in (prev_d, next_d)
                        if adj_day is not None
                    )
                    if not adj_match:
                        LOGGER.warning(
                            "Demoting recycled-ticker sibling-FIGI split %s (%s on %s, "
                            "expected=%.6g) from %s/%s: observed=%.6g (recycled_obs=%s)",
                            sp.split_id,
                            sp.ticker,
                            sp.execution_date.isoformat(),
                            sp.price_factor,
                            sp.composite_figi,
                            active_tkr,
                            obs if obs is not None else float("nan"),
                            f"{recycled_obs:.6g}" if recycled_obs is not None else "None",
                        )
                        demoted_splits.append(
                            NormalizedSplit(
                                **{
                                    **asdict(sp),
                                    "composite_figi": None,
                                    "figi_resolution_source": "unresolved",
                                    "validation_status": "out_of_scope",
                                    "observed_price_jump_ratio": None,
                                }
                            )
                        )
                        continue
        demoted_splits.append(sp)
    splits = demoted_splits

    splits_by_ticker_date: dict[tuple[str, dt.date], list[NormalizedSplit]] = defaultdict(list)
    combined_factor_by_td: dict[tuple[str, dt.date], float] = defaultdict(lambda: 1.0)
    for sp in splits:
        if sp.composite_figi is None and sp.validation_status == "out_of_scope":
            continue
        if resolver.is_in_scope(sp.ticker, sp.execution_date, resolved_figi=sp.composite_figi):
            active_tkr = (
                resolver.active_ticker_for_key(sp.composite_figi, sp.execution_date)
                if sp.composite_figi
                else None
            )
            bar_ticker = active_tkr or sp.ticker
            splits_by_ticker_date[(bar_ticker, sp.execution_date)].append(sp)
            combined_factor_by_td[(bar_ticker, sp.execution_date)] *= sp.price_factor

    updated_splits: list[NormalizedSplit] = []
    mismatches: list[SplitValidationFinding] = []
    verified_count = 0
    verified_small_count = 0
    unverified_no_bars_count = 0
    splits_checked = 0

    for sp in splits:
        if (
            sp.composite_figi is None and sp.validation_status == "out_of_scope"
        ) or not resolver.is_in_scope(
            sp.ticker, sp.execution_date, resolved_figi=sp.composite_figi
        ):
            updated_splits.append(sp)
            continue

        if sp.execution_date < bar_start or sp.execution_date > bar_end:
            unverified_no_bars_count += 1
            updated_splits.append(
                NormalizedSplit(
                    **{
                        **asdict(sp),
                        "validation_status": "unverified_no_bars",
                        "observed_price_jump_ratio": None,
                    }
                )
            )
            continue

        splits_checked += 1
        active_tkr = (
            resolver.active_ticker_for_key(sp.composite_figi, sp.execution_date)
            if sp.composite_figi
            else None
        )
        bar_ticker = active_tkr or sp.ticker
        obs = jump_ratio_map.get((bar_ticker, sp.execution_date))
        if obs is None or obs <= 0:
            unverified_no_bars_count += 1
            updated_splits.append(
                NormalizedSplit(
                    **{
                        **asdict(sp),
                        "validation_status": "unverified_no_bars",
                        "observed_price_jump_ratio": None,
                    }
                )
            )
            continue

        expected_factor = combined_factor_by_td[(bar_ticker, sp.execution_date)]
        is_small = DEFAULT_SMALL_RATIO_LO <= expected_factor <= DEFAULT_SMALL_RATIO_HI
        log_err = abs(math.log(obs / expected_factor))
        if log_err <= log_tol:
            status = "verified_small_ratio" if is_small else "verified"
            if is_small:
                verified_small_count += 1
            else:
                verified_count += 1
            updated_splits.append(
                NormalizedSplit(
                    **{
                        **asdict(sp),
                        "validation_status": status,
                        "observed_price_jump_ratio": obs,
                    }
                )
            )
            continue

        # Probe adjacent trading days for off-by-1-day execution_date bugs.
        prev_d, next_d = date_neighbors.get((bar_ticker, sp.execution_date), (None, None))
        off_by_one_note = ""
        kind = "ratio_mismatch"
        for label, adj_day in (("prev_td", prev_d), ("next_td", next_d)):
            if adj_day is None:
                continue
            adj_obs = jump_ratio_map.get((bar_ticker, adj_day))
            if adj_obs and adj_obs > 0 and abs(math.log(adj_obs / expected_factor)) <= log_tol:
                kind = "off_by_one_date"
                off_by_one_note = f" (matches {label}={adj_day.isoformat()} ratio={adj_obs:.4f})"
                break

        mismatches.append(
            SplitValidationFinding(
                kind=kind,
                is_error=True,
                ticker=sp.ticker,
                composite_figi=sp.composite_figi,
                date=sp.execution_date.isoformat(),
                expected_price_factor=expected_factor,
                observed_ratio=obs,
                detail=(
                    f"Expected price_factor={expected_factor:.6f} "
                    f"({sp.split_from:g}->{sp.split_to:g}), observed open/prev_close={obs:.6f}"
                    f"{off_by_one_note}."
                ),
            )
        )
        updated_splits.append(
            NormalizedSplit(
                **{
                    **asdict(sp),
                    "validation_status": "mismatch",
                    "observed_price_jump_ratio": obs,
                }
            )
        )

    # Reverse check: flag large unexplained overnight jumps for in-scope names (incl. warmup).
    unexplained: list[SplitValidationFinding] = []
    allowlisted: list[SplitValidationFinding] = []
    for (ticker, day), obs in sorted(jump_ratio_map.items()):
        if not resolver.is_ticker_in_scope(ticker, day):
            continue
        prev_day, _next_day = date_neighbors.get((ticker, day), (None, None))
        if prev_day is None or not resolver.is_ticker_in_scope(ticker, prev_day):
            continue
        if obs > unexplained_drop_threshold and obs < unexplained_jump_threshold:
            continue
        if (ticker, day) in splits_by_ticker_date:
            continue
        prev_figi, _prev_src = resolver.resolve(ticker, prev_day)
        figi, _src = resolver.resolve(ticker, day)
        if prev_figi and figi and prev_figi != figi:
            continue
        known = allowlist.get((ticker, day))
        if known is not None and (
            not known.composite_figi or not figi or known.composite_figi == figi
        ):
            allowlisted.append(
                SplitValidationFinding(
                    kind="allowlisted_non_split_jump",
                    is_error=False,
                    ticker=ticker,
                    composite_figi=figi,
                    date=day.isoformat(),
                    expected_price_factor=None,
                    observed_ratio=obs,
                    detail=(
                        f"Reviewed non-split event ({known.category}): {known.reason} "
                        f"(reviewed {known.reviewed_date}; open/prev_close={obs:.4f})."
                    ),
                )
            )
            continue
        unexplained.append(
            SplitValidationFinding(
                kind="unexplained_jump",
                is_error=False,
                ticker=ticker,
                composite_figi=figi,
                date=day.isoformat(),
                expected_price_factor=None,
                observed_ratio=obs,
                detail=(
                    f"Overnight open/prev_close={obs:.4f} outside "
                    f"({unexplained_drop_threshold:.2f}, {unexplained_jump_threshold:.2f}) "
                    "with no recorded split on this date."
                ),
            )
        )

    report = SplitsValidationReport(
        universe_id=uid,
        bar_start_date=bar_start.isoformat(),
        bar_end_date=bar_end.isoformat(),
        bar_days_scanned=len(day_files),
        splits_checked=splits_checked,
        verified_count=verified_count,
        verified_small_ratio_count=verified_small_count,
        unverified_no_bars_count=unverified_no_bars_count,
        mismatch_count=len(mismatches),
        unexplained_jumps=unexplained,
        mismatches=mismatches,
        allowlisted_jumps=allowlisted,
    )
    return updated_splits, report


def _write_splits_parquet(records: list[NormalizedSplit], dest_path: Path) -> None:
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            """
            CREATE TABLE splits (
                split_id VARCHAR NOT NULL,
                composite_figi VARCHAR,
                ticker VARCHAR NOT NULL,
                execution_date DATE NOT NULL,
                split_from DOUBLE NOT NULL,
                split_to DOUBLE NOT NULL,
                split_ratio DOUBLE NOT NULL,
                price_factor DOUBLE NOT NULL,
                volume_factor DOUBLE NOT NULL,
                adjustment_type VARCHAR NOT NULL,
                vendor_historical_adjustment_factor DOUBLE,
                figi_resolution_source VARCHAR NOT NULL,
                validation_status VARCHAR NOT NULL,
                observed_price_jump_ratio DOUBLE,
                source VARCHAR NOT NULL
            )
            """
        )
        if records:
            con.executemany(
                "INSERT INTO splits VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        r.split_id,
                        r.composite_figi,
                        r.ticker,
                        r.execution_date,
                        r.split_from,
                        r.split_to,
                        r.split_ratio,
                        r.price_factor,
                        r.volume_factor,
                        r.adjustment_type,
                        r.vendor_historical_adjustment_factor,
                        r.figi_resolution_source,
                        r.validation_status,
                        r.observed_price_jump_ratio,
                        r.source,
                    )
                    for r in records
                ],
            )
        dest_sql = quote_sql_str(str(dest_path))
        copy_opts = parquet_copy_options()
        con.execute(
            f"""
            COPY (
                SELECT *
                FROM splits
                ORDER BY composite_figi NULLS LAST, execution_date, split_id
            ) TO {dest_sql} ({copy_opts})
            """
        )
    finally:
        con.close()


def _update_manifest_with_splits(
    refdata_storage: StorageBackend,
    *,
    bronze_uri: str,
    bronze_sha256: str,
    records: list[NormalizedSplit],
    in_scope_count: int,
    validation: SplitsValidationReport | None,
) -> str:
    raw_manifest = refdata_storage.read_text(MANIFEST_REL_PATH)
    manifest: dict[str, Any] = json.loads(raw_manifest) if raw_manifest else {}
    tables = dict(manifest.get("tables") or {})
    tables["splits"] = SPLITS_SILVER_REL_PATH
    manifest["tables"] = tables

    figi_resolved = sum(1 for r in records if r.composite_figi is not None)
    exec_dates = [r.execution_date for r in records]
    manifest["splits"] = {
        "schema_version": SPLITS_SCHEMA_VERSION,
        "synced_at_utc": dt.datetime.now(dt.UTC).isoformat(),
        "bronze_uri": bronze_uri,
        "bronze_sha256": bronze_sha256,
        "row_count": len(records),
        "figi_resolved_rows": figi_resolved,
        "in_scope_rows": in_scope_count,
        "min_execution_date": min(exec_dates).isoformat() if exec_dates else None,
        "max_execution_date": max(exec_dates).isoformat() if exec_dates else None,
        "validation": (
            {
                "ok": validation.ok,
                "universe_id": validation.universe_id,
                "bar_start_date": validation.bar_start_date,
                "bar_end_date": validation.bar_end_date,
                "splits_checked": validation.splits_checked,
                "verified_count": validation.verified_count,
                "verified_small_ratio_count": validation.verified_small_ratio_count,
                "mismatch_count": validation.mismatch_count,
                "allowlisted_jump_count": len(validation.allowlisted_jumps),
                "unexplained_jump_count": len(validation.unexplained_jumps),
            }
            if validation is not None
            else None
        ),
    }
    return refdata_storage.write_text(
        MANIFEST_REL_PATH,
        json.dumps(manifest, indent=2, sort_keys=False) + "\n",
    )


def sync_splits(
    *,
    storage_uri: str | Path | None = None,
    massive_uri: str | Path | None = None,
    universe_id: str = "SP500",
    validate_bars: bool = True,
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
) -> SplitsSyncResult:
    """Compile Silver `splits.parquet` strictly offline from `massive/bronze/reference/`."""
    resolved_refdata = (
        str(storage_uri) if storage_uri is not None else resolve_lake_uris().refdata_uri
    )
    resolved_massive = (
        str(massive_uri) if massive_uri is not None else resolve_lake_uris().massive_uri
    )
    refdata_storage = create_storage_backend(resolved_refdata)
    massive_storage = create_storage_backend(resolved_massive)

    bronze_text = massive_storage.read_text(SPLITS_BRONZE_REL_PATH)
    if bronze_text is None:
        bronze_target = massive_storage.uri_for(SPLITS_BRONZE_REL_PATH)
        raise FileNotFoundError(
            f"Bronze splits not found at {bronze_target}. "
            "Run `massive-ingest sync-reference --datasets reference/splits_v1` first."
        )
    bronze_uri = massive_storage.uri_for(SPLITS_BRONZE_REL_PATH)
    bronze_payload = json.loads(bronze_text)

    bronze_tickers_index: dict[str, list[dict[str, Any]]] | None = None
    if massive_storage.exists(TICKERS_BRONZE_REL_PATH):
        bronze_tickers_index = load_bronze_tickers_index(massive_storage)

    bronze_sha256 = _sha256_text(bronze_text)
    raw_results = bronze_payload.get("results") or []
    membership_rows = _load_memberships_for_resolution(refdata_storage)

    records, _unresolved = normalize_and_resolve_splits(
        raw_results,
        membership_rows,
        universe_id=universe_id,
        bronze_tickers_index=bronze_tickers_index,
        strict_in_scope_figi=True,
    )

    resolver = _MembershipResolver(membership_rows, universe_id=universe_id)
    validation: SplitsValidationReport | None = None
    if validate_bars:
        records, validation = validate_splits_against_day_aggs(
            records,
            membership_rows,
            massive_storage,
            universe_id=universe_id,
            start_date=start_date,
            end_date=end_date,
        )
    else:
        records = _dedup_conflicting_splits(records, resolver, {})

    in_scope_count = sum(
        1
        for r in records
        if r.validation_status != "out_of_scope"
        and resolver.is_in_scope(r.ticker, r.execution_date, resolved_figi=r.composite_figi)
    )

    with tempfile.TemporaryDirectory(prefix="refdata_splits_out_") as tmpdir:
        local_parquet = Path(tmpdir) / "splits.parquet"
        _write_splits_parquet(records, local_parquet)
        schema_errors = validate_parquet_schema(local_parquet, "refdata.silver.splits")
        if schema_errors:
            raise RuntimeError(f"splits.parquet schema drift: {schema_errors}")
        ok, v_reason = verify_local_parquet(local_parquet)
        if not ok:
            raise OSError(f"Local splits parquet failed verification: {v_reason}")
        silver_uri = refdata_storage.upload_file(local_parquet, SPLITS_SILVER_REL_PATH)

    manifest_uri = _update_manifest_with_splits(
        refdata_storage,
        bronze_uri=bronze_uri,
        bronze_sha256=bronze_sha256,
        records=records,
        in_scope_count=in_scope_count,
        validation=validation,
    )

    return SplitsSyncResult(
        bronze_uri=bronze_uri,
        silver_uri=silver_uri,
        manifest_uri=manifest_uri,
        bronze_sha256=bronze_sha256,
        total_records=len(records),
        figi_resolved_count=sum(1 for r in records if r.composite_figi is not None),
        in_scope_count=in_scope_count,
        validation=validation,
    )


def validate_splits(
    universe_id: str = "SP500",
    *,
    storage_uri: str | Path | None = None,
    massive_uri: str | Path | None = None,
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
) -> SplitsValidationReport:
    """Validate published `refdata/silver/splits.parquet` against unadjusted `day_aggs_v1`."""
    resolved_refdata = (
        str(storage_uri) if storage_uri is not None else resolve_lake_uris().refdata_uri
    )
    resolved_massive = (
        str(massive_uri) if massive_uri is not None else resolve_lake_uris().massive_uri
    )
    refdata_storage = create_storage_backend(resolved_refdata)
    massive_storage = create_storage_backend(resolved_massive)

    if not refdata_storage.exists(SPLITS_SILVER_REL_PATH):
        raise FileNotFoundError(
            f"Silver splits not found at {refdata_storage.uri_for(SPLITS_SILVER_REL_PATH)}. "
            "Run `refdata sync-splits` first."
        )

    membership_rows = _load_memberships_for_resolution(refdata_storage)
    with tempfile.TemporaryDirectory(prefix="refdata_splits_val_") as tmpdir:
        local_splits = Path(tmpdir) / "splits.parquet"
        refdata_storage.download_file(SPLITS_SILVER_REL_PATH, local_splits)
        con = duckdb.connect(database=":memory:")
        try:
            rows = con.execute(
                """
                SELECT split_id, composite_figi, ticker, execution_date,
                       split_from, split_to, split_ratio, price_factor, volume_factor,
                       adjustment_type, vendor_historical_adjustment_factor,
                       figi_resolution_source, validation_status,
                       observed_price_jump_ratio, source
                FROM read_parquet(?)
                """,
                [str(local_splits)],
            ).fetchall()
        finally:
            con.close()

    splits = [
        NormalizedSplit(
            split_id=str(r[0]),
            composite_figi=str(r[1]) if r[1] is not None else None,
            ticker=str(r[2]),
            execution_date=(
                r[3] if isinstance(r[3], dt.date) else dt.date.fromisoformat(str(r[3]))
            ),
            split_from=float(r[4]),
            split_to=float(r[5]),
            split_ratio=float(r[6]),
            price_factor=float(r[7]),
            volume_factor=float(r[8]),
            adjustment_type=str(r[9]),
            vendor_historical_adjustment_factor=float(r[10]) if r[10] is not None else None,
            figi_resolution_source=str(r[11]),
            validation_status=str(r[12]),
            observed_price_jump_ratio=float(r[13]) if r[13] is not None else None,
            source=str(r[14]),
        )
        for r in rows
    ]
    _updated, report = validate_splits_against_day_aggs(
        splits,
        membership_rows,
        massive_storage,
        universe_id=universe_id,
        start_date=start_date,
        end_date=end_date,
    )
    return report
