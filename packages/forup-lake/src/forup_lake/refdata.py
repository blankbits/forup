"""Shared point-in-time refdata models, snapshot loader, and split-factor helper."""

from __future__ import annotations

import datetime as dt
import hashlib
import logging
import tempfile
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from forup_lake.paths import refdata_memberships_rel_path, refdata_splits_rel_path
from forup_lake.storage import StorageBackend, stage_local_input

LOGGER = logging.getLogger(__name__)

MEMBERSHIPS_REL_PATH = refdata_memberships_rel_path()
SPLITS_REL_PATH = refdata_splits_rel_path()
MANIFEST_REL_PATH = "_meta/manifest.json"


class CoverageError(ValueError):
    """Raised when a trading date falls outside a universe's verified coverage bounds."""


@dataclass(frozen=True)
class MembershipInterval:
    universe_id: str
    ticker: str
    valid_from: dt.date
    valid_to: dt.date | None
    composite_figi: str


@dataclass(frozen=True)
class SplitEvent:
    split_id: str
    composite_figi: str
    ticker: str
    execution_date: dt.date
    price_factor: float
    volume_factor: float


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest of a local file."""
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def coerce_date(value: object) -> dt.date:
    """Coerce a date or ISO date string into `datetime.date`."""
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return dt.date.fromisoformat(str(value)[:10])


class RefdataSnapshot:
    """In-memory snapshot of canonical `universe_memberships` and `splits` for PIT queries."""

    def __init__(
        self,
        *,
        universe_id: str,
        memberships: list[MembershipInterval],
        splits: list[SplitEvent],
        memberships_sha256: str,
        splits_sha256: str,
        fallback_key_count: int = 0,
    ) -> None:
        self.universe_id = universe_id.upper()
        self.memberships = memberships
        self.splits = splits
        self.memberships_sha256 = memberships_sha256
        self.splits_sha256 = splits_sha256
        self.fallback_key_count = int(fallback_key_count)

        self._splits_by_figi: dict[str, list[SplitEvent]] = defaultdict(list)
        for sp in splits:
            self._splits_by_figi[sp.composite_figi].append(sp)
        for evs in self._splits_by_figi.values():
            evs.sort(key=lambda e: e.execution_date)

    @classmethod
    def load(
        cls,
        refdata_storage: StorageBackend,
        *,
        universe_id: str = "SP500",
        require_splits: bool = False,
    ) -> RefdataSnapshot:
        import duckdb

        uid = universe_id.upper()
        with tempfile.TemporaryDirectory(prefix="forup_refdata_") as tmpdir:
            tmp = Path(tmpdir)
            mem_path = stage_local_input(refdata_storage, MEMBERSHIPS_REL_PATH, tmp)
            mem_sha = sha256_file(mem_path)

            con = duckdb.connect(database=":memory:")
            try:
                mem_rows = con.execute(
                    """
                    SELECT universe_id, ticker, valid_from, valid_to, composite_figi, cik
                    FROM read_parquet(?)
                    WHERE upper(universe_id) = ?
                    ORDER BY ticker, valid_from
                    """,
                    [str(mem_path), uid],
                ).fetchall()

                memberships: list[MembershipInterval] = []
                fallback_key_count = 0
                for r in mem_rows:
                    tkr = str(r[1]).strip().upper()
                    vf = coerce_date(r[2])
                    vt = None if r[3] is None else coerce_date(r[3])
                    iid = str(r[4]).strip() if r[4] else ""
                    cik = str(r[5]).strip() if r[5] else ""
                    if not iid:
                        fallback_key_count += 1
                    key = iid or (f"CIK:{cik}:{tkr}" if cik else f"TICKER:{tkr}")
                    memberships.append(
                        MembershipInterval(
                            universe_id=uid,
                            ticker=tkr,
                            valid_from=vf,
                            valid_to=vt,
                            composite_figi=key,
                        )
                    )
                if fallback_key_count > 0:
                    LOGGER.warning(
                        "Loaded %d %s membership rows without composite_figi; "
                        "falling back to CIK/TICKER keys (splits join requires composite_figi).",
                        fallback_key_count,
                        uid,
                    )

                splits: list[SplitEvent] = []
                splits_sha = "none"
                if refdata_storage.exists(SPLITS_REL_PATH):
                    sp_path = stage_local_input(refdata_storage, SPLITS_REL_PATH, tmp)
                    splits_sha = sha256_file(sp_path)
                    sp_cols = {
                        str(r[0])
                        for r in con.execute(
                            "DESCRIBE SELECT * FROM read_parquet(?)",
                            [str(sp_path)],
                        ).fetchall()
                    }
                    has_status = "validation_status" in sp_cols
                    if has_status:
                        mis_row = con.execute(
                            """
                            SELECT COUNT(*)
                            FROM read_parquet(?)
                            WHERE composite_figi IS NOT NULL
                              AND COALESCE(validation_status, '') = 'mismatch'
                            """,
                            [str(sp_path)],
                        ).fetchone()
                        mismatch_cnt = int(mis_row[0]) if mis_row is not None else 0
                        if mismatch_cnt > 0:
                            LOGGER.warning(
                                "Skipping %d splits with validation_status='mismatch' from %s.",
                                mismatch_cnt,
                                SPLITS_REL_PATH,
                            )
                    scope_filter = (
                        "AND COALESCE(validation_status, '') NOT IN ('out_of_scope', 'mismatch')"
                        if has_status
                        else ""
                    )
                    sp_rows = con.execute(
                        f"""
                        SELECT split_id, composite_figi, ticker, execution_date,
                               price_factor, volume_factor
                        FROM read_parquet(?)
                        WHERE composite_figi IS NOT NULL
                          {scope_filter}
                        ORDER BY composite_figi, execution_date
                        """,
                        [str(sp_path)],
                    ).fetchall()
                    for r in sp_rows:
                        splits.append(
                            SplitEvent(
                                split_id=str(r[0]),
                                composite_figi=str(r[1]).strip(),
                                ticker=str(r[2]).strip().upper(),
                                execution_date=coerce_date(r[3]),
                                price_factor=float(r[4]),
                                volume_factor=float(r[5]),
                            )
                        )
                elif require_splits:
                    raise FileNotFoundError(
                        f"Missing canonical splits table at "
                        f"{refdata_storage.uri_for(SPLITS_REL_PATH)}. "
                        "Run `refdata sync-splits` first."
                    )
            finally:
                con.close()

        return cls(
            universe_id=uid,
            memberships=memberships,
            splits=splits,
            memberships_sha256=mem_sha,
            splits_sha256=splits_sha,
            fallback_key_count=fallback_key_count,
        )

    def active_members(self, trading_date: dt.date) -> list[tuple[str, str]]:
        """Return sorted `(composite_figi, ticker)` active on `trading_date`."""
        pairs: dict[str, tuple[dt.date, str]] = {}
        for iv in self.memberships:
            if iv.valid_from <= trading_date and (
                iv.valid_to is None or trading_date < iv.valid_to
            ):
                prev = pairs.get(iv.composite_figi)
                if prev is None or iv.valid_from >= prev[0]:
                    pairs[iv.composite_figi] = (iv.valid_from, iv.ticker)
        return sorted(
            ((figi, tkr) for figi, (_vf, tkr) in pairs.items()),
            key=lambda x: (x[1], x[0]),
        )

    def bars_scope_members(
        self,
        trading_date: dt.date,
        *,
        warmup_td: int = 60,
        future_days_fn: Callable[[dt.date, int], list[dt.date]] | None = None,
    ) -> list[tuple[str, str]]:
        """Return `(composite_figi, ticker)` including optional forward warm-up constituents."""
        by_ticker: dict[str, str] = {}
        for figi, ticker in self.active_members(trading_date):
            if ticker in by_ticker and by_ticker[ticker] != figi:
                raise ValueError(
                    f"Duplicate active ticker {ticker!r} on {trading_date.isoformat()}: "
                    f"{by_ticker[ticker]!r} and {figi!r}"
                )
            by_ticker[ticker] = figi
        seen_figis = set(by_ticker.values())

        if warmup_td > 0 and future_days_fn is not None:
            future = future_days_fn(trading_date, warmup_td)
            horizon = future[-1] if future else trading_date
            candidates = sorted(
                (iv for iv in self.memberships if trading_date < iv.valid_from <= horizon),
                key=lambda iv: (iv.valid_from, iv.ticker, iv.composite_figi),
            )
            for iv in candidates:
                if iv.ticker not in by_ticker and iv.composite_figi not in seen_figis:
                    reused = any(
                        other.composite_figi != iv.composite_figi
                        and other.ticker == iv.ticker
                        and other.valid_from < iv.valid_from
                        and (other.valid_to is None or other.valid_to > trading_date)
                        for other in self.memberships
                    )
                    if reused:
                        continue
                    by_ticker[iv.ticker] = iv.composite_figi
                    seen_figis.add(iv.composite_figi)

        return sorted(((figi, tkr) for tkr, figi in by_ticker.items()), key=lambda x: (x[1], x[0]))

    def split_factors(
        self,
        composite_figi: str,
        hist_date: dt.date,
        target_date: dt.date,
    ) -> tuple[float, float, bool]:
        """Compute causal `(price_adj, vol_adj, adjusted_any)` from `hist_date` to `target_date`."""
        price_adj = 1.0
        vol_adj = 1.0
        adjusted = False
        for sp in self._splits_by_figi.get(composite_figi, ()):
            if hist_date < sp.execution_date <= target_date:
                price_adj *= sp.price_factor
                vol_adj *= sp.volume_factor
                adjusted = True
        return price_adj, vol_adj, adjusted

    def split_factor_rows(
        self,
        hist_dates: Sequence[dt.date],
        target_date: dt.date,
    ) -> list[tuple[dt.date, str, float, float, bool]]:
        """Build `(hist_date, composite_figi, price_adj, vol_adj, adjusted)` rows for DuckDB."""
        rows: list[tuple[dt.date, str, float, float, bool]] = []
        for figi in self._splits_by_figi:
            for d in hist_dates:
                p_adj, v_adj, is_adj = self.split_factors(figi, d, target_date)
                if is_adj:
                    rows.append((d, figi, p_adj, v_adj, True))
        return rows
