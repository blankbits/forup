"""Point-in-time universe resolver and strictly-causal split adjustment calculator.

Reads canonical `refdata/silver/universe_memberships.parquet` and `refdata/silver/splits.parquet`
read-only, resolving each constituent to its canonical `composite_figi` (falling back to
`CIK:<cik>` only for rare delisted historical intervals lacking an OpenFIGI ID).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import duckdb

from candidate_pipeline.calendar import future_trading_days
from candidate_pipeline.storage import StorageBackend, stage_local_input

MEMBERSHIPS_REL_PATH = "silver/universe_memberships.parquet"
SPLITS_REL_PATH = "silver/splits.parquet"


@dataclass(frozen=True)
class MembershipInterval:
    universe_id: str
    symbol: str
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


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


class RefdataSnapshot:
    """In-memory snapshot of canonical `universe_memberships` and `splits` for fast PIT queries."""

    def __init__(
        self,
        *,
        universe_id: str,
        memberships: list[MembershipInterval],
        splits: list[SplitEvent],
        memberships_sha256: str,
        splits_sha256: str,
    ) -> None:
        self.universe_id = universe_id.upper()
        self.memberships = memberships
        self.splits = splits
        self.memberships_sha256 = memberships_sha256
        self.splits_sha256 = splits_sha256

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
        uid = universe_id.upper()
        with tempfile.TemporaryDirectory(prefix="cp_refdata_") as tmpdir:
            tmp = Path(tmpdir)
            mem_path = stage_local_input(refdata_storage, MEMBERSHIPS_REL_PATH, tmp)
            mem_sha = _sha256_file(mem_path)

            con = duckdb.connect(database=":memory:")
            try:
                mem_rows = con.execute(
                    """
                    SELECT universe_id, symbol, valid_from, valid_to, instrument_id, cik
                    FROM read_parquet(?)
                    WHERE upper(universe_id) = ?
                    ORDER BY symbol, valid_from
                    """,
                    [str(mem_path), uid],
                ).fetchall()

                memberships: list[MembershipInterval] = []
                for r in mem_rows:
                    sym = str(r[1]).strip().upper()
                    vf = r[2] if isinstance(r[2], dt.date) else dt.date.fromisoformat(str(r[2]))
                    vt = (
                        None
                        if r[3] is None
                        else (
                            r[3]
                            if isinstance(r[3], dt.date)
                            else dt.date.fromisoformat(str(r[3]))
                        )
                    )
                    iid = str(r[4]).strip() if r[4] else ""
                    cik = str(r[5]).strip() if r[5] else ""
                    key = iid or (f"CIK:{cik}" if cik else f"TICKER:{sym}")
                    memberships.append(
                        MembershipInterval(
                            universe_id=uid,
                            symbol=sym,
                            valid_from=vf,
                            valid_to=vt,
                            composite_figi=key,
                        )
                    )

                splits: list[SplitEvent] = []
                splits_sha = "none"
                if refdata_storage.exists(SPLITS_REL_PATH):
                    sp_path = stage_local_input(refdata_storage, SPLITS_REL_PATH, tmp)
                    splits_sha = _sha256_file(sp_path)
                    sp_rows = con.execute(
                        """
                        SELECT split_id, composite_figi, ticker, execution_date,
                               price_factor, volume_factor
                        FROM read_parquet(?)
                        WHERE composite_figi IS NOT NULL
                        ORDER BY composite_figi, execution_date
                        """,
                        [str(sp_path)],
                    ).fetchall()
                    for r in sp_rows:
                        exec_d = (
                            r[3]
                            if isinstance(r[3], dt.date)
                            else dt.date.fromisoformat(str(r[3]))
                        )
                        splits.append(
                            SplitEvent(
                                split_id=str(r[0]),
                                composite_figi=str(r[1]).strip(),
                                ticker=str(r[2]).strip().upper(),
                                execution_date=exec_d,
                                price_factor=float(r[4]),
                                volume_factor=float(r[5]),
                            )
                        )
                elif require_splits:
                    raise FileNotFoundError(
                        f"Missing canonical splits table at "
                        f"{refdata_storage.uri_for(SPLITS_REL_PATH)}. "
                        "Run `market-metadata sync-splits` first."
                    )
            finally:
                con.close()

        return cls(
            universe_id=uid,
            memberships=memberships,
            splits=splits,
            memberships_sha256=mem_sha,
            splits_sha256=splits_sha,
        )

    def active_members(self, trading_date: dt.date) -> list[tuple[str, str]]:
        """Return sorted `(composite_figi, ticker)` active in the universe on `trading_date`."""
        pairs: dict[str, str] = {}
        for iv in self.memberships:
            if iv.valid_from <= trading_date and (
                iv.valid_to is None or trading_date < iv.valid_to
            ):
                pairs[iv.composite_figi] = iv.symbol
        return sorted(pairs.items(), key=lambda x: (x[1], x[0]))

    def bars_scope_members(
        self,
        trading_date: dt.date,
        *,
        warmup_td: int = 60,
    ) -> list[tuple[str, str]]:
        """Return `(composite_figi, ticker)` for `trades_1s` on `trading_date`.

        Includes:
        1. Every constituent active on `trading_date`.
        2. Warm-up constituents whose `valid_from` lies within `(trading_date, horizon_date]`
           where `horizon_date` is `warmup_td` trading days ahead, so newly added constituents
           have full `60td` lookback history on day 1 of membership.
        """
        # Start with exact active members on trading_date.
        by_ticker: dict[str, str] = {}
        for figi, ticker in self.active_members(trading_date):
            by_ticker[ticker] = figi

        if warmup_td > 0:
            future = future_trading_days(trading_date, warmup_td)
            horizon = future[-1] if future else trading_date
            for iv in self.memberships:
                if trading_date < iv.valid_from <= horizon and iv.symbol not in by_ticker:
                    by_ticker[iv.symbol] = iv.composite_figi

        return sorted(((figi, sym) for sym, figi in by_ticker.items()), key=lambda x: (x[1], x[0]))

    def split_factors(
        self,
        composite_figi: str,
        hist_date: dt.date,
        target_date: dt.date,
    ) -> tuple[float, float, bool]:
        """Compute causal `(price_adj, vol_adj, adjusted_any)` from `hist_date` to `target_date`.

        Applies the product over all splits with `hist_date < execution_date <= target_date`.
        Splits after `target_date` are NEVER applied.
        """
        price_adj = 1.0
        vol_adj = 1.0
        adjusted = False
        for sp in self._splits_by_figi.get(composite_figi, ()):
            if hist_date < sp.execution_date <= target_date:
                price_adj *= sp.price_factor
                vol_adj *= sp.volume_factor
                adjusted = True
        return price_adj, vol_adj, adjusted
