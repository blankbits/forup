"""Point-in-time index constituent catalog loaded from `apps/market-metadata` refdata.

Reads `_meta/manifest.json` and `silver/universe_memberships.parquet` once per run
via `StorageBackend` (local disk or GCS ADC) and serves fast in-memory lookups for
one or more universes (taking the sorted deduplicated union of tickers).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import tempfile
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb

from massive_ingest.storage import StorageBackend, create_storage_backend

logger = logging.getLogger(__name__)

MEMBERSHIPS_REL_PATH = "silver/universe_memberships.parquet"
MANIFEST_REL_PATH = "_meta/manifest.json"


class CoverageError(ValueError):
    """Raised when a trading date falls outside a universe's verified coverage bounds."""


@dataclass(frozen=True)
class UniverseInterval:
    """Half-open `[valid_from, valid_to)` membership interval for one ticker."""

    universe_id: str
    symbol: str
    valid_from: dt.date
    valid_to: dt.date | None


@dataclass(frozen=True)
class ResolvedUniverse:
    """Resolved constituent set and deterministic fingerprint for a single trading date."""

    universes: tuple[str, ...]
    symbols: tuple[str, ...]
    universe_hash: str
    carried_forward: bool = False


def normalize_universe_names(names: Sequence[str] | None) -> tuple[str, ...]:
    """Normalize universe names into a sorted deduplicated uppercase tuple.

    `None`, empty lists, or sentinel values `"all"` / `"none"` return `()` (unfiltered).
    Comma-separated values (e.g. `["SP500,NDX"]`) are split automatically.
    """
    if not names:
        return ()
    tokens: list[str] = []
    for raw in names:
        for part in str(raw).split(","):
            cleaned = part.strip()
            if cleaned:
                tokens.append(cleaned)
    if not tokens:
        return ()
    if len(tokens) == 1 and tokens[0].lower() in {"all", "none"}:
        return ()
    return tuple(sorted({token.upper() for token in tokens}))


def compute_universe_hash(universes: Sequence[str], symbols: Sequence[str]) -> str:
    """Compute a deterministic 16-hex-char SHA-256 fingerprint for `(universes, symbols)`."""
    payload = json.dumps(
        {
            "universes": list(universes),
            "symbols": list(symbols),
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:16]


def _coerce_date(value: object) -> dt.date:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return dt.date.fromisoformat(str(value))


class UniverseCatalog:
    """In-memory point-in-time index constituent catalog backed by market-metadata Parquet."""

    def __init__(
        self,
        intervals_by_universe: dict[str, list[UniverseInterval]],
        coverage_by_universe: dict[str, tuple[dt.date, dt.date]],
        *,
        source_uri: str = "",
    ) -> None:
        self._intervals = intervals_by_universe
        self._coverage = coverage_by_universe
        self._source_uri = source_uri
        self._warned_carry_forward: set[str] = set()

    @property
    def source_uri(self) -> str:
        return self._source_uri

    @property
    def available_universes(self) -> tuple[str, ...]:
        return tuple(sorted(self._coverage))

    def coverage(self, universe_id: str) -> tuple[dt.date, dt.date]:
        uid = universe_id.strip().upper()
        if uid not in self._coverage:
            known = ", ".join(self.available_universes) or "<none>"
            raise KeyError(f"Unknown universe {uid!r}; available universes: {known}")
        return self._coverage[uid]

    @classmethod
    def load(
        cls,
        refdata_uri: str | Path,
        storage: StorageBackend | None = None,
    ) -> UniverseCatalog:
        """Load manifest and membership intervals once from local disk or GCS."""
        backend = storage if storage is not None else create_storage_backend(str(refdata_uri))
        manifest_raw = backend.read_text(MANIFEST_REL_PATH)
        if not manifest_raw:
            raise FileNotFoundError(
                f"market-metadata manifest not found at {backend.uri_for(MANIFEST_REL_PATH)}. "
                "Run `market-metadata build` first."
            )
        manifest_payload = json.loads(manifest_raw)
        raw_universes = manifest_payload.get("universes", {})
        if not isinstance(raw_universes, dict) or not raw_universes:
            raise ValueError(
                f"market-metadata manifest at {backend.uri_for(MANIFEST_REL_PATH)} "
                "contains no universes."
            )

        coverage_by_universe: dict[str, tuple[dt.date, dt.date]] = {}
        for uid, info in raw_universes.items():
            norm_uid = str(uid).strip().upper()
            coverage_by_universe[norm_uid] = (
                dt.date.fromisoformat(str(info["coverage_start"])),
                dt.date.fromisoformat(str(info["coverage_end"])),
            )

        intervals_by_universe: dict[str, list[UniverseInterval]] = defaultdict(list)
        with tempfile.TemporaryDirectory(prefix="forup_refdata_") as tmpdir:
            local_parquet = Path(tmpdir) / "universe_memberships.parquet"
            backend.download_file(MEMBERSHIPS_REL_PATH, local_parquet)
            parquet_sql = str(local_parquet).replace("'", "''")
            con = duckdb.connect(database=":memory:")
            try:
                rows = con.execute(
                    f"SELECT universe_id, symbol, valid_from, valid_to "
                    f"FROM read_parquet('{parquet_sql}')"
                ).fetchall()
            finally:
                con.close()

        for universe_id, symbol, valid_from, valid_to in rows:
            norm_uid = str(universe_id).strip().upper()
            intervals_by_universe[norm_uid].append(
                UniverseInterval(
                    universe_id=norm_uid,
                    symbol=str(symbol).strip(),
                    valid_from=_coerce_date(valid_from),
                    valid_to=_coerce_date(valid_to) if valid_to is not None else None,
                )
            )

        logger.info(
            "Loaded market-metadata catalog | uri=%s universes=%s intervals=%d",
            backend.root_uri,
            ",".join(sorted(coverage_by_universe)),
            sum(len(items) for items in intervals_by_universe.values()),
        )
        return cls(
            intervals_by_universe=dict(intervals_by_universe),
            coverage_by_universe=coverage_by_universe,
            source_uri=backend.root_uri,
        )

    def resolve(
        self,
        trading_date: dt.date,
        universes: Sequence[str],
        *,
        carry_forward_latest: bool = True,
    ) -> ResolvedUniverse:
        """Resolve the union of active constituents for `universes` on `trading_date`."""
        norm_universes = normalize_universe_names(universes)
        if not norm_universes:
            raise ValueError("resolve() requires at least one universe name.")

        symbol_set: set[str] = set()
        carried_forward = False

        for uid in norm_universes:
            cov_start, cov_end = self.coverage(uid)
            if trading_date < cov_start:
                raise CoverageError(
                    f"Date {trading_date.isoformat()} is before {uid} coverage start "
                    f"{cov_start.isoformat()} (coverage: {cov_start} .. {cov_end})."
                )

            effective_date = trading_date
            if trading_date > cov_end:
                if not carry_forward_latest:
                    raise CoverageError(
                        f"Date {trading_date.isoformat()} is after {uid} coverage end "
                        f"{cov_end.isoformat()} (coverage: {cov_start} .. {cov_end})."
                    )
                effective_date = cov_end
                carried_forward = True
                if uid not in self._warned_carry_forward:
                    self._warned_carry_forward.add(uid)
                    logger.warning(
                        "Date %s exceeds %s coverage_end (%s); carrying forward latest "
                        "open-ended constituents.",
                        trading_date.isoformat(),
                        uid,
                        cov_end.isoformat(),
                    )

            for iv in self._intervals.get(uid, ()):
                if iv.valid_from <= effective_date and (
                    iv.valid_to is None or effective_date < iv.valid_to
                ):
                    symbol_set.add(iv.symbol)

        symbols = tuple(sorted(symbol_set))
        return ResolvedUniverse(
            universes=norm_universes,
            symbols=symbols,
            universe_hash=compute_universe_hash(norm_universes, symbols),
            carried_forward=carried_forward,
        )
