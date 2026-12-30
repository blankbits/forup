"""Compile canonical universe seed CSVs into Silver SCD Type 2 Parquet tables.

Each universe lives under `seeds/<universe>/` with two files:
- `coverage.json`: `universe_id`, `coverage_start`, `coverage_end`, optional `count_bounds`,
  `description`, and `reference_sources`.
- `memberships.csv`: flat half-open `[valid_from, valid_to)` intervals with columns
  `symbol,valid_from,valid_to,composite_figi,share_class_figi,cik,name`.

`build_refdata` automatically discovers every subdirectory containing both files, so
adding a new universe (`seeds/ndx/`, `seeds/rut/`, etc.) requires zero code changes.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import duckdb
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import parquet_copy_options, quote_sql_str
from forup_lake.paths import refdata_memberships_rel_path, resolve_lake_uris
from forup_lake.refdata import sha256_file as _sha256_file
from forup_lake.storage import create_storage_backend, verify_local_parquet

FORMAT_VERSION = 2
SCHEMA_VERSION = 1
MEMBERSHIPS_REL_PATH = refdata_memberships_rel_path()
MANIFEST_REL_PATH = "_meta/manifest.json"
MEMBERSHIPS_CSV_COLUMNS = [
    "symbol",
    "valid_from",
    "valid_to",
    "composite_figi",
    "share_class_figi",
    "cik",
    "name",
]


@dataclass(frozen=True)
class MembershipInterval:
    """Half-open `[valid_from, valid_to)` membership interval for one symbol."""

    universe_id: str
    symbol: str
    valid_from: dt.date
    valid_to: dt.date | None
    name: str
    composite_figi: str | None = None
    share_class_figi: str | None = None
    cik: str | None = None


@dataclass(frozen=True)
class UniverseBuildStats:
    """Summary metrics recorded in `_meta/manifest.json` per universe."""

    universe_id: str
    coverage_start: str
    coverage_end: str
    row_count: int
    active_count: int
    distinct_symbols: int
    figi_resolved_rows: int
    figi_total_rows: int


@dataclass(frozen=True)
class BuildResult:
    """Output artifact locations and per-universe stats for a build run."""

    storage_uri: str
    parquet_uri: str
    manifest_uri: str
    universes: dict[str, UniverseBuildStats]


def validate_no_overlaps(intervals: list[MembershipInterval]) -> None:
    """Assert zero overlapping `[valid_from, valid_to)` ranges per `(universe_id, symbol)`."""
    grouped: dict[tuple[str, str], list[MembershipInterval]] = defaultdict(list)
    for iv in intervals:
        grouped[(iv.universe_id, iv.symbol)].append(iv)

    for (universe_id, symbol), group in grouped.items():
        ordered = sorted(group, key=lambda x: x.valid_from)
        for idx, iv in enumerate(ordered):
            if iv.valid_to is not None and iv.valid_to <= iv.valid_from:
                raise ValueError(
                    f"Invalid interval for {universe_id}/{symbol}: "
                    f"[{iv.valid_from}, {iv.valid_to})"
                )
            if idx + 1 < len(ordered):
                nxt = ordered[idx + 1]
                if iv.valid_to is None or iv.valid_to > nxt.valid_from:
                    raise ValueError(
                        f"Overlapping intervals for {universe_id}/{symbol}: "
                        f"[{iv.valid_from}, {iv.valid_to}) and [{nxt.valid_from}, {nxt.valid_to})"
                    )

    by_figi: dict[tuple[str, str], list[MembershipInterval]] = defaultdict(list)
    for iv in intervals:
        figi = (iv.composite_figi or "").strip()
        cik = (iv.cik or "").strip()
        key = figi or (f"CIK:{cik}:{iv.symbol.upper()}" if cik else f"TICKER:{iv.symbol.upper()}")
        by_figi[(iv.universe_id, key)].append(iv)

    for (universe_id, figi), group in by_figi.items():
        ordered = sorted(group, key=lambda x: x.valid_from)
        for idx, iv in enumerate(ordered):
            if idx + 1 < len(ordered):
                nxt = ordered[idx + 1]
                if iv.valid_to is None or iv.valid_to > nxt.valid_from:
                    raise ValueError(
                        f"Overlapping intervals for {universe_id}/{figi} "
                        f"({iv.symbol} vs {nxt.symbol}): "
                        f"[{iv.valid_from}, {iv.valid_to}) and [{nxt.valid_from}, {nxt.valid_to})"
                    )

    # Enforce 1-to-1 consistency between share_class_figi and composite_figi per universe,
    # and prevent overlapping [valid_from, valid_to) ranges on the same share_class_figi.
    sc_to_figis: dict[tuple[str, str], set[str]] = defaultdict(set)
    figi_to_scs: dict[tuple[str, str], set[str]] = defaultdict(set)
    by_sc: dict[tuple[str, str], list[MembershipInterval]] = defaultdict(list)
    for iv in intervals:
        sc = (iv.share_class_figi or "").strip()
        figi = (iv.composite_figi or "").strip()
        if sc:
            by_sc[(iv.universe_id, sc)].append(iv)
        if sc and figi:
            sc_to_figis[(iv.universe_id, sc)].add(figi)
            figi_to_scs[(iv.universe_id, figi)].add(sc)

    for (universe_id, sc), figis in sorted(sc_to_figis.items()):
        if len(figis) > 1:
            raise ValueError(
                f"Inconsistent share_class_figi {sc} in {universe_id}: "
                f"maps to multiple composite_figis {sorted(figis)}"
            )

    for (universe_id, figi), scs in sorted(figi_to_scs.items()):
        if len(scs) > 1:
            raise ValueError(
                f"Inconsistent composite_figi {figi} in {universe_id}: "
                f"maps to multiple share_class_figis {sorted(scs)}"
            )

    for (universe_id, sc), group in by_sc.items():
        ordered = sorted(group, key=lambda x: x.valid_from)
        for idx, iv in enumerate(ordered):
            if idx + 1 < len(ordered):
                nxt = ordered[idx + 1]
                if iv.valid_to is None or iv.valid_to > nxt.valid_from:
                    raise ValueError(
                        f"Overlapping intervals for {universe_id}/share_class_figi={sc} "
                        f"({iv.symbol} vs {nxt.symbol}): "
                        f"[{iv.valid_from}, {iv.valid_to}) and [{nxt.valid_from}, {nxt.valid_to})"
                    )


def validate_count_bounds(
    universe_id: str,
    intervals: list[MembershipInterval],
    coverage_start: dt.date,
    coverage_end: dt.date,
    count_bounds: tuple[int, int] | None,
) -> None:
    """Assert active count stays within `count_bounds` across every interval boundary date."""
    if count_bounds is None:
        return
    low, high = count_bounds
    boundary_dates: set[dt.date] = {coverage_start, coverage_end}
    for iv in intervals:
        boundary_dates.add(iv.valid_from)
        if iv.valid_to is not None and coverage_start <= iv.valid_to <= coverage_end:
            boundary_dates.add(iv.valid_to)

    for check_date in sorted(boundary_dates):
        active_count = sum(
            1
            for iv in intervals
            if iv.valid_from <= check_date and (iv.valid_to is None or check_date < iv.valid_to)
        )
        if not (low <= active_count <= high):
            raise ValueError(
                f"{universe_id} active count {active_count} on {check_date.isoformat()} "
                f"is outside bounds [{low}, {high}]"
            )


def load_universe_seed(
    seed_dir: Path,
) -> tuple[str, list[MembershipInterval], dt.date, dt.date, list[Path]]:
    """Load and validate a canonical `coverage.json` + `memberships.csv` seed directory."""
    coverage_path = seed_dir / "coverage.json"
    memberships_path = seed_dir / "memberships.csv"
    if not coverage_path.is_file():
        raise FileNotFoundError(f"Missing coverage metadata: {coverage_path}")
    if not memberships_path.is_file():
        raise FileNotFoundError(f"Missing canonical memberships CSV: {memberships_path}")

    cov_payload = json.loads(coverage_path.read_text(encoding="utf-8"))
    universe_id = str(cov_payload.get("universe_id") or seed_dir.name).strip().upper()
    coverage_start = dt.date.fromisoformat(str(cov_payload["coverage_start"]))
    coverage_end = dt.date.fromisoformat(str(cov_payload["coverage_end"]))
    if coverage_end < coverage_start:
        raise ValueError(
            f"{universe_id} coverage_end ({coverage_end}) precedes "
            f"coverage_start ({coverage_start})"
        )

    raw_bounds = cov_payload.get("count_bounds")
    count_bounds: tuple[int, int] | None = None
    if raw_bounds is not None:
        if (
            not isinstance(raw_bounds, list)
            or len(raw_bounds) != 2
            or not all(isinstance(x, int) for x in raw_bounds)
        ):
            raise ValueError(
                f"{coverage_path} count_bounds must be a 2-element integer list, got {raw_bounds!r}"
            )
        count_bounds = (raw_bounds[0], raw_bounds[1])

    required_cols = {"symbol", "valid_from", "valid_to", "name"}
    intervals: list[MembershipInterval] = []
    with memberships_path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames is None or not required_cols.issubset(set(reader.fieldnames)):
            raise ValueError(
                f"{memberships_path} must contain columns {sorted(required_cols)}, "
                f"got {reader.fieldnames}"
            )
        for line_no, row in enumerate(reader, start=2):
            symbol = (row.get("symbol") or "").strip()
            name = (row.get("name") or "").strip()
            raw_vf = (row.get("valid_from") or "").strip()
            raw_vt = (row.get("valid_to") or "").strip()
            if not symbol:
                raise ValueError(f"{memberships_path}:{line_no} has an empty symbol")
            if not name:
                raise ValueError(f"{memberships_path}:{line_no} has an empty name for {symbol!r}")
            if not raw_vf:
                raise ValueError(
                    f"{memberships_path}:{line_no} has an empty valid_from for {symbol!r}"
                )
            valid_from = dt.date.fromisoformat(raw_vf)
            valid_to = dt.date.fromisoformat(raw_vt) if raw_vt else None

            if valid_from < coverage_start or valid_from > coverage_end:
                raise ValueError(
                    f"{memberships_path}:{line_no} valid_from {valid_from} for {symbol!r} "
                    f"is outside [{coverage_start} .. {coverage_end}]"
                )
            if valid_to is not None and valid_to <= valid_from:
                raise ValueError(
                    f"{memberships_path}:{line_no} invalid interval for {symbol!r}: "
                    f"[{valid_from}, {valid_to})"
                )

            intervals.append(
                MembershipInterval(
                    universe_id=universe_id,
                    symbol=symbol,
                    valid_from=valid_from,
                    valid_to=valid_to,
                    name=name,
                    composite_figi=(row.get("composite_figi") or "").strip() or None,
                    share_class_figi=(row.get("share_class_figi") or "").strip() or None,
                    cik=(row.get("cik") or "").strip() or None,
                )
            )

    intervals.sort(key=lambda x: (x.universe_id, x.symbol, x.valid_from))
    validate_no_overlaps(intervals)
    validate_count_bounds(universe_id, intervals, coverage_start, coverage_end, count_bounds)
    return universe_id, intervals, coverage_start, coverage_end, [coverage_path, memberships_path]


def _write_memberships_parquet(intervals: list[MembershipInterval], dest_path: Path) -> None:
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            """
            CREATE TABLE universe_memberships (
                universe_id VARCHAR NOT NULL,
                ticker VARCHAR NOT NULL,
                valid_from DATE NOT NULL,
                valid_to DATE,
                name VARCHAR NOT NULL,
                composite_figi VARCHAR,
                share_class_figi VARCHAR,
                cik VARCHAR
            )
            """
        )
        rows = [
            (
                iv.universe_id,
                iv.symbol,
                iv.valid_from,
                iv.valid_to,
                iv.name,
                iv.composite_figi,
                iv.share_class_figi,
                iv.cik,
            )
            for iv in intervals
        ]
        if rows:
            con.executemany(
                "INSERT INTO universe_memberships VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
        dest_path_sql = quote_sql_str(str(dest_path))
        copy_opts = parquet_copy_options()
        con.execute(
            f"""
            COPY (
                SELECT *
                FROM universe_memberships
                ORDER BY universe_id, ticker, valid_from
            ) TO {dest_path_sql} ({copy_opts})
            """
        )
    finally:
        con.close()


def default_seeds_root() -> Path:
    """Locate `apps/refdata/seeds` relative to the package or cwd."""
    cwd_candidate = Path("seeds")
    if cwd_candidate.is_dir() and any(
        (child / "memberships.csv").is_file() for child in cwd_candidate.iterdir() if child.is_dir()
    ):
        return cwd_candidate
    return Path(__file__).resolve().parents[2] / "seeds"


def discover_seed_dirs(seeds_root: Path) -> list[Path]:
    """Return all universe seed subdirectories containing `coverage.json` + `memberships.csv`."""
    if not seeds_root.is_dir():
        raise FileNotFoundError(f"Seeds root directory does not exist: {seeds_root}")
    dirs = sorted(
        child
        for child in seeds_root.iterdir()
        if child.is_dir()
        and (child / "coverage.json").is_file()
        and (child / "memberships.csv").is_file()
    )
    if not dirs:
        raise FileNotFoundError(
            f"No universe seed directories (with coverage.json + memberships.csv) in {seeds_root}"
        )
    return dirs


def build_refdata(
    seeds_root: Path | None = None,
    storage_uri: str | Path | None = None,
) -> BuildResult:
    """Compile all discovered universe seed CSVs into Silver ZSTD Parquet and manifest."""
    resolved_seeds = Path(seeds_root) if seeds_root is not None else default_seeds_root()
    resolved_uri = str(storage_uri) if storage_uri is not None else resolve_lake_uris().refdata_uri
    storage = create_storage_backend(resolved_uri)

    all_intervals: list[MembershipInterval] = []
    universe_manifests: dict[str, dict] = {}
    universe_stats: dict[str, UniverseBuildStats] = {}

    for seed_dir in discover_seed_dirs(resolved_seeds):
        universe_id, intervals, cov_start, cov_end, source_files = load_universe_seed(seed_dir)
        if universe_id in universe_stats:
            raise ValueError(f"Duplicate universe_id {universe_id!r} found under {resolved_seeds}")
        all_intervals.extend(intervals)

        active_count = sum(1 for iv in intervals if iv.valid_to is None)
        distinct_symbols = len({iv.symbol for iv in intervals})
        figi_resolved = sum(1 for iv in intervals if iv.composite_figi is not None)
        stats = UniverseBuildStats(
            universe_id=universe_id,
            coverage_start=cov_start.isoformat(),
            coverage_end=cov_end.isoformat(),
            row_count=len(intervals),
            active_count=active_count,
            distinct_symbols=distinct_symbols,
            figi_resolved_rows=figi_resolved,
            figi_total_rows=len(intervals),
        )
        universe_stats[universe_id] = stats
        cov_payload = json.loads((seed_dir / "coverage.json").read_text(encoding="utf-8"))
        universe_manifests[universe_id] = {
            "name": str(cov_payload.get("name") or universe_id),
            "coverage_start": stats.coverage_start,
            "coverage_end": stats.coverage_end,
            "row_count": stats.row_count,
            "active_count": stats.active_count,
            "distinct_symbols": stats.distinct_symbols,
            "figi_resolved_rows": stats.figi_resolved_rows,
            "figi_total_rows": stats.figi_total_rows,
            "description": str(cov_payload.get("description") or ""),
            "reference_sources": list(cov_payload.get("reference_sources") or []),
            "sources": {
                p.name: _sha256_file(p) for p in sorted(source_files, key=lambda x: x.name)
            },
        }

    with tempfile.TemporaryDirectory(prefix="refdata_") as tmpdir:
        local_parquet = Path(tmpdir) / "universe_memberships.parquet"
        _write_memberships_parquet(all_intervals, local_parquet)
        schema_errors = validate_parquet_schema(
            local_parquet, "refdata.silver.universe_memberships"
        )
        if schema_errors:
            raise RuntimeError(
                f"universe_memberships schema drift: {schema_errors}"
            )
        ok, v_reason = verify_local_parquet(local_parquet)
        if not ok:
            raise OSError(f"Local memberships parquet failed verification: {v_reason}")
        parquet_uri = storage.upload_file(local_parquet, MEMBERSHIPS_REL_PATH)

    existing_manifest_raw = storage.read_text(MANIFEST_REL_PATH)
    existing_manifest = json.loads(existing_manifest_raw) if existing_manifest_raw else {}
    tables = {"universe_memberships": MEMBERSHIPS_REL_PATH}
    existing_tables = existing_manifest.get("tables")
    if isinstance(existing_tables, dict) and "splits" in existing_tables:
        tables["splits"] = existing_tables["splits"]

    manifest_payload: dict[str, object] = {
        "format_version": FORMAT_VERSION,
        "schema_version": SCHEMA_VERSION,
        "built_at_utc": dt.datetime.now(dt.UTC).isoformat(),
        "tables": tables,
        "universes": universe_manifests,
    }
    if "splits" in existing_manifest:
        manifest_payload["splits"] = existing_manifest["splits"]

    manifest_uri = storage.write_text(
        MANIFEST_REL_PATH,
        json.dumps(manifest_payload, indent=2, sort_keys=False) + "\n",
    )

    return BuildResult(
        storage_uri=storage.root_uri,
        parquet_uri=parquet_uri,
        manifest_uri=manifest_uri,
        universes=universe_stats,
    )
