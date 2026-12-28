"""Minimal plugin/registry contract for modular, versioned trading signal detectors."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable

import duckdb
from forup_lake.manifest import StageReceipt
from forup_lake.refdata import RefdataSnapshot
from forup_lake.storage import StorageBackend

from signals.config import SignalsConfig


@dataclass(frozen=True)
class ValidationIssue:
    detector: str
    trading_date: str
    rule: str
    detail: str


@dataclass(frozen=True)
class DetectorBuildResult:
    detector: str
    trading_date: dt.date
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    receipt: StageReceipt


class DetectorContext:
    """Shared read-only data lake handles and scratch/cache directories for a detector run."""

    def __init__(
        self,
        *,
        config: SignalsConfig,
        massive_storage: StorageBackend,
        refdata_storage: StorageBackend,
        derived_storage: StorageBackend,
        signals_storage: StorageBackend | None = None,
        refdata_loader: Callable[[bool], RefdataSnapshot] | None = None,
        known_derived_sizes: dict[str, int] | None = None,
        rollup_cache_dir: Path | None = None,
        scratch_root: Path | None = None,
    ) -> None:
        self.config = config
        self.massive_storage = massive_storage
        self.refdata_storage = refdata_storage
        self.derived_storage = derived_storage
        if signals_storage is None:
            raise ValueError(
                "DetectorContext requires explicit signals_storage (no derived_storage fallback)"
            )
        self.signals_storage = signals_storage
        self._refdata_loader = refdata_loader
        self._refdata_cache: RefdataSnapshot | None = None
        self._refdata_splits_loaded: bool = False
        self.known_derived_sizes = known_derived_sizes
        self.rollup_cache_dir = rollup_cache_dir
        self.scratch_root = scratch_root

    def refdata(self, *, require_splits: bool = False) -> RefdataSnapshot:
        if self._refdata_loader is not None:
            return self._refdata_loader(require_splits)
        if self._refdata_cache is None or (require_splits and not self._refdata_splits_loaded):
            self._refdata_cache = RefdataSnapshot.load(
                self.refdata_storage,
                universe_id=self.config.universe.universe_id,
                require_splits=require_splits,
            )
            self._refdata_splits_loaded = self._refdata_splits_loaded or require_splits
        return self._refdata_cache


@runtime_checkable
class SignalDetector(Protocol):
    """Plugin interface implemented by each independent signal or feature detector."""

    name: str
    dataset_id: str
    schema_version: int
    depends_on: tuple[str, ...]
    aliases: tuple[str, ...]
    uses_rollup_cache: bool
    description: str

    def output_prefix(self, config: SignalsConfig) -> str: ...

    def output_rel_path(self, trading_date: dt.date, config: SignalsConfig) -> str: ...

    def config_hash(self, config: SignalsConfig) -> str: ...

    def input_fingerprints(self, trading_date: dt.date, ctx: DetectorContext) -> dict[str, str]: ...

    def build_date(self, trading_date: dt.date, ctx: DetectorContext) -> DetectorBuildResult: ...

    def validate_date(
        self,
        trading_date: dt.date,
        *,
        config: SignalsConfig,
        signals_storage: StorageBackend,
        con: duckdb.DuckDBPyConnection,
        tmp_dir: Path,
    ) -> list[ValidationIssue]: ...


class DetectorRegistry:
    """Registry with alias lookup and topological dependency ordering."""

    def __init__(self) -> None:
        self._detectors: dict[str, SignalDetector] = {}
        self._aliases: dict[str, str] = {}

    def register(self, detector: SignalDetector) -> SignalDetector:
        canonical = detector.name.strip().lower()
        if not canonical:
            raise ValueError("Detector name must be non-empty.")
        if canonical in self._detectors or canonical in self._aliases:
            raise ValueError(f"Detector name or alias already registered: {canonical!r}")

        alias_keys: list[str] = []
        for raw_alias in detector.aliases:
            alias = raw_alias.strip().lower()
            if not alias or alias == canonical:
                continue
            if alias in self._detectors or alias in self._aliases or alias in alias_keys:
                raise ValueError(f"Detector alias already registered: {alias!r}")
            alias_keys.append(alias)

        self._detectors[canonical] = detector
        for alias in alias_keys:
            self._aliases[alias] = canonical
        return detector

    def get(self, name_or_alias: str) -> SignalDetector:
        key = name_or_alias.strip().lower()
        canonical = self._aliases.get(key, key)
        if canonical not in self._detectors:
            valid = ", ".join(sorted([*self._detectors, *self._aliases]))
            raise ValueError(f"Unknown detector {name_or_alias!r}; valid detectors: {valid}")
        return self._detectors[canonical]

    def _topo_sort(self) -> list[SignalDetector]:
        # Validate all declared dependencies exist before DFS.
        for name, det in self._detectors.items():
            for dep in det.depends_on:
                dep_key = dep.strip().lower()
                if dep_key not in self._detectors:
                    raise ValueError(f"Detector {name!r} depends on unknown detector {dep!r}")

        ordered: list[SignalDetector] = []
        state: dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=visited

        def visit(name: str) -> None:
            st = state.get(name, 0)
            if st == 2:
                return
            if st == 1:
                raise ValueError(f"Circular detector dependency involving {name!r}")
            state[name] = 1
            det = self._detectors[name]
            for dep in det.depends_on:
                visit(dep.strip().lower())
            state[name] = 2
            ordered.append(det)

        for name in self._detectors:
            visit(name)
        return ordered

    def all(self) -> list[SignalDetector]:
        """Return all registered detectors in topological dependency order."""
        return self._topo_sort()

    def names(self) -> tuple[str, ...]:
        """Return all registered detector names in topological order."""
        return tuple(d.name for d in self.all())

    def resolve(
        self,
        tokens: Iterable[str] | None = None,
        *,
        include_dependencies: bool = False,
    ) -> list[SignalDetector]:
        """Resolve comma-separated detector names/aliases (or `'all'`) in topological order."""
        topo = self._topo_sort()
        if tokens is None:
            return topo

        selected: set[str] = set()
        raw_list = list(tokens)
        if not raw_list:
            return topo

        for raw in raw_list:
            for part in str(raw).split(","):
                key = part.strip().lower()
                if not key:
                    continue
                if key == "all":
                    selected.update(self._detectors.keys())
                else:
                    selected.add(self.get(key).name.strip().lower())

        if not selected:
            return topo

        if include_dependencies:
            stack = list(selected)
            while stack:
                cur = self._detectors[stack.pop()]
                for dep in cur.depends_on:
                    dep_key = dep.strip().lower()
                    if dep_key not in selected:
                        selected.add(dep_key)
                        stack.append(dep_key)

        return [d for d in topo if d.name.strip().lower() in selected]


DEFAULT_REGISTRY = DetectorRegistry()
