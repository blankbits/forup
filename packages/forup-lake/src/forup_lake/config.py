"""Shared lake storage configuration dataclass wrapping `forup_lake.paths.resolve_lake_uris`."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from forup_lake.paths import DEFAULT_LAKE_URI, LakeURIs, resolve_lake_uris


def env_str(name: str, default: str | None = None) -> str | None:
    """Return stripped env var value if non-empty, else `default`."""
    raw = os.environ.get(name)
    if raw is None:
        return default
    cleaned = raw.strip()
    return cleaned if cleaned else default


def env_int(name: str, default: int) -> int:
    """Return integer env var value if set and non-empty, else `default`."""
    raw = env_str(name)
    return int(raw) if raw is not None else default


@dataclass(frozen=True)
class ParquetConfig:
    """Shared DuckDB/Parquet writer settings across `forup` Python apps."""

    parquet_version: str = "V2"
    compression: str = "zstd"
    compression_level: int = 3
    row_group_size: int = 100_000
    duckdb_memory_limit: str = "4GB"
    duckdb_threads: int = 4
    duckdb_temp_dir: str | None = None


@dataclass(frozen=True)
class LakeStorageConfig:
    """Uniform lake storage configuration shared across `forup` Python apps."""

    root_uri: str = DEFAULT_LAKE_URI
    massive_uri: str | None = None
    refdata_uri: str | None = None
    derived_uri: str | None = None
    signals_uri: str | None = None
    experiments_uri: str | None = None
    scratch_dir: str | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any] | None = None) -> LakeStorageConfig:
        """Build a `LakeStorageConfig` from a YAML mapping overridden by `FORUP_*` env vars."""
        m = raw or {}
        return cls(
            root_uri=env_str("FORUP_STORAGE_URI", str(m.get("root_uri") or DEFAULT_LAKE_URI))
            or DEFAULT_LAKE_URI,
            massive_uri=env_str("FORUP_MASSIVE_URI", m.get("massive_uri")),
            refdata_uri=env_str("FORUP_REFDATA_URI", m.get("refdata_uri")),
            derived_uri=env_str("FORUP_DERIVED_URI", m.get("derived_uri")),
            signals_uri=env_str("FORUP_SIGNALS_URI", m.get("signals_uri")),
            experiments_uri=env_str("FORUP_EXPERIMENTS_URI", m.get("experiments_uri")),
            scratch_dir=env_str("FORUP_SCRATCH_DIR", m.get("scratch_dir")),
        )

    def uris(self) -> LakeURIs:
        return resolve_lake_uris(
            self.root_uri,
            massive_uri=self.massive_uri,
            refdata_uri=self.refdata_uri,
            derived_uri=self.derived_uri,
            signals_uri=self.signals_uri,
            experiments_uri=self.experiments_uri,
        )

    def resolved_massive_uri(self) -> str:
        return self.uris().massive_uri

    def resolved_refdata_uri(self) -> str:
        return self.uris().refdata_uri

    def resolved_derived_uri(self) -> str:
        return self.uris().derived_uri

    def resolved_signals_uri(self) -> str:
        return self.uris().signals_uri

    def resolved_experiments_uri(self) -> str:
        return self.uris().experiments_uri


StorageConfig = LakeStorageConfig
