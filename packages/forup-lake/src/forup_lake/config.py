"""Shared lake storage configuration dataclass wrapping `forup_lake.paths.resolve_lake_uris`."""

from __future__ import annotations

from dataclasses import dataclass

from forup_lake.paths import DEFAULT_LAKE_URI, LakeURIs, resolve_lake_uris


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
