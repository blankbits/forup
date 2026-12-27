"""Configuration dataclasses, YAML loader, and `FORUP_*` environment overrides."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import yaml
from forup_lake.paths import resolve_lake_uris


@dataclass(frozen=True)
class StorageConfig:
    root_uri: str = "./data"
    massive_uri: str | None = None
    refdata_uri: str | None = None
    derived_uri: str | None = None
    scratch_dir: str | None = None

    def _uris(self):
        return resolve_lake_uris(
            self.root_uri,
            massive_uri=self.massive_uri,
            refdata_uri=self.refdata_uri,
            derived_uri=self.derived_uri,
        )

    def resolved_massive_uri(self) -> str:
        return self._uris().massive_uri

    def resolved_refdata_uri(self) -> str:
        return self._uris().refdata_uri

    def resolved_derived_uri(self) -> str:
        return self._uris().derived_uri


@dataclass(frozen=True)
class UniverseConfig:
    universe_id: str = "SP500"
    warmup_td: int = 60


@dataclass(frozen=True)
class ParquetConfig:
    parquet_version: str = "V2"
    compression: str = "ZSTD"
    compression_level: int = 9
    row_group_size: int = 500_000
    duckdb_memory_limit: str = "8GB"
    duckdb_threads: int = 4


@dataclass(frozen=True)
class BaselinesConfig:
    level_windows_td: tuple[int, ...] = (1, 5, 20, 60)
    tod_windows_td: tuple[int, ...] = (5, 20, 60)
    tod_bin_width_s: int = 10
    tod_v10s_pool_radius_bins: int = 2


@dataclass(frozen=True)
class DerivedMarketDataConfig:
    storage: StorageConfig = field(default_factory=StorageConfig)
    universe: UniverseConfig = field(default_factory=UniverseConfig)
    parquet: ParquetConfig = field(default_factory=ParquetConfig)
    baselines: BaselinesConfig = field(default_factory=BaselinesConfig)

    def stage_config_hash(self, stage: str) -> str:
        """Deterministic short SHA-256 fingerprint of stage-relevant configuration.

        Kept byte-for-byte compatible with `apps/candidate-pipeline` receipts so existing
        `_meta/{stage}/days/*.json` records remain valid.
        """
        payload: dict[str, Any]
        if stage == "trades_1s":
            payload = {
                "universe": asdict(self.universe),
                "correction_mode": "hybrid_live_and_settled",
            }
        elif stage == "session_levels":
            payload = {
                "universe": asdict(self.universe),
                "baselines": asdict(self.baselines),
            }
        elif stage == "ew_sp500_1s":
            payload = {
                "universe_id": self.universe.universe_id,
                "schema_version": 1,
            }
        else:
            payload = asdict(self)
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]


def _env_str(name: str, default: str | None) -> str | None:
    val = os.getenv(name, "").strip()
    return val if val else default


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def load_config(config_path: Path | None = None) -> DerivedMarketDataConfig:
    """Load `DerivedMarketDataConfig` from YAML (optional) and apply `FORUP_*` env overrides."""
    raw: dict[str, Any] = {}
    if config_path is not None and config_path.is_file():
        loaded = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            raw = loaded

    s_raw = raw.get("storage") or {}
    u_raw = raw.get("universe") or {}
    p_raw = raw.get("parquet") or {}
    b_raw = raw.get("baselines") or {}

    storage = StorageConfig(
        root_uri=_env_str("FORUP_STORAGE_URI", str(s_raw.get("root_uri", "./data"))) or "./data",
        massive_uri=_env_str("FORUP_MASSIVE_URI", s_raw.get("massive_uri")),
        refdata_uri=_env_str("FORUP_REFDATA_URI", s_raw.get("refdata_uri")),
        derived_uri=_env_str("FORUP_DERIVED_URI", s_raw.get("derived_uri")),
        scratch_dir=_env_str("FORUP_SCRATCH_DIR", s_raw.get("scratch_dir")),
    )
    universe = UniverseConfig(
        universe_id=(
            _env_str("FORUP_UNIVERSE_ID", str(u_raw.get("universe_id", "SP500"))) or "SP500"
        ).upper(),
        warmup_td=int(u_raw.get("warmup_td", 60)),
    )
    parquet = ParquetConfig(
        parquet_version=str(p_raw.get("parquet_version", "V2")).upper(),
        compression=str(p_raw.get("compression", "ZSTD")).upper(),
        compression_level=int(p_raw.get("compression_level", 9)),
        row_group_size=int(p_raw.get("row_group_size", 500_000)),
        duckdb_memory_limit=(
            _env_str("FORUP_DUCKDB_MEMORY_LIMIT", str(p_raw.get("duckdb_memory_limit", "8GB")))
            or "8GB"
        ),
        duckdb_threads=_env_int("FORUP_DUCKDB_THREADS", int(p_raw.get("duckdb_threads", 4))),
    )
    baselines = BaselinesConfig(
        level_windows_td=tuple(int(x) for x in (b_raw.get("level_windows_td") or (1, 5, 20, 60))),
        tod_windows_td=tuple(int(x) for x in (b_raw.get("tod_windows_td") or (5, 20, 60))),
        tod_bin_width_s=int(b_raw.get("tod_bin_width_s", 10)),
        tod_v10s_pool_radius_bins=int(b_raw.get("tod_v10s_pool_radius_bins", 2)),
    )
    return DerivedMarketDataConfig(
        storage=storage,
        universe=universe,
        parquet=parquet,
        baselines=baselines,
    )
