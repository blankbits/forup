"""Configuration dataclasses, YAML loader, and `FORUP_*` environment overrides."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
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
    signals_uri: str | None = None
    scratch_dir: str | None = None

    def _uris(self):
        return resolve_lake_uris(
            self.root_uri,
            massive_uri=self.massive_uri,
            refdata_uri=self.refdata_uri,
            derived_uri=self.derived_uri,
            signals_uri=self.signals_uri,
        )

    def resolved_massive_uri(self) -> str:
        return self._uris().massive_uri

    def resolved_refdata_uri(self) -> str:
        return self._uris().refdata_uri

    def resolved_derived_uri(self) -> str:
        return self._uris().derived_uri

    def resolved_signals_uri(self) -> str:
        return self._uris().signals_uri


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
    duckdb_memory_limit: str = "4GB"
    duckdb_threads: int = 4


@dataclass(frozen=True)
class TodConfig:
    level_windows_td: tuple[int, ...] = (1, 5, 20, 60)
    tod_windows_td: tuple[int, ...] = (5, 20, 60)
    tod_bin_width_s: int = 10
    tod_v10s_pool_radius_bins: int = 2


@dataclass(frozen=True)
class LevelTouchesConfig:
    version: int = 1
    touch_epsilon_bps: float = 0.0
    retouch_mode: str = "none"
    retouch_excursion_bps: float = 25.0
    retouch_cooldown_s: int = 60
    z_eps: float = 0.05


@dataclass(frozen=True)
class SignalsConfig:
    storage: StorageConfig = field(default_factory=StorageConfig)
    universe: UniverseConfig = field(default_factory=UniverseConfig)
    parquet: ParquetConfig = field(default_factory=ParquetConfig)
    tod: TodConfig = field(default_factory=TodConfig)
    level_touches: LevelTouchesConfig = field(default_factory=LevelTouchesConfig)
    detectors: dict[str, dict[str, Any]] = field(default_factory=dict)


def _env_str(name: str, default: str | None) -> str | None:
    val = os.getenv(name, "").strip()
    return val if val else default


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def load_config(config_path: Path | None = None) -> SignalsConfig:
    """Load `SignalsConfig` from YAML (optional) and apply `FORUP_*` env overrides."""
    raw: dict[str, Any] = {}
    if config_path is not None and config_path.is_file():
        loaded = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            raw = loaded

    s_raw = raw.get("storage") or {}
    u_raw = raw.get("universe") or {}
    p_raw = raw.get("parquet") or {}
    t_raw = raw.get("tod") or raw.get("baselines") or {}
    lt_raw = raw.get("level_touches") or raw.get("candidates") or {}
    d_raw = raw.get("detectors") or {}

    storage = StorageConfig(
        root_uri=_env_str("FORUP_STORAGE_URI", str(s_raw.get("root_uri", "./data"))) or "./data",
        massive_uri=_env_str("FORUP_MASSIVE_URI", s_raw.get("massive_uri")),
        refdata_uri=_env_str("FORUP_REFDATA_URI", s_raw.get("refdata_uri")),
        derived_uri=_env_str("FORUP_DERIVED_URI", s_raw.get("derived_uri")),
        signals_uri=_env_str("FORUP_SIGNALS_URI", s_raw.get("signals_uri")),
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
            _env_str("FORUP_DUCKDB_MEMORY_LIMIT", str(p_raw.get("duckdb_memory_limit", "4GB")))
            or "4GB"
        ),
        duckdb_threads=_env_int("FORUP_DUCKDB_THREADS", int(p_raw.get("duckdb_threads", 4))),
    )
    tod = TodConfig(
        level_windows_td=tuple(int(x) for x in (t_raw.get("level_windows_td") or (1, 5, 20, 60))),
        tod_windows_td=tuple(int(x) for x in (t_raw.get("tod_windows_td") or (5, 20, 60))),
        tod_bin_width_s=int(t_raw.get("tod_bin_width_s", 10)),
        tod_v10s_pool_radius_bins=int(t_raw.get("tod_v10s_pool_radius_bins", 2)),
    )
    level_touches = LevelTouchesConfig(
        version=int(lt_raw.get("version", 1)),
        touch_epsilon_bps=float(lt_raw.get("touch_epsilon_bps", 0.0)),
        retouch_mode=str(lt_raw.get("retouch_mode", "none")).strip().lower(),
        retouch_excursion_bps=float(lt_raw.get("retouch_excursion_bps", 25.0)),
        retouch_cooldown_s=int(lt_raw.get("retouch_cooldown_s", 60)),
        z_eps=float(lt_raw.get("z_eps", 0.05)),
    )
    detectors: dict[str, dict[str, Any]] = {}
    if isinstance(d_raw, dict):
        for k, v in d_raw.items():
            if isinstance(v, dict):
                detectors[str(k)] = dict(v)

    return SignalsConfig(
        storage=storage,
        universe=universe,
        parquet=parquet,
        tod=tod,
        level_touches=level_touches,
        detectors=detectors,
    )
