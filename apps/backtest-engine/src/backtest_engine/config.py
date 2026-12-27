"""Configuration dataclasses, YAML loader, and `FORUP_*` environment overrides."""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from backtest_engine.lockbox import DEFAULT_RESEARCH_END_DATE


@dataclass(frozen=True)
class StorageConfig:
    root_uri: str = "./data"
    massive_uri: str | None = None
    refdata_uri: str | None = None
    derived_uri: str | None = None
    signals_uri: str | None = None
    experiments_uri: str | None = None
    scratch_dir: str | None = None

    def _uris(self):
        from forup_lake.paths import resolve_lake_uris

        return resolve_lake_uris(
            self.root_uri,
            massive_uri=self.massive_uri,
            refdata_uri=self.refdata_uri,
            derived_uri=self.derived_uri,
            signals_uri=self.signals_uri,
            experiments_uri=self.experiments_uri,
        )

    def resolved_massive_uri(self) -> str:
        return self._uris().massive_uri

    def resolved_refdata_uri(self) -> str:
        return self._uris().refdata_uri

    def resolved_derived_uri(self) -> str:
        return self._uris().derived_uri

    def resolved_signals_uri(self) -> str:
        return self._uris().signals_uri

    def resolved_experiments_uri(self) -> str:
        return self._uris().experiments_uri


@dataclass(frozen=True)
class UniverseConfig:
    universe_id: str = "SP500"
    candidates_version: int = 1
    nbbo_features_version: int = 1


@dataclass(frozen=True)
class ParquetConfig:
    parquet_version: str = "V2"
    compression: str = "ZSTD"
    compression_level: int = 9
    row_group_size: int = 500_000
    duckdb_memory_limit: str = "8GB"
    duckdb_threads: int = 4


@dataclass(frozen=True)
class LockboxConfig:
    research_max_date: dt.date = DEFAULT_RESEARCH_END_DATE


@dataclass(frozen=True)
class QuoteHygieneConfig:
    entry_delay_s: int = 1
    max_quote_age_s: float = 15.0
    max_spread_bps: float = 30.0
    reject_locked_or_crossed: bool = True
    rth_quotes_only: bool = True
    eod_buffer_before_close_s: int = 300


@dataclass(frozen=True)
class CVDefaultsConfig:
    mode: str = "rules"
    min_block_td: int = 60
    min_block_survival: float = 0.50
    vol_embargo_floor_td: int = 5
    walk_forward_test_block_td: int = 60
    walk_forward_expanding: bool = True


@dataclass(frozen=True)
class EngineConfig:
    storage: StorageConfig = field(default_factory=StorageConfig)
    universe: UniverseConfig = field(default_factory=UniverseConfig)
    parquet: ParquetConfig = field(default_factory=ParquetConfig)
    lockbox: LockboxConfig = field(default_factory=LockboxConfig)
    execution: QuoteHygieneConfig = field(default_factory=QuoteHygieneConfig)
    cv: CVDefaultsConfig = field(default_factory=CVDefaultsConfig)


def _env_str(name: str, default: str | None) -> str | None:
    val = os.getenv(name, "").strip()
    return val if val else default


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def load_config(config_path: Path | None = None) -> EngineConfig:
    """Load `EngineConfig` from YAML (optional) and apply `FORUP_*` env overrides."""
    raw: dict[str, Any] = {}
    if config_path is not None and config_path.is_file():
        loaded = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            raw = loaded

    s_raw = raw.get("storage") or {}
    u_raw = raw.get("universe") or {}
    p_raw = raw.get("parquet") or {}
    l_raw = raw.get("lockbox") or {}
    e_raw = raw.get("execution") or {}
    c_raw = raw.get("cv") or {}

    storage = StorageConfig(
        root_uri=_env_str("FORUP_STORAGE_URI", str(s_raw.get("root_uri", "./data"))) or "./data",
        massive_uri=_env_str("FORUP_MASSIVE_URI", s_raw.get("massive_uri")),
        refdata_uri=_env_str("FORUP_REFDATA_URI", s_raw.get("refdata_uri")),
        derived_uri=_env_str("FORUP_DERIVED_URI", s_raw.get("derived_uri")),
        signals_uri=_env_str("FORUP_SIGNALS_URI", s_raw.get("signals_uri")),
        experiments_uri=_env_str("FORUP_EXPERIMENTS_URI", s_raw.get("experiments_uri")),
        scratch_dir=_env_str("FORUP_SCRATCH_DIR", s_raw.get("scratch_dir")),
    )
    universe = UniverseConfig(
        universe_id=(
            _env_str("FORUP_UNIVERSE_ID", str(u_raw.get("universe_id", "SP500"))) or "SP500"
        ).upper(),
        candidates_version=int(u_raw.get("candidates_version", 1)),
        nbbo_features_version=int(u_raw.get("nbbo_features_version", 1)),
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

    max_date_raw = l_raw.get("research_max_date")
    research_max_date = (
        dt.date.fromisoformat(str(max_date_raw))
        if max_date_raw is not None
        else DEFAULT_RESEARCH_END_DATE
    )
    # Never allow YAML config to silently loosen the hard 2025 lockbox ceiling.
    if research_max_date > DEFAULT_RESEARCH_END_DATE:
        research_max_date = DEFAULT_RESEARCH_END_DATE
    lockbox = LockboxConfig(research_max_date=research_max_date)

    execution = QuoteHygieneConfig(
        entry_delay_s=int(e_raw.get("entry_delay_s", 1)),
        max_quote_age_s=float(e_raw.get("max_quote_age_s", 15.0)),
        max_spread_bps=float(e_raw.get("max_spread_bps", 30.0)),
        reject_locked_or_crossed=bool(e_raw.get("reject_locked_or_crossed", True)),
        rth_quotes_only=bool(e_raw.get("rth_quotes_only", True)),
        eod_buffer_before_close_s=int(e_raw.get("eod_buffer_before_close_s", 300)),
    )
    cv = CVDefaultsConfig(
        mode=str(c_raw.get("mode", "rules")).strip().lower(),
        min_block_td=int(c_raw.get("min_block_td", 60)),
        min_block_survival=float(c_raw.get("min_block_survival", 0.50)),
        vol_embargo_floor_td=int(c_raw.get("vol_embargo_floor_td", 5)),
        walk_forward_test_block_td=int(c_raw.get("walk_forward_test_block_td", 60)),
        walk_forward_expanding=bool(c_raw.get("walk_forward_expanding", True)),
    )
    return EngineConfig(
        storage=storage,
        universe=universe,
        parquet=parquet,
        lockbox=lockbox,
        execution=execution,
        cv=cv,
    )
