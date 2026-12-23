"""Typed configuration loading from YAML with environment variable overrides."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class MassiveConfig:
    endpoint_url: str = "https://files.massive.com"
    bucket: str = "flatfiles"
    region: str = "us-east-1"


@dataclass(frozen=True)
class StorageConfig:
    root_uri: str = "./data"
    keep_bronze: bool = True
    scratch_dir: str | None = None


@dataclass(frozen=True)
class SyncConfig:
    lookback_days: int = 7
    datasets: list[str] = field(
        default_factory=lambda: [
            "us_stocks_sip/day_aggs_v1",
            "us_stocks_sip/minute_aggs_v1",
            "us_stocks_sip/trades_v1",
        ]
    )
    max_retries: int = 3
    retry_backoff_seconds: float = 5.0


@dataclass(frozen=True)
class ParquetConfig:
    compression: str = "ZSTD"
    compression_level: int = 3
    row_group_size: int = 500_000
    duckdb_memory_limit: str = "4GB"
    duckdb_threads: int = 4


@dataclass(frozen=True)
class PipelineConfig:
    massive: MassiveConfig = field(default_factory=MassiveConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    sync: SyncConfig = field(default_factory=SyncConfig)
    parquet: ParquetConfig = field(default_factory=ParquetConfig)


def _parse_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def load_config(config_path: str | Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from YAML and apply `FORUP_*` env overrides."""
    raw: dict[str, Any] = {}
    if config_path is not None:
        path = Path(config_path)
        with path.open("r", encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh)
            if isinstance(loaded, dict):
                raw = loaded

    massive_raw = raw.get("massive", {}) or {}
    storage_raw = raw.get("storage", {}) or {}
    sync_raw = raw.get("sync", {}) or {}
    parquet_raw = raw.get("parquet", {}) or {}

    massive = MassiveConfig(
        endpoint_url=os.getenv(
            "MASSIVE_S3_ENDPOINT_URL",
            massive_raw.get("endpoint_url", MassiveConfig.endpoint_url),
        ),
        bucket=os.getenv(
            "MASSIVE_S3_BUCKET",
            massive_raw.get("bucket", MassiveConfig.bucket),
        ),
        region=os.getenv(
            "MASSIVE_S3_REGION",
            massive_raw.get("region", MassiveConfig.region),
        ),
    )

    keep_bronze_default = bool(storage_raw.get("keep_bronze", StorageConfig.keep_bronze))
    keep_bronze_env = os.getenv("FORUP_KEEP_BRONZE")
    storage = StorageConfig(
        root_uri=os.getenv(
            "FORUP_STORAGE_URI",
            storage_raw.get("root_uri", StorageConfig.root_uri),
        ),
        keep_bronze=_parse_bool(keep_bronze_env)
        if keep_bronze_env is not None
        else keep_bronze_default,
        scratch_dir=os.getenv("FORUP_SCRATCH_DIR", storage_raw.get("scratch_dir")),
    )

    datasets_env = os.getenv("FORUP_DATASETS")
    datasets = (
        [d.strip() for d in datasets_env.split(",") if d.strip()]
        if datasets_env
        else list(sync_raw.get("datasets", SyncConfig().datasets))
    )
    sync = SyncConfig(
        lookback_days=int(
            os.getenv(
                "FORUP_LOOKBACK_DAYS",
                sync_raw.get("lookback_days", SyncConfig.lookback_days),
            )
        ),
        datasets=datasets,
        max_retries=int(sync_raw.get("max_retries", SyncConfig.max_retries)),
        retry_backoff_seconds=float(
            sync_raw.get("retry_backoff_seconds", SyncConfig.retry_backoff_seconds)
        ),
    )

    parquet = ParquetConfig(
        compression=str(parquet_raw.get("compression", ParquetConfig.compression)),
        compression_level=int(
            parquet_raw.get("compression_level", ParquetConfig.compression_level)
        ),
        row_group_size=int(parquet_raw.get("row_group_size", ParquetConfig.row_group_size)),
        duckdb_memory_limit=os.getenv(
            "FORUP_DUCKDB_MEMORY_LIMIT",
            str(parquet_raw.get("duckdb_memory_limit", ParquetConfig.duckdb_memory_limit)),
        ),
        duckdb_threads=int(
            os.getenv(
                "FORUP_DUCKDB_THREADS",
                parquet_raw.get("duckdb_threads", ParquetConfig.duckdb_threads),
            )
        ),
    )

    return PipelineConfig(
        massive=massive,
        storage=storage,
        sync=sync,
        parquet=parquet,
    )


def get_massive_api_key(required: bool = True) -> str | None:
    """Return MASSIVE_API_KEY from the environment without storing it on config dataclasses."""
    value = os.getenv("MASSIVE_API_KEY", "").strip()
    if value:
        return value
    if required:
        raise ValueError(
            "Missing Massive API key. Set MASSIVE_API_KEY in your environment or .env file."
        )
    return None

