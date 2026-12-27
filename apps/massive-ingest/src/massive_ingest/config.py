"""Typed configuration loading from YAML with environment variable overrides."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_STREAM_THRESHOLD_BYTES = 12 * 1024 * 1024 * 1024  # 12 GiB
DEFAULT_SORT_MAX_SOURCE_BYTES = 3 * 1024 * 1024 * 1024  # 3 GiB
VALID_S3_READ_MODES = frozenset({"auto", "download", "stream"})
VALID_PARQUET_VERSIONS = frozenset({"V1", "V2"})
VALID_RUN_BACKENDS = frozenset({"auto", "cloud_run", "local"})

DEFAULT_DATASETS: tuple[str, ...] = (
    "us_stocks_sip/day_aggs_v1",
    "us_stocks_sip/minute_aggs_v1",
    "us_stocks_sip/trades_v1",
    "us_stocks_sip/quotes_v1",
)


@dataclass(frozen=True)
class MassiveConfig:
    endpoint_url: str = "https://files.massive.com"
    bucket: str = "flatfiles"
    region: str = "us-east-1"


@dataclass(frozen=True)
class StorageConfig:
    root_uri: str = "./data"
    keep_bronze: bool = False
    scratch_dir: str | None = None


@dataclass(frozen=True)
class SyncConfig:
    lookback_days: int = 7
    datasets: list[str] = field(default_factory=lambda: list(DEFAULT_DATASETS))
    max_retries: int = 3
    retry_backoff_seconds: float = 5.0
    end_of_run_retries: int = 1
    workers: int = 1
    s3_read_mode: str = "auto"
    stream_threshold_bytes: int = DEFAULT_STREAM_THRESHOLD_BYTES


@dataclass(frozen=True)
class ParquetConfig:
    parquet_version: str = "V2"
    compression: str = "ZSTD"
    compression_level: int = 9
    row_group_size: int = 500_000
    duckdb_memory_limit: str = "4GB"
    duckdb_threads: int = 4
    sort_max_source_bytes: int = DEFAULT_SORT_MAX_SOURCE_BYTES


@dataclass(frozen=True)
class RunControlConfig:
    backend: str = "auto"
    gcp_project: str | None = None
    gcp_region: str = "us-east1"
    cloud_run_job: str = "forup-massive-ingest"


@dataclass(frozen=True)
class PipelineConfig:
    massive: MassiveConfig = field(default_factory=MassiveConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    sync: SyncConfig = field(default_factory=SyncConfig)
    parquet: ParquetConfig = field(default_factory=ParquetConfig)
    run_control: RunControlConfig = field(default_factory=RunControlConfig)


def _parse_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def resolve_refdata_uri(storage_root_uri: str, configured_refdata_uri: str | None = None) -> str:
    """Resolve market-metadata refdata root URI for query-time universe joins."""
    if configured_refdata_uri and configured_refdata_uri.strip():
        return configured_refdata_uri.strip().rstrip("/")
    env_uri = os.getenv("FORUP_REFDATA_URI", "").strip()
    if env_uri:
        return env_uri.rstrip("/")
    trimmed = storage_root_uri.rstrip("/")
    if trimmed.endswith("/massive"):
        parent = trimmed[: -len("/massive")].rstrip("/")
        return f"{parent}/refdata"
    return f"{trimmed}/refdata"


def load_config(config_path: str | Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from YAML and apply `FORUP_*` env overrides."""
    from forup_lake.paths import resolve_lake_uris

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
    rc_raw = raw.get("run_control", {}) or {}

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

    env_massive_uri = os.getenv("FORUP_MASSIVE_URI", "").strip()
    env_storage_uri = os.getenv("FORUP_STORAGE_URI", "").strip()
    if env_massive_uri:
        resolved_root = env_massive_uri.rstrip("/")
    elif env_storage_uri:
        resolved_root = resolve_lake_uris(env_storage_uri).massive_uri
    else:
        resolved_root = str(storage_raw.get("root_uri", StorageConfig.root_uri))

    keep_bronze_default = bool(storage_raw.get("keep_bronze", StorageConfig.keep_bronze))
    keep_bronze_env = os.getenv("FORUP_KEEP_BRONZE")
    storage = StorageConfig(
        root_uri=resolved_root,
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
    s3_read_mode = (
        os.getenv("FORUP_S3_READ_MODE", str(sync_raw.get("s3_read_mode", SyncConfig.s3_read_mode)))
        .strip()
        .lower()
    )
    if s3_read_mode not in VALID_S3_READ_MODES:
        valid = ", ".join(sorted(VALID_S3_READ_MODES))
        raise ValueError(f"Invalid s3_read_mode {s3_read_mode!r}; expected one of: {valid}")

    workers = int(os.getenv("FORUP_WORKERS", sync_raw.get("workers", SyncConfig.workers)))
    if workers < 1:
        raise ValueError(f"workers must be >= 1, got {workers}")

    end_of_run_retries = max(
        0,
        int(
            os.getenv(
                "FORUP_END_OF_RUN_RETRIES",
                sync_raw.get("end_of_run_retries", SyncConfig.end_of_run_retries),
            )
        ),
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
        end_of_run_retries=end_of_run_retries,
        workers=workers,
        s3_read_mode=s3_read_mode,
        stream_threshold_bytes=int(
            os.getenv(
                "FORUP_STREAM_THRESHOLD_BYTES",
                sync_raw.get("stream_threshold_bytes", SyncConfig.stream_threshold_bytes),
            )
        ),
    )

    parquet_version = (
        os.getenv(
            "FORUP_PARQUET_VERSION",
            str(parquet_raw.get("parquet_version", ParquetConfig.parquet_version)),
        )
        .strip()
        .upper()
    )
    if parquet_version not in VALID_PARQUET_VERSIONS:
        valid_pv = ", ".join(sorted(VALID_PARQUET_VERSIONS))
        raise ValueError(
            f"Invalid parquet_version {parquet_version!r}; expected one of: {valid_pv}"
        )

    parquet = ParquetConfig(
        parquet_version=parquet_version,
        compression=str(parquet_raw.get("compression", ParquetConfig.compression)),
        compression_level=int(
            os.getenv(
                "FORUP_PARQUET_COMPRESSION_LEVEL",
                parquet_raw.get("compression_level", ParquetConfig.compression_level),
            )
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
        sort_max_source_bytes=int(
            os.getenv(
                "FORUP_SORT_MAX_SOURCE_BYTES",
                parquet_raw.get("sort_max_source_bytes", ParquetConfig.sort_max_source_bytes),
            )
        ),
    )

    backend = (
        os.getenv("FORUP_RUN_BACKEND", str(rc_raw.get("backend", RunControlConfig.backend)))
        .strip()
        .lower()
    )
    if backend not in VALID_RUN_BACKENDS:
        valid_b = ", ".join(sorted(VALID_RUN_BACKENDS))
        raise ValueError(f"Invalid run backend {backend!r}; expected one of: {valid_b}")

    gcp_project = os.getenv("FORUP_GCP_PROJECT", rc_raw.get("gcp_project"))
    if gcp_project is not None:
        gcp_project = gcp_project.strip() or None

    run_control = RunControlConfig(
        backend=backend,
        gcp_project=gcp_project,
        gcp_region=os.getenv(
            "FORUP_GCP_REGION",
            str(rc_raw.get("gcp_region", RunControlConfig.gcp_region)),
        ).strip(),
        cloud_run_job=os.getenv(
            "FORUP_CLOUD_RUN_JOB",
            str(rc_raw.get("cloud_run_job", RunControlConfig.cloud_run_job)),
        ).strip(),
    )

    return PipelineConfig(
        massive=massive,
        storage=storage,
        sync=sync,
        parquet=parquet,
        run_control=run_control,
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
