"""Thin compatibility facade delegating storage and lake paths to `forup_lake`."""

from forup_lake.paths import (
    ew_benchmark_rel_path,
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
    rth_daily_summary_rel_path,
    session_levels_rel_path,
    tod_10s_daily_rel_path,
    trades_1s_rel_path,
)
from forup_lake.storage import (
    GCS_UPLOAD_CHUNK_SIZE,
    GCS_UPLOAD_TIMEOUT_SECONDS,
    GCSStorage,
    LocalStorage,
    StorageBackend,
    create_storage_backend,
    prune_staging_cache,
    stage_local_input,
    stage_local_inputs_parallel,
    verify_local_parquet,
)

__all__ = [
    "GCSStorage",
    "GCS_UPLOAD_CHUNK_SIZE",
    "GCS_UPLOAD_TIMEOUT_SECONDS",
    "LocalStorage",
    "StorageBackend",
    "create_storage_backend",
    "ew_benchmark_rel_path",
    "level_touches_rel_path",
    "massive_dataset_rel_path",
    "nbbo_features_rel_path",
    "prune_staging_cache",
    "rth_daily_summary_rel_path",
    "session_levels_rel_path",
    "stage_local_input",
    "stage_local_inputs_parallel",
    "tod_10s_daily_rel_path",
    "trades_1s_rel_path",
    "verify_local_parquet",
]
