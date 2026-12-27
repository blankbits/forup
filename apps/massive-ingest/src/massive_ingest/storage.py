"""Thin compatibility facade delegating storage and lake paths to `forup_lake`."""

from forup_lake.paths import (
    massive_bronze_rel_path as bronze_relative_path,
)
from forup_lake.paths import (
    massive_dataset_rel_path as silver_relative_path,
)
from forup_lake.storage import (
    GCS_UPLOAD_CHUNK_SIZE,
    GCS_UPLOAD_TIMEOUT_SECONDS,
    GCSStorage,
    LocalStorage,
    StorageBackend,
    create_storage_backend,
    verify_local_parquet,
)

__all__ = [
    "GCSStorage",
    "GCS_UPLOAD_CHUNK_SIZE",
    "GCS_UPLOAD_TIMEOUT_SECONDS",
    "LocalStorage",
    "StorageBackend",
    "bronze_relative_path",
    "create_storage_backend",
    "silver_relative_path",
    "verify_local_parquet",
]
