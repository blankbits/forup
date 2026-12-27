"""Thin compatibility facade delegating storage and lake paths to `forup_lake`."""

from forup_lake.paths import (
    ew_benchmark_rel_path,
    ledger_lockbox_rel_path,
    ledger_run_rel_path,
    level_touches_rel_path,
    massive_dataset_rel_path,
    nbbo_features_rel_path,
    run_artifact_rel_path,
    trades_1s_rel_path,
)
from forup_lake.storage import (
    GCS_UPLOAD_CHUNK_SIZE,
    GCS_UPLOAD_TIMEOUT_SECONDS,
    GCSStorage,
    LocalStorage,
    StorageBackend,
    create_storage_backend,
    stage_local_input,
    verify_local_parquet,
)


def quotes_1s_rel_path(trading_date):
    return massive_dataset_rel_path("us_stocks_sip/quotes_v1", trading_date)


__all__ = [
    "GCSStorage",
    "GCS_UPLOAD_CHUNK_SIZE",
    "GCS_UPLOAD_TIMEOUT_SECONDS",
    "LocalStorage",
    "StorageBackend",
    "create_storage_backend",
    "ew_benchmark_rel_path",
    "ledger_lockbox_rel_path",
    "ledger_run_rel_path",
    "level_touches_rel_path",
    "massive_dataset_rel_path",
    "nbbo_features_rel_path",
    "quotes_1s_rel_path",
    "run_artifact_rel_path",
    "stage_local_input",
    "trades_1s_rel_path",
    "verify_local_parquet",
]
