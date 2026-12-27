"""Thin compatibility facade delegating storage and lake URI resolution to `forup_lake`."""

from forup_lake.paths import resolve_lake_uris
from forup_lake.storage import (
    GCSStorage,
    LocalStorage,
    StorageBackend,
    create_storage_backend,
)


def default_storage_uri() -> str:
    """Resolve default refdata URI (`FORUP_REFDATA_URI`, `<FORUP_STORAGE_URI>/refdata`, etc.)."""
    return resolve_lake_uris().refdata_uri


def default_massive_storage_uri() -> str:
    """Resolve default Massive URI (`FORUP_MASSIVE_URI`, `<FORUP_STORAGE_URI>/massive`, etc.)."""
    return resolve_lake_uris().massive_uri


__all__ = [
    "GCSStorage",
    "LocalStorage",
    "StorageBackend",
    "create_storage_backend",
    "default_massive_storage_uri",
    "default_storage_uri",
]
