"""Minimal local and GCS storage backends mirroring `apps/massive-ingest` conventions.

Relative paths under `root_uri`:
- Silver Parquet:  silver/universe_memberships.parquet
- Metadata:        _meta/manifest.json
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from typing import Protocol


def default_storage_uri() -> str:
    """Resolve the default refdata storage URI from environment variables.

    Precedence:
    1. `FORUP_REFDATA_URI`
    2. `<FORUP_STORAGE_URI>/refdata`
    3. `./data/refdata`
    """
    refdata_uri = os.environ.get("FORUP_REFDATA_URI", "").strip()
    if refdata_uri:
        return refdata_uri.rstrip("/")
    storage_uri = os.environ.get("FORUP_STORAGE_URI", "").strip()
    if storage_uri:
        return f"{storage_uri.rstrip('/')}/refdata"
    return "./data/refdata"


class StorageBackend(Protocol):
    """Minimal storage interface shared by local disk and GCS."""

    @property
    def root_uri(self) -> str: ...

    def uri_for(self, relative_path: str) -> str: ...

    def exists(self, relative_path: str) -> bool: ...

    def upload_file(self, local_path: Path, relative_path: str) -> str: ...

    def read_text(self, relative_path: str) -> str | None: ...

    def write_text(self, relative_path: str, content: str) -> str: ...


class LocalStorage:
    """Local filesystem storage backend with atomic file writes."""

    def __init__(self, root_dir: str | Path) -> None:
        self._root = Path(root_dir).expanduser().resolve()
        self._root.mkdir(parents=True, exist_ok=True)

    @property
    def root_uri(self) -> str:
        return str(self._root)

    def _resolve(self, relative_path: str) -> Path:
        return self._root / relative_path.lstrip("/")

    def uri_for(self, relative_path: str) -> str:
        return str(self._resolve(relative_path))

    def exists(self, relative_path: str) -> bool:
        return self._resolve(relative_path).is_file()

    def upload_file(self, local_path: Path, relative_path: str) -> str:
        dest = self._resolve(relative_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.tmp.{os.getpid()}")
        try:
            shutil.copy2(local_path, tmp)
            os.replace(tmp, dest)
        finally:
            if tmp.exists():
                tmp.unlink()
        return str(dest)

    def read_text(self, relative_path: str) -> str | None:
        target = self._resolve(relative_path)
        if not target.is_file():
            return None
        return target.read_text(encoding="utf-8")

    def write_text(self, relative_path: str, content: str) -> str:
        dest = self._resolve(relative_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.tmp.{os.getpid()}")
        try:
            tmp.write_text(content, encoding="utf-8")
            os.replace(tmp, dest)
        finally:
            if tmp.exists():
                tmp.unlink()
        return str(dest)


class GCSStorage:
    """Google Cloud Storage backend (`gs://<bucket>[/<prefix>]`)."""

    def __init__(self, gcs_uri: str, client: object | None = None) -> None:
        if not gcs_uri.startswith("gs://"):
            raise ValueError(f"Expected gs:// URI, got: {gcs_uri}")
        stripped = gcs_uri[len("gs://") :].strip("/")
        parts = stripped.split("/", 1)
        self._bucket_name = parts[0]
        self._prefix = parts[1].strip("/") if len(parts) > 1 else ""
        if not self._bucket_name:
            raise ValueError(f"Missing bucket name in URI: {gcs_uri}")

        if client is None:
            try:
                from google.cloud import storage  # type: ignore[import-untyped]
            except ImportError as exc:
                raise RuntimeError(
                    "GCS storage requires the `gcs` extra: pip install -e '.[gcs]'"
                ) from exc
            client = storage.Client()

        self._client = client
        self._bucket = self._client.bucket(self._bucket_name)

    @property
    def root_uri(self) -> str:
        if self._prefix:
            return f"gs://{self._bucket_name}/{self._prefix}"
        return f"gs://{self._bucket_name}"

    def _blob_name(self, relative_path: str) -> str:
        clean = relative_path.lstrip("/")
        return f"{self._prefix}/{clean}" if self._prefix else clean

    def uri_for(self, relative_path: str) -> str:
        return f"gs://{self._bucket_name}/{self._blob_name(relative_path)}"

    def exists(self, relative_path: str) -> bool:
        return bool(self._bucket.blob(self._blob_name(relative_path)).exists())

    def upload_file(self, local_path: Path, relative_path: str) -> str:
        blob = self._bucket.blob(self._blob_name(relative_path))
        blob.upload_from_filename(str(local_path))
        return self.uri_for(relative_path)

    def read_text(self, relative_path: str) -> str | None:
        blob = self._bucket.blob(self._blob_name(relative_path))
        if not blob.exists():
            return None
        return str(blob.download_as_text(encoding="utf-8"))

    def write_text(self, relative_path: str, content: str) -> str:
        blob = self._bucket.blob(self._blob_name(relative_path))
        content_type = "application/json" if relative_path.endswith(".json") else "text/plain"
        blob.upload_from_string(content, content_type=content_type)
        return self.uri_for(relative_path)


def create_storage_backend(root_uri: str | Path) -> StorageBackend:
    """Instantiate a LocalStorage or GCSStorage backend from `root_uri`."""
    raw = str(root_uri)
    if raw.startswith("gs://"):
        return GCSStorage(raw)
    return LocalStorage(raw)
