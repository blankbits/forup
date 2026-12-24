"""Storage backends supporting both local filesystem and Google Cloud Storage (GCS).

All pipeline paths are expressed relative to a configured `root_uri`:
- Bronze (opt-in):  bronze/{dataset}/{YYYY}/{MM}/{YYYY-MM-DD}.csv.gz
- Silver Parquet:   silver/{dataset}/year={YYYY}/month={MM}/date={YYYY-MM-DD}/data.parquet
- Per-day receipt:  _meta/{dataset}/days/{YYYY}/{MM}/{YYYY-MM-DD}.json
- Run control:      _meta/_runs/{run_id}/{run.json,shards/shard-NNNN.json}
"""

from __future__ import annotations

import datetime as dt
import os
import shutil
import threading
from pathlib import Path
from typing import Protocol

GCS_UPLOAD_CHUNK_SIZE = 16 * 1024 * 1024  # 16 MiB
GCS_UPLOAD_TIMEOUT_SECONDS = 600
_PARQUET_MAGIC = b"PAR1"


def bronze_relative_path(dataset: str, trading_date: dt.date) -> str:
    clean = dataset.strip("/")
    return (
        f"bronze/{clean}/{trading_date:%Y}/{trading_date:%m}/"
        f"{trading_date:%Y-%m-%d}.csv.gz"
    )


def silver_relative_path(dataset: str, trading_date: dt.date) -> str:
    clean = dataset.strip("/")
    return (
        f"silver/{clean}/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def _is_temp_object(name: str) -> bool:
    basename = name.rsplit("/", 1)[-1]
    return basename.startswith(".") or basename.endswith((".tmp", ".part"))


def verify_local_parquet(
    path: Path,
    expected_size: int | None = None,
) -> tuple[bool, str]:
    """Verify a local Parquet file exists, matches expected size, and has PAR1 magic bytes."""
    if not path.is_file():
        return False, "missing_silver"
    size = path.stat().st_size
    if size <= 0:
        return False, "empty_silver"
    if expected_size is not None and size != expected_size:
        return False, "size_mismatch"
    if size < 8:
        return False, "corrupt_parquet"
    try:
        with path.open("rb") as fh:
            head = fh.read(4)
            fh.seek(-4, os.SEEK_END)
            tail = fh.read(4)
    except OSError:
        return False, "corrupt_parquet"
    if head != _PARQUET_MAGIC or tail != _PARQUET_MAGIC:
        return False, "corrupt_parquet"
    return True, "ok"


class StorageBackend(Protocol):
    """Minimal storage interface shared by local disk and GCS."""

    @property
    def root_uri(self) -> str: ...

    def uri_for(self, relative_path: str) -> str: ...

    def exists(self, relative_path: str) -> bool: ...

    def download_file(self, relative_path: str, local_path: Path) -> Path: ...

    def upload_file(
        self,
        local_path: Path,
        relative_path: str,
        metadata: dict[str, str] | None = None,
    ) -> str: ...

    def read_text(self, relative_path: str) -> str | None: ...

    def write_text(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str: ...

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]: ...

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]: ...

    def delete_file(self, relative_path: str) -> bool: ...

    def delete_prefix(self, relative_prefix: str) -> int: ...

    def verify_parquet_file(
        self,
        relative_path: str,
        expected_size: int | None = None,
    ) -> tuple[bool, str]: ...


class LocalStorage:
    """Local filesystem storage backend with atomic file writes."""

    def __init__(self, root_dir: str | Path) -> None:
        self._root = Path(root_dir).expanduser().resolve()
        self._root.mkdir(parents=True, exist_ok=True)

    @property
    def root_uri(self) -> str:
        return str(self._root)

    def _resolve(self, relative_path: str) -> Path:
        clean = relative_path.lstrip("/")
        return self._root / clean

    def uri_for(self, relative_path: str) -> str:
        return str(self._resolve(relative_path))

    def exists(self, relative_path: str) -> bool:
        return self._resolve(relative_path).is_file()

    def download_file(self, relative_path: str, local_path: Path) -> Path:
        src = self._resolve(relative_path)
        if not src.is_file():
            raise FileNotFoundError(f"Object not found: {src}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, local_path)
        return local_path

    def upload_file(
        self,
        local_path: Path,
        relative_path: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        del metadata  # Local filesystem has no portable blob metadata store.
        dest = self._resolve(relative_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.tmp.{os.getpid()}.{threading.get_ident()}")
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

    def write_text(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        del metadata
        dest = self._resolve(relative_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.tmp.{os.getpid()}.{threading.get_ident()}")
        try:
            tmp.write_text(content, encoding="utf-8")
            os.replace(tmp, dest)
        finally:
            if tmp.exists():
                tmp.unlink()
        return str(dest)

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]:
        target = self._resolve(relative_prefix)
        if not target.exists():
            return {}
        results: dict[str, dict[str, str]] = {}
        if target.is_file():
            if not _is_temp_object(target.name):
                rel = target.relative_to(self._root).as_posix()
                results[rel] = {}
            return results
        for path in sorted(p for p in target.rglob("*") if p.is_file()):
            if _is_temp_object(path.name):
                continue
            rel = path.relative_to(self._root).as_posix()
            results[rel] = {}
        return results

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]:
        target = self._resolve(relative_prefix)
        if not target.exists():
            return {}
        results: dict[str, int] = {}
        if target.is_file():
            if not _is_temp_object(target.name):
                rel = target.relative_to(self._root).as_posix()
                results[rel] = target.stat().st_size
            return results
        for path in sorted(p for p in target.rglob("*") if p.is_file()):
            if _is_temp_object(path.name):
                continue
            rel = path.relative_to(self._root).as_posix()
            results[rel] = path.stat().st_size
        return results

    def delete_file(self, relative_path: str) -> bool:
        target = self._resolve(relative_path)
        if target.is_file():
            target.unlink()
            return True
        return False

    def delete_prefix(self, relative_prefix: str) -> int:
        target = self._resolve(relative_prefix)
        if not target.exists():
            return 0
        deleted = 0
        if target.is_file():
            target.unlink()
            return 1
        for path in sorted((p for p in target.rglob("*") if p.is_file()), reverse=True):
            path.unlink()
            deleted += 1
        shutil.rmtree(target, ignore_errors=True)
        return deleted

    def verify_parquet_file(
        self,
        relative_path: str,
        expected_size: int | None = None,
    ) -> tuple[bool, str]:
        return verify_local_parquet(self._resolve(relative_path), expected_size=expected_size)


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
            try:
                from requests.adapters import HTTPAdapter

                adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32)
                client._http.mount("https://", adapter)
            except Exception:  # noqa: BLE001
                pass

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

    def _strip_prefix(self, blob_name: str) -> str:
        if self._prefix:
            prefix = f"{self._prefix}/"
            if blob_name.startswith(prefix):
                return blob_name[len(prefix) :]
        return blob_name

    def uri_for(self, relative_path: str) -> str:
        return f"gs://{self._bucket_name}/{self._blob_name(relative_path)}"

    def exists(self, relative_path: str) -> bool:
        return bool(self._bucket.blob(self._blob_name(relative_path)).exists())

    def download_file(self, relative_path: str, local_path: Path) -> Path:
        blob = self._bucket.blob(self._blob_name(relative_path))
        if not blob.exists():
            raise FileNotFoundError(f"GCS object not found: {self.uri_for(relative_path)}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(str(local_path))
        return local_path

    def upload_file(
        self,
        local_path: Path,
        relative_path: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        blob = self._bucket.blob(self._blob_name(relative_path))
        blob.chunk_size = GCS_UPLOAD_CHUNK_SIZE
        if metadata is not None:
            blob.metadata = metadata
        blob.upload_from_filename(
            str(local_path),
            timeout=GCS_UPLOAD_TIMEOUT_SECONDS,
            checksum="auto",
        )
        return self.uri_for(relative_path)

    def read_text(self, relative_path: str) -> str | None:
        blob = self._bucket.blob(self._blob_name(relative_path))
        try:
            return str(blob.download_as_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            if "404" in str(exc) or exc.__class__.__name__ == "NotFound":
                return None
            raise

    def write_text(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        blob = self._bucket.blob(self._blob_name(relative_path))
        if metadata is not None:
            blob.metadata = metadata
        blob.upload_from_string(content, content_type="application/json")
        return self.uri_for(relative_path)

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]:
        prefix = self._blob_name(relative_prefix)
        results: dict[str, dict[str, str]] = {}
        for blob in self._client.list_blobs(self._bucket_name, prefix=prefix):
            if blob.name.endswith("/") or _is_temp_object(blob.name):
                continue
            rel = self._strip_prefix(blob.name)
            results[rel] = {str(k): str(v) for k, v in (blob.metadata or {}).items()}
        return dict(sorted(results.items()))

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]:
        prefix = self._blob_name(relative_prefix)
        results: dict[str, int] = {}
        for blob in self._client.list_blobs(self._bucket_name, prefix=prefix):
            if blob.name.endswith("/") or _is_temp_object(blob.name):
                continue
            rel = self._strip_prefix(blob.name)
            results[rel] = int(blob.size or 0)
        return dict(sorted(results.items()))

    def delete_file(self, relative_path: str) -> bool:
        blob = self._bucket.blob(self._blob_name(relative_path))
        try:
            blob.delete()
            return True
        except Exception as exc:  # noqa: BLE001
            if "404" in str(exc) or exc.__class__.__name__ == "NotFound":
                return False
            raise

    def delete_prefix(self, relative_prefix: str) -> int:
        prefix = self._blob_name(relative_prefix)
        blobs = list(self._client.list_blobs(self._bucket_name, prefix=prefix))
        deleted = 0
        for blob in blobs:
            blob.delete()
            deleted += 1
        return deleted

    def verify_parquet_file(
        self,
        relative_path: str,
        expected_size: int | None = None,
    ) -> tuple[bool, str]:
        blob = self._bucket.get_blob(self._blob_name(relative_path))
        if blob is None:
            return False, "missing_silver"
        size = int(blob.size or 0)
        if size <= 0:
            return False, "empty_silver"
        if expected_size is not None and size != expected_size:
            return False, "size_mismatch"
        if size < 8:
            return False, "corrupt_parquet"
        try:
            head = blob.download_as_bytes(start=0, end=3)
            tail = blob.download_as_bytes(start=size - 4, end=size - 1)
        except Exception:  # noqa: BLE001
            return False, "corrupt_parquet"
        if head != _PARQUET_MAGIC or tail != _PARQUET_MAGIC:
            return False, "corrupt_parquet"
        return True, "ok"


def create_storage_backend(root_uri: str) -> StorageBackend:
    """Instantiate a LocalStorage or GCSStorage backend from `root_uri`."""
    if root_uri.startswith("gs://"):
        return GCSStorage(root_uri)
    return LocalStorage(root_uri)
