"""Local filesystem and GCS storage backends mirroring `forup` lake conventions.

Lake prefixes:
- Massive (read-only):  gs://<bucket>/massive/silver/us_stocks_sip/...
- Refdata (read-only):  gs://<bucket>/refdata/silver/{universe_memberships,splits}.parquet
- Derived (read/write): gs://<bucket>/derived/{bars_1s,baselines,candidates,features,_meta}/
"""

from __future__ import annotations

import datetime as dt
import os
import shutil
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Protocol

GCS_UPLOAD_CHUNK_SIZE = 16 * 1024 * 1024
GCS_UPLOAD_TIMEOUT_SECONDS = 600
_PARQUET_MAGIC = b"PAR1"


def massive_dataset_rel_path(dataset: str, trading_date: dt.date) -> str:
    clean = dataset.strip("/")
    return (
        f"silver/{clean}/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def trades_1s_rel_path(trading_date: dt.date) -> str:
    return (
        f"bars_1s/trades_1s/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def rth_daily_summary_rel_path(trading_date: dt.date) -> str:
    return (
        f"bars_1s/rth_daily_summary/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def tod_10s_daily_rel_path(trading_date: dt.date) -> str:
    return (
        f"bars_1s/tod_10s_daily/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def session_levels_rel_path(trading_date: dt.date) -> str:
    return (
        f"baselines/session_levels/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def tod_profiles_rel_path(trading_date: dt.date) -> str:
    return (
        f"baselines/tod_volume_profiles/year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def level_touches_rel_path(trading_date: dt.date, *, version: int = 1) -> str:
    return (
        f"candidates/level_touches/v={int(version)}/"
        f"year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def nbbo_features_rel_path(trading_date: dt.date, *, version: int = 1) -> str:
    return (
        f"features/level_touches_nbbo/v={int(version)}/"
        f"year={trading_date:%Y}/month={trading_date:%m}/"
        f"date={trading_date:%Y-%m-%d}/data.parquet"
    )


def ew_benchmark_rel_path(trading_date: dt.date, *, universe_id: str = "SP500") -> str:
    uid = universe_id.strip().lower()
    return (
        f"benchmarks/ew_{uid}_1s/"
        f"year={trading_date:%Y}/month={trading_date:%m}/"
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
        return False, "missing_output"
    size = path.stat().st_size
    if size <= 0:
        return False, "empty_output"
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
    @property
    def root_uri(self) -> str: ...

    def uri_for(self, relative_path: str) -> str: ...

    def exists(self, relative_path: str) -> bool: ...

    def file_size(self, relative_path: str) -> int | None: ...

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

    def verify_parquet_file(
        self,
        relative_path: str,
        expected_size: int | None = None,
    ) -> tuple[bool, str]: ...


class LocalStorage:
    """Local filesystem storage backend with atomic file replacement."""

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

    def file_size(self, relative_path: str) -> int | None:
        target = self._resolve(relative_path)
        return target.stat().st_size if target.is_file() else None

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
        del metadata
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
        base = self._resolve(relative_prefix)
        if not base.exists():
            return {}
        out: dict[str, dict[str, str]] = {}
        for path in sorted(base.rglob("*")):
            if not path.is_file():
                continue
            rel = str(path.relative_to(self._root)).replace(os.sep, "/")
            if _is_temp_object(rel):
                continue
            out[rel] = {}
        return out

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]:
        base = self._resolve(relative_prefix)
        if not base.exists():
            return {}
        out: dict[str, int] = {}
        for path in sorted(base.rglob("*")):
            if not path.is_file():
                continue
            rel = str(path.relative_to(self._root)).replace(os.sep, "/")
            if _is_temp_object(rel):
                continue
            out[rel] = path.stat().st_size
        return out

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

        self._client = client
        # Raise urllib3 pool size so parallel rollup staging does not discard pooled connections.
        http_session = getattr(self._client, "_http", None)
        if http_session is not None and hasattr(http_session, "mount"):
            try:
                from requests.adapters import HTTPAdapter  # type: ignore[import-untyped]

                adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
                http_session.mount("https://", adapter)
            except Exception:  # noqa: BLE001
                pass
        self._bucket = self._client.bucket(self._bucket_name)

    @property
    def root_uri(self) -> str:
        if self._prefix:
            return f"gs://{self._bucket_name}/{self._prefix}"
        return f"gs://{self._bucket_name}"

    def _blob_name(self, relative_path: str) -> str:
        clean = relative_path.lstrip("/")
        return f"{self._prefix}/{clean}" if self._prefix else clean

    def _relative_from_blob(self, blob_name: str) -> str:
        if self._prefix:
            prefix = f"{self._prefix}/"
            if blob_name.startswith(prefix):
                return blob_name[len(prefix) :]
        return blob_name

    def uri_for(self, relative_path: str) -> str:
        return f"gs://{self._bucket_name}/{self._blob_name(relative_path)}"

    def exists(self, relative_path: str) -> bool:
        return bool(self._bucket.blob(self._blob_name(relative_path)).exists())

    def file_size(self, relative_path: str) -> int | None:
        blob = self._bucket.get_blob(self._blob_name(relative_path))
        if blob is None or blob.size is None:
            return None
        return int(blob.size)

    def download_file(self, relative_path: str, local_path: Path) -> Path:
        blob = self._bucket.blob(self._blob_name(relative_path))
        if not blob.exists():
            raise FileNotFoundError(f"Object not found: {self.uri_for(relative_path)}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(str(local_path))
        return local_path

    def upload_file(
        self,
        local_path: Path,
        relative_path: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        blob = self._bucket.blob(
            self._blob_name(relative_path),
            chunk_size=GCS_UPLOAD_CHUNK_SIZE,
        )
        if metadata:
            blob.metadata = {str(k): str(v) for k, v in metadata.items()}
        blob.upload_from_filename(
            str(local_path),
            checksum="crc32c",
            timeout=GCS_UPLOAD_TIMEOUT_SECONDS,
        )
        return self.uri_for(relative_path)

    def read_text(self, relative_path: str) -> str | None:
        blob = self._bucket.blob(self._blob_name(relative_path))
        if not blob.exists():
            return None
        return str(blob.download_as_text(encoding="utf-8"))

    def write_text(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        blob = self._bucket.blob(self._blob_name(relative_path))
        if metadata:
            blob.metadata = {str(k): str(v) for k, v in metadata.items()}
        content_type = "application/json" if relative_path.endswith(".json") else "text/plain"
        blob.upload_from_string(content, content_type=content_type, checksum="crc32c")
        return self.uri_for(relative_path)

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]:
        prefix = self._blob_name(relative_prefix)
        out: dict[str, dict[str, str]] = {}
        for blob in self._client.list_blobs(self._bucket_name, prefix=prefix):
            if blob.name.endswith("/"):
                continue
            rel = self._relative_from_blob(blob.name)
            if _is_temp_object(rel):
                continue
            raw_meta = blob.metadata or {}
            out[rel] = {str(k): str(v) for k, v in raw_meta.items()}
        return out

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]:
        prefix = self._blob_name(relative_prefix)
        out: dict[str, int] = {}
        for blob in self._client.list_blobs(self._bucket_name, prefix=prefix):
            if blob.name.endswith("/"):
                continue
            rel = self._relative_from_blob(blob.name)
            if _is_temp_object(rel):
                continue
            out[rel] = int(blob.size or 0)
        return out

    def verify_parquet_file(
        self,
        relative_path: str,
        expected_size: int | None = None,
    ) -> tuple[bool, str]:
        blob = self._bucket.get_blob(self._blob_name(relative_path))
        if blob is None:
            return False, "missing_output"
        size = int(blob.size or 0)
        if size <= 0:
            return False, "empty_output"
        if expected_size is not None and size != expected_size:
            return False, "size_mismatch"
        if size < 8:
            return False, "corrupt_parquet"
        head = blob.download_as_bytes(start=0, end=3)
        tail = blob.download_as_bytes(start=size - 4, end=size - 1)
        if head != _PARQUET_MAGIC or tail != _PARQUET_MAGIC:
            return False, "corrupt_parquet"
        return True, "ok"


def create_storage_backend(root_uri: str | Path) -> StorageBackend:
    """Instantiate `LocalStorage` or `GCSStorage` from `root_uri`."""
    raw = str(root_uri)
    if raw.startswith("gs://"):
        return GCSStorage(raw)
    return LocalStorage(raw)


def stage_local_input(
    storage: StorageBackend,
    relative_path: str,
    staging_dir: Path,
) -> Path:
    """Return a local readable Path for `relative_path` (zero-copy on LocalStorage)."""
    if not storage.root_uri.startswith("gs://"):
        local_path = Path(storage.uri_for(relative_path))
        if not local_path.is_file():
            raise FileNotFoundError(f"Object not found: {local_path}")
        return local_path
    dest = staging_dir / relative_path.lstrip("/")
    if dest.is_file() and dest.stat().st_size > 0:
        return dest
    return storage.download_file(relative_path, dest)


def stage_local_inputs_parallel(
    storage: StorageBackend,
    relative_paths: list[str],
    staging_dir: Path,
    *,
    max_workers: int = 8,
) -> dict[str, Path]:
    """Stage multiple objects locally in parallel (zero-copy on LocalStorage)."""
    unique_paths = list(dict.fromkeys(relative_paths))
    if not unique_paths:
        return {}
    if not storage.root_uri.startswith("gs://") or len(unique_paths) == 1 or max_workers <= 1:
        return {rel: stage_local_input(storage, rel, staging_dir) for rel in unique_paths}

    workers = min(max_workers, len(unique_paths))
    out: dict[str, Path] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            rel: pool.submit(stage_local_input, storage, rel, staging_dir)
            for rel in unique_paths
        }
        for rel, fut in futures.items():
            out[rel] = fut.result()
    return out


def prune_staging_cache(
    staging_dir: Path,
    *,
    keep_paths: set[Path] | None = None,
    max_files: int = 160,
) -> None:
    """Evict oldest cached files from a worker staging directory once `max_files` is exceeded."""
    if not staging_dir.exists():
        return
    keep = {p.resolve() for p in (keep_paths or set())}
    files = [p for p in staging_dir.rglob("*") if p.is_file()]
    if len(files) <= max_files:
        return
    # Sort oldest mtime first; keep active set and the newest `max_files` entries.
    files.sort(key=lambda p: p.stat().st_mtime)
    excess = len(files) - max_files
    removed = 0
    for path in files:
        if removed >= excess:
            break
        if path.resolve() in keep:
            continue
        try:
            path.unlink()
            removed += 1
        except OSError:
            pass
