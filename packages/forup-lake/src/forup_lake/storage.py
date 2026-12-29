"""Unified local filesystem and GCS storage backends for `forup`."""

from __future__ import annotations

import datetime as dt
import os
import shutil
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Protocol

GCS_UPLOAD_CHUNK_SIZE = 16 * 1024 * 1024
GCS_UPLOAD_TIMEOUT_SECONDS = 600
_PARQUET_MAGIC = b"PAR1"


def _is_temp_object(name: str) -> bool:
    basename = name.rsplit("/", 1)[-1]
    return basename.startswith(".") or basename.endswith((".tmp", ".part"))


def verify_local_parquet(
    path: Path,
    expected_size: int | None = None,
) -> tuple[bool, str]:
    """Verify a local Parquet file exists, matches expected size, and has PAR1 magic bytes."""
    if not path.is_file():
        return False, "missing"
    try:
        size = path.stat().st_size
    except OSError:
        return False, "stat_error"
    if size < 12:
        return False, "too_small"
    if expected_size is not None and size != expected_size:
        return False, "size_mismatch"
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

    def write_text_exclusive(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str: ...

    def list_files(self, relative_prefix: str) -> list[str]: ...

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]: ...

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]: ...

    def delete_file(self, relative_path: str) -> bool: ...

    def delete_prefix(self, relative_prefix: str) -> int: ...

    def copy_file(self, src_relative_path: str, dst_relative_path: str) -> str: ...

    def verify_parquet_file(
        self,
        relative_path: str,
        expected_size: int | None = None,
    ) -> tuple[bool, str]: ...


class LocalStorage:
    """Local filesystem backend with atomic and exclusive-create writes."""

    def __init__(self, root_dir: str | Path) -> None:
        self._root = Path(root_dir).expanduser().resolve()
        self._root.mkdir(parents=True, exist_ok=True)

    @property
    def root_uri(self) -> str:
        return str(self._root)

    def _resolve(self, relative_path: str) -> Path:
        clean = relative_path.lstrip("/")
        root = self._root.resolve()
        target = (root / clean).resolve()
        if not target.is_relative_to(root):
            raise ValueError(f"Path escapes storage root: {relative_path!r}")
        return target

    def uri_for(self, relative_path: str) -> str:
        return str(self._resolve(relative_path))

    def exists(self, relative_path: str) -> bool:
        return self._resolve(relative_path).is_file()

    def file_size(self, relative_path: str) -> int | None:
        p = self._resolve(relative_path)
        if not p.is_file():
            return None
        try:
            return p.stat().st_size
        except OSError:
            return None

    def download_file(self, relative_path: str, local_path: Path) -> Path:
        src = self._resolve(relative_path)
        if not src.exists():
            raise FileNotFoundError(f"Object not found: {src}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if src.resolve() != local_path.resolve():
            shutil.copy2(src, local_path)
        return local_path

    def upload_file(
        self,
        local_path: Path,
        relative_path: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        del metadata
        dst = self._resolve(relative_path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        if local_path.resolve() != dst.resolve():
            tmp = dst.parent / f".{dst.name}.{os.getpid()}.{threading.get_ident()}.tmp"
            try:
                shutil.copy2(local_path, tmp)
                tmp.replace(dst)
            finally:
                tmp.unlink(missing_ok=True)
        return str(dst)

    def read_text(self, relative_path: str) -> str | None:
        p = self._resolve(relative_path)
        if not p.is_file():
            return None
        return p.read_text(encoding="utf-8")

    def write_text(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        del metadata
        dst = self._resolve(relative_path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.parent / f".{dst.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        try:
            tmp.write_text(content, encoding="utf-8")
            tmp.replace(dst)
        finally:
            tmp.unlink(missing_ok=True)
        return str(dst)

    def write_text_exclusive(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        del metadata
        dst = self._resolve(relative_path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        with dst.open("x", encoding="utf-8") as fh:
            fh.write(content)
        return str(dst)

    def list_files(self, relative_prefix: str) -> list[str]:
        return sorted(self.list_files_with_sizes(relative_prefix))

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]:
        return {rel: {} for rel in self.list_files(relative_prefix)}

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]:
        base = self._resolve(relative_prefix)
        out: dict[str, int] = {}
        if base.is_file():
            rel = str(base.relative_to(self._root)).replace(os.sep, "/")
            if not _is_temp_object(rel):
                out[rel] = base.stat().st_size
            return out
        if not base.is_dir():
            return out
        for path in base.rglob("*"):
            if not path.is_file():
                continue
            rel = str(path.relative_to(self._root)).replace(os.sep, "/")
            if _is_temp_object(rel):
                continue
            out[rel] = path.stat().st_size
        return out

    def delete_file(self, relative_path: str) -> bool:
        p = self._resolve(relative_path)
        if not p.is_file():
            return False
        p.unlink()
        return True

    def delete_prefix(self, relative_prefix: str) -> int:
        base = self._resolve(relative_prefix)
        if base.is_file():
            base.unlink()
            return 1
        if not base.is_dir():
            return 0
        count = 0
        for p in sorted(base.rglob("*"), reverse=True):
            if p.is_file():
                p.unlink()
                count += 1
        shutil.rmtree(base, ignore_errors=True)
        return count

    def copy_file(self, src_relative_path: str, dst_relative_path: str) -> str:
        src = self._resolve(src_relative_path)
        if not src.is_file():
            raise FileNotFoundError(f"Object not found: {src}")
        dst = self._resolve(dst_relative_path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        if src.resolve() != dst.resolve():
            shutil.copy2(src, dst)
        return str(dst)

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
        if not stripped:
            raise ValueError(f"Missing bucket name in GCS URI: {gcs_uri}")
        parts = stripped.split("/", 1)
        self._bucket_name = parts[0]
        self._prefix = parts[1].strip("/") if len(parts) > 1 else ""
        if client is None:
            from google.cloud import (
                storage,  # pyright: ignore[reportMissingImports,reportAttributeAccessIssue]
            )

            client = storage.Client()
        self._client = client
        self._bucket = self._client.bucket(self._bucket_name)  # type: ignore[attr-defined]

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
            pfx = f"{self._prefix}/"
            if blob_name.startswith(pfx):
                return blob_name[len(pfx) :]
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
        from google.api_core.exceptions import NotFound  # pyright: ignore[reportMissingImports]

        blob = self._bucket.blob(self._blob_name(relative_path))
        local_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            blob.download_to_filename(str(local_path), timeout=GCS_UPLOAD_TIMEOUT_SECONDS)
        except NotFound as exc:
            local_path.unlink(missing_ok=True)
            raise FileNotFoundError(f"Object not found: {self.uri_for(relative_path)}") from exc
        return local_path

    def upload_file(
        self,
        local_path: Path,
        relative_path: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        blob = self._bucket.blob(self._blob_name(relative_path))
        blob.chunk_size = GCS_UPLOAD_CHUNK_SIZE
        if metadata:
            blob.metadata = {str(k): str(v) for k, v in metadata.items()}
        blob.upload_from_filename(str(local_path), timeout=GCS_UPLOAD_TIMEOUT_SECONDS)
        return self.uri_for(relative_path)

    def read_text(self, relative_path: str) -> str | None:
        from google.api_core.exceptions import NotFound  # pyright: ignore[reportMissingImports]

        blob = self._bucket.blob(self._blob_name(relative_path))
        try:
            return blob.download_as_text(encoding="utf-8")
        except NotFound:
            return None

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
        blob.upload_from_string(content, content_type=content_type)
        return self.uri_for(relative_path)

    def write_text_exclusive(
        self,
        relative_path: str,
        content: str,
        metadata: dict[str, str] | None = None,
    ) -> str:
        from google.api_core.exceptions import (  # pyright: ignore[reportMissingImports]
            PreconditionFailed,
        )

        blob = self._bucket.blob(self._blob_name(relative_path))
        if metadata:
            blob.metadata = {str(k): str(v) for k, v in metadata.items()}
        content_type = "application/json" if relative_path.endswith(".json") else "text/plain"
        try:
            blob.upload_from_string(
                content,
                content_type=content_type,
                if_generation_match=0,
            )
        except PreconditionFailed as exc:
            raise FileExistsError(
                f"Immutable object already exists: {self.uri_for(relative_path)}"
            ) from exc
        return self.uri_for(relative_path)

    @staticmethod
    def _matches_prefix(blob_name: str, pfx: str) -> bool:
        if not pfx or pfx.endswith("/"):
            return True
        return blob_name == pfx or blob_name.startswith(f"{pfx}/")

    def list_files(self, relative_prefix: str) -> list[str]:
        return sorted(self.list_files_with_sizes(relative_prefix))

    def list_metadata(self, relative_prefix: str) -> dict[str, dict[str, str]]:
        pfx = self._blob_name(relative_prefix)
        out: dict[str, dict[str, str]] = {}
        for blob in self._bucket.list_blobs(prefix=pfx):
            if not self._matches_prefix(blob.name, pfx):
                continue
            rel = self._relative_from_blob(blob.name)
            if _is_temp_object(rel):
                continue
            out[rel] = dict(blob.metadata or {})
        return out

    def list_files_with_sizes(self, relative_prefix: str) -> dict[str, int]:
        pfx = self._blob_name(relative_prefix)
        out: dict[str, int] = {}
        for blob in self._bucket.list_blobs(prefix=pfx):
            if not self._matches_prefix(blob.name, pfx):
                continue
            rel = self._relative_from_blob(blob.name)
            if _is_temp_object(rel):
                continue
            out[rel] = int(blob.size or 0)
        return out

    def delete_file(self, relative_path: str) -> bool:
        from google.api_core.exceptions import NotFound  # pyright: ignore[reportMissingImports]

        blob = self._bucket.blob(self._blob_name(relative_path))
        try:
            blob.delete()
        except NotFound:
            return False
        return True

    def delete_prefix(self, relative_prefix: str) -> int:
        from google.api_core.exceptions import NotFound  # pyright: ignore[reportMissingImports]

        pfx = self._blob_name(relative_prefix)
        deleted = 0
        for blob in list(self._bucket.list_blobs(prefix=pfx)):
            if not self._matches_prefix(blob.name, pfx):
                continue
            try:
                blob.delete()
                deleted += 1
            except NotFound:
                continue
        return deleted

    def copy_file(self, src_relative_path: str, dst_relative_path: str) -> str:
        from google.api_core.exceptions import NotFound  # pyright: ignore[reportMissingImports]

        src_blob = self._bucket.blob(self._blob_name(src_relative_path))
        try:
            self._bucket.copy_blob(src_blob, self._bucket, self._blob_name(dst_relative_path))
        except NotFound as exc:
            raise FileNotFoundError(
                f"Object not found: {self.uri_for(src_relative_path)}"
            ) from exc
        return self.uri_for(dst_relative_path)

    def verify_parquet_file(
        self,
        relative_path: str,
        expected_size: int | None = None,
    ) -> tuple[bool, str]:
        from google.api_core.exceptions import (  # pyright: ignore[reportMissingImports]
            GoogleAPIError,
        )

        blob = self._bucket.get_blob(self._blob_name(relative_path))
        if blob is None:
            return False, "missing"
        size = int(blob.size or 0)
        if size < 12:
            return False, "too_small"
        if expected_size is not None and size != expected_size:
            return False, "size_mismatch"
        try:
            head = blob.download_as_bytes(start=0, end=3)
            tail = blob.download_as_bytes(start=size - 4, end=size - 1)
        except (GoogleAPIError, OSError):
            return False, "io_error"
        if head != _PARQUET_MAGIC or tail != _PARQUET_MAGIC:
            return False, "corrupt_parquet"
        return True, "ok"


def create_storage_backend(root_uri: str | Path) -> StorageBackend:
    """Instantiate `GCSStorage` for `gs://...` URIs, else `LocalStorage`."""
    raw = str(root_uri).strip()
    if raw.startswith("gs://"):
        return GCSStorage(raw)
    return LocalStorage(raw)


def _is_usable_cached_file(path: Path, *, expected_size: int | None = None) -> bool:
    if not path.is_file():
        return False
    try:
        actual_size = path.stat().st_size
    except OSError:
        return False
    if actual_size <= 0:
        return False
    if expected_size is not None and actual_size != expected_size:
        return False
    if path.suffix.lower() == ".parquet":
        ok, _reason = verify_local_parquet(path)
        return ok
    return True


def _download_to_target(
    storage: StorageBackend,
    relative_path: str,
    target: Path,
    *,
    reuse_cached: bool,
    expected_size: int | None = None,
) -> Path:
    if reuse_cached and _is_usable_cached_file(target, expected_size=expected_size):
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    if not reuse_cached:
        return storage.download_file(relative_path, target)
    tmp_path = target.with_name(f".tmp_{os.getpid()}_{threading.get_ident()}_{target.name}")
    try:
        storage.download_file(relative_path, tmp_path)
        os.replace(tmp_path, target)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return target


def stage_local_input(
    storage: StorageBackend,
    relative_path: str,
    local_dir: Path,
    *,
    filename: str | None = None,
    reuse_cached: bool = False,
    expected_size: int | None = None,
) -> Path:
    """Return a local path directly for `LocalStorage`, or download from GCS into `local_dir`."""
    if not storage.root_uri.startswith("gs://"):
        local_path = Path(storage.uri_for(relative_path))
        if not local_path.is_file():
            raise FileNotFoundError(f"Local storage object not found: {local_path}")
        return local_path
    target = local_dir / (filename or relative_path.replace("/", "__"))
    return _download_to_target(
        storage,
        relative_path,
        target,
        reuse_cached=reuse_cached,
        expected_size=expected_size,
    )


def stage_local_inputs_parallel(
    storage: StorageBackend,
    relative_paths: list[str],
    local_dir: Path,
    *,
    max_workers: int = 8,
    reuse_cached: bool = False,
    expected_sizes: dict[str, int] | None = None,
) -> dict[str, Path]:
    """Stage multiple inputs in parallel when reading from GCS."""
    unique_paths = list(dict.fromkeys(relative_paths))
    if not unique_paths:
        return {}
    if not storage.root_uri.startswith("gs://") or len(unique_paths) == 1 or max_workers <= 1:
        return {
            rel: stage_local_input(
                storage,
                rel,
                local_dir,
                filename=rel.replace("/", "__"),
                reuse_cached=reuse_cached,
                expected_size=expected_sizes.get(rel) if expected_sizes is not None else None,
            )
            for rel in unique_paths
        }

    def _fetch(rel: str) -> tuple[str, Path]:
        target = local_dir / rel.replace("/", "__")
        exp_sz = expected_sizes.get(rel) if expected_sizes is not None else None
        return rel, _download_to_target(
            storage,
            rel,
            target,
            reuse_cached=reuse_cached,
            expected_size=exp_sz,
        )

    out: dict[str, Path] = {}
    with ThreadPoolExecutor(max_workers=min(max_workers, len(unique_paths))) as pool:
        for rel, local_path in pool.map(_fetch, unique_paths):
            out[rel] = local_path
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
    entries: list[tuple[float, Path]] = []
    for p in staging_dir.rglob("*"):
        if _is_temp_object(p.name):
            continue
        try:
            if not p.is_file():
                continue
            entries.append((p.stat().st_mtime, p))
        except OSError:
            continue
    if len(entries) <= max_files:
        return
    entries.sort(key=lambda item: item[0])
    excess = len(entries) - max_files
    removed = 0
    for _mtime, path in entries:
        if removed >= excess:
            break
        try:
            if path.resolve() in keep:
                continue
            path.unlink()
            removed += 1
        except OSError:
            pass


def discover_prior_date_inputs(
    trading_date: dt.date,
    max_window_td: int,
    storage: StorageBackend,
    *,
    exclude_early_close: bool = False,
    preferred_rel_fn: Callable[[dt.date], str] | None = None,
    fallback_rel_fn: Callable[[dt.date], str] | None = None,
    known_file_sizes: dict[str, int] | None = None,
) -> list[tuple[dt.date, str, int, bool]]:
    """Return `(hist_date, rel_path, size_bytes, is_rollup)` strictly `< trading_date`.

    Prefers `preferred_rel_fn(day)` when present and falls back to `fallback_rel_fn(day)`
    (defaulting to `trades_1s_rel_path`). Callers enforcing strict rolling `td` windows
    must pass `exclude_early_close=False` and censor early-close sessions inside the fixed
    `[T - max_window_td, T - 1]` span.
    """
    from forup_lake.calendar import prior_trading_days
    from forup_lake.paths import trades_1s_rel_path

    fb_fn = fallback_rel_fn if fallback_rel_fn is not None else trades_1s_rel_path
    candidates = prior_trading_days(
        trading_date,
        max_window_td,
        exclude_early_close=exclude_early_close,
    )
    available: list[tuple[dt.date, str, int, bool]] = []
    for day in candidates:
        if preferred_rel_fn is not None:
            pref_rel = preferred_rel_fn(day)
            pref_sz = (
                known_file_sizes.get(pref_rel)
                if known_file_sizes is not None
                else storage.file_size(pref_rel)
            )
            if pref_sz is not None and pref_sz > 0:
                available.append((day, pref_rel, pref_sz, True))
                continue
        fb_rel = fb_fn(day)
        fb_sz = (
            known_file_sizes.get(fb_rel)
            if known_file_sizes is not None
            else storage.file_size(fb_rel)
        )
        if fb_sz is not None and fb_sz > 0:
            available.append((day, fb_rel, fb_sz, False))
    return available
