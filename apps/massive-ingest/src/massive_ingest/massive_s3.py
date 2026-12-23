"""Massive S3-compatible Flat Files client.

Massive publishes daily gzipped CSV drops at:
    s3://flatfiles/{dataset}/{YYYY}/{MM}/{YYYY-MM-DD}.csv.gz
via https://files.massive.com using AWS Signature Version 4 (`s3v4`).

Listing by `{dataset}/{YYYY}/{MM}/` avoids hardcoding a market holiday calendar:
only trading days actually published by Massive appear in the prefix listing.
"""

from __future__ import annotations

import csv
import datetime as dt
import os
import re
import zlib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol
from urllib.parse import urlparse

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config as BotoConfig

from massive_ingest.config import MassiveConfig

_FILENAME_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})\.csv\.gz$")
_HEADER_RANGE_BYTES = 65_536
_TRANSFER_CONFIG = TransferConfig(
    multipart_threshold=16 * 1024 * 1024,
    multipart_chunksize=16 * 1024 * 1024,
    max_concurrency=8,
)


@dataclass(frozen=True)
class RemoteFlatFile:
    """Metadata for a single Massive flat file discovered via S3 listing."""

    dataset: str
    trading_date: dt.date
    key: str
    etag: str
    size_bytes: int
    last_modified: str


@dataclass(frozen=True)
class DuckDBS3Credentials:
    """Connection settings for streaming Massive S3 objects directly from DuckDB `httpfs`."""

    endpoint_host: str
    bucket: str
    region: str
    key_id: str
    secret_key: str
    use_ssl: bool


class MassiveSource(Protocol):
    """Protocol for listing and downloading Massive flat files (mockable in tests)."""

    def list_files(
        self,
        dataset: str,
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[RemoteFlatFile]: ...

    def download_file(self, key: str, destination: Path) -> None: ...


def iter_year_months(start_date: dt.date, end_date: dt.date) -> list[tuple[int, int]]:
    """Return all `(year, month)` pairs overlapping `[start_date, end_date]`."""
    if end_date < start_date:
        return []
    months: list[tuple[int, int]] = []
    year, month = start_date.year, start_date.month
    while (year, month) <= (end_date.year, end_date.month):
        months.append((year, month))
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1
    return months


def parse_date_from_key(key: str) -> dt.date | None:
    """Extract the `YYYY-MM-DD` date from a Massive `.csv.gz` object key."""
    match = _FILENAME_DATE_RE.search(key)
    if not match:
        return None
    try:
        return dt.date.fromisoformat(match.group(1))
    except ValueError:
        return None


class MassiveS3Client:
    """S3 client configured for Massive's Flat Files endpoint."""

    def __init__(
        self,
        config: MassiveConfig,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
    ) -> None:
        key_id = access_key_id or os.getenv("MASSIVE_S3_ACCESS_KEY_ID")
        secret_key = secret_access_key or os.getenv("MASSIVE_S3_SECRET_ACCESS_KEY")
        if not key_id or not secret_key:
            raise ValueError(
                "Missing Massive S3 credentials. Set MASSIVE_S3_ACCESS_KEY_ID and "
                "MASSIVE_S3_SECRET_ACCESS_KEY in your environment."
            )

        self._endpoint_url = config.endpoint_url
        self._bucket = config.bucket
        self._region = config.region
        self._key_id = key_id
        self._secret_key = secret_key
        self._client = boto3.client(
            "s3",
            endpoint_url=config.endpoint_url,
            region_name=config.region,
            aws_access_key_id=key_id,
            aws_secret_access_key=secret_key,
            config=BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                max_pool_connections=32,
                retries={"max_attempts": 5, "mode": "standard"},
            ),
        )

    def s3_credentials_for_duckdb(self) -> DuckDBS3Credentials:
        """Return endpoint/auth tuple for DuckDB `httpfs` streaming."""
        parsed = urlparse(self._endpoint_url)
        endpoint_host = parsed.netloc or parsed.path
        use_ssl = parsed.scheme.lower() != "http"
        return DuckDBS3Credentials(
            endpoint_host=endpoint_host,
            bucket=self._bucket,
            region=self._region,
            key_id=self._key_id,
            secret_key=self._secret_key,
            use_ssl=use_ssl,
        )

    def read_gzip_header(self, key: str) -> list[str]:
        """Read only the CSV header line from a remote `.csv.gz` using a byte-range GET."""
        resp = self._client.get_object(
            Bucket=self._bucket,
            Key=key,
            Range=f"bytes=0-{_HEADER_RANGE_BYTES - 1}",
        )
        compressed_chunk = resp["Body"].read()
        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        raw_text = decompressor.decompress(compressed_chunk).decode("utf-8", errors="replace")
        first_line = raw_text.splitlines()[0] if raw_text else ""
        if not first_line:
            return []
        reader = csv.reader([first_line])
        header = next(reader, [])
        return [col.strip() for col in header if col.strip()]

    def list_files(
        self,
        dataset: str,
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[RemoteFlatFile]:
        """List published Massive `.csv.gz` files for `dataset` within `[start_date, end_date]`."""
        prefix_root = dataset.strip("/")
        discovered: list[RemoteFlatFile] = []
        paginator = self._client.get_paginator("list_objects_v2")

        for year, month in iter_year_months(start_date, end_date):
            prefix = f"{prefix_root}/{year:04d}/{month:02d}/"
            for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    file_date = parse_date_from_key(key)
                    if file_date is None:
                        continue
                    if not (start_date <= file_date <= end_date):
                        continue
                    last_modified = obj.get("LastModified")
                    last_modified_iso = (
                        last_modified.isoformat()
                        if hasattr(last_modified, "isoformat")
                        else str(last_modified or "")
                    )
                    discovered.append(
                        RemoteFlatFile(
                            dataset=prefix_root,
                            trading_date=file_date,
                            key=key,
                            etag=str(obj.get("ETag", "")).strip('"'),
                            size_bytes=int(obj.get("Size", 0)),
                            last_modified=last_modified_iso,
                        )
                    )

        discovered.sort(key=lambda f: f.trading_date)
        return discovered

    def download_file(
        self,
        key: str,
        destination: Path,
        *,
        callback: Callable[[int], None] | None = None,
    ) -> None:
        """Stream-download an object from Massive S3 using multipart transfers."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        kwargs: dict[str, object] = {"Config": _TRANSFER_CONFIG}
        if callback is not None:
            kwargs["Callback"] = callback
        self._client.download_file(
            self._bucket,
            key,
            str(destination),
            **kwargs,
        )
