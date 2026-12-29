"""Concurrency-safe per-date stage manifests and SHA-256 fingerprint helpers."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from dataclasses import dataclass, field

from forup_lake.storage import StorageBackend

MANIFEST_FORMAT_VERSION = 1


def receipt_rel_path(stage: str, trading_date: dt.date | str) -> str:
    clean = stage.strip("/")
    day = trading_date if isinstance(trading_date, dt.date) else dt.date.fromisoformat(trading_date)
    return f"_meta/{clean}/days/{day:%Y}/{day:%m}/{day:%Y-%m-%d}.json"


def hash_input_fingerprints(fingerprints: dict[str, str]) -> str:
    """Deterministic short SHA-256 digest of upstream input fingerprints."""
    raw = json.dumps(fingerprints, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


@dataclass(frozen=True)
class StageFingerprint:
    trading_date: str
    schema_version: int
    config_hash: str
    inputs_hash: str
    row_count: int = 0
    distinct_instruments: int = 0
    output_size_bytes: int = 0
    built_at_utc: str = ""


@dataclass(frozen=True)
class StageReceipt:
    stage: str
    trading_date: str
    schema_version: int
    config_hash: str
    inputs_hash: str
    input_fingerprints: dict[str, str]
    output_uri: str
    output_size_bytes: int
    row_count: int
    distinct_instruments: int
    built_at_utc: str
    extra: dict[str, object] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "format_version": MANIFEST_FORMAT_VERSION,
            "stage": self.stage,
            "trading_date": self.trading_date,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "inputs_hash": self.inputs_hash,
            "input_fingerprints": dict(sorted(self.input_fingerprints.items())),
            "output_uri": self.output_uri,
            "output_size_bytes": self.output_size_bytes,
            "row_count": self.row_count,
            "distinct_instruments": self.distinct_instruments,
            "built_at_utc": self.built_at_utc,
        }
        if self.extra:
            payload["extra"] = dict(self.extra)
        return payload

    def to_blob_metadata(self) -> dict[str, str]:
        return {
            "trading_date": self.trading_date,
            "schema_version": str(self.schema_version),
            "config_hash": self.config_hash,
            "inputs_hash": self.inputs_hash,
            "row_count": str(self.row_count),
            "distinct_instruments": str(self.distinct_instruments),
            "output_size_bytes": str(self.output_size_bytes),
            "built_at_utc": self.built_at_utc,
        }

    def to_fingerprint(self) -> StageFingerprint:
        return StageFingerprint(
            trading_date=self.trading_date,
            schema_version=self.schema_version,
            config_hash=self.config_hash,
            inputs_hash=self.inputs_hash,
            row_count=self.row_count,
            distinct_instruments=self.distinct_instruments,
            output_size_bytes=self.output_size_bytes,
            built_at_utc=self.built_at_utc,
        )

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> StageReceipt:
        raw_fp = data.get("input_fingerprints")
        fp_map = (
            {str(k): str(v) for k, v in raw_fp.items()}
            if isinstance(raw_fp, dict)
            else {}
        )
        raw_extra = data.get("extra")
        extra_map = dict(raw_extra) if isinstance(raw_extra, dict) else {}
        return cls(
            stage=str(data["stage"]),
            trading_date=str(data["trading_date"]),
            schema_version=int(data["schema_version"]),  # type: ignore[arg-type]
            config_hash=str(data.get("config_hash", "")),
            inputs_hash=str(data.get("inputs_hash", "")),
            input_fingerprints=fp_map,
            output_uri=str(data["output_uri"]),
            output_size_bytes=int(data.get("output_size_bytes", 0) or 0),  # type: ignore[arg-type]
            row_count=int(data.get("row_count", 0) or 0),  # type: ignore[arg-type]
            distinct_instruments=int(data.get("distinct_instruments", 0) or 0),  # type: ignore[arg-type]
            built_at_utc=str(data.get("built_at_utc", "")),
            extra=extra_map,
        )


def _fingerprint_from_blob_metadata(meta: dict[str, str]) -> StageFingerprint | None:
    trading_date = meta.get("trading_date", "").strip()
    if not trading_date or "schema_version" not in meta or "config_hash" not in meta:
        return None
    try:
        return StageFingerprint(
            trading_date=trading_date,
            schema_version=int(meta["schema_version"]),
            config_hash=str(meta["config_hash"]),
            inputs_hash=str(meta.get("inputs_hash", "")),
            row_count=int(meta.get("row_count", 0) or 0),
            distinct_instruments=int(meta.get("distinct_instruments", 0) or 0),
            output_size_bytes=int(meta.get("output_size_bytes", 0) or 0),
            built_at_utc=str(meta.get("built_at_utc", "")),
        )
    except (ValueError, TypeError):
        return None


class StageManifest:
    """In-memory view of `_meta/{stage}/days/...` receipts."""

    def __init__(
        self,
        stage: str,
        storage: StorageBackend,
        fingerprints: dict[str, StageFingerprint] | None = None,
    ) -> None:
        self.stage = stage.strip("/")
        self._storage = storage
        self.fingerprints: dict[str, StageFingerprint] = fingerprints or {}

    @property
    def days_prefix(self) -> str:
        return f"_meta/{self.stage}/days/"

    @classmethod
    def load(cls, stage: str, storage: StorageBackend) -> StageManifest:
        import logging

        logger = logging.getLogger(__name__)
        manifest = cls(stage=stage, storage=storage)
        listed = storage.list_metadata(manifest.days_prefix)
        for rel_path, blob_meta in listed.items():
            if not rel_path.endswith(".json"):
                continue
            fp = _fingerprint_from_blob_metadata(blob_meta)
            if fp is not None:
                manifest.fingerprints[fp.trading_date] = fp
                continue
            raw_text = storage.read_text(rel_path)
            if not raw_text:
                continue
            try:
                receipt = StageReceipt.from_dict(json.loads(raw_text))
                manifest.fingerprints[receipt.trading_date] = receipt.to_fingerprint()
            except (json.JSONDecodeError, ValueError, KeyError, TypeError) as exc:
                logger.warning("Ignoring corrupted stage receipt %s: %s", rel_path, exc)
        return manifest

    def check_existing(
        self,
        trading_date: dt.date,
        *,
        schema_version: int,
        config_hash: str,
        inputs_hash: str,
        output_rel_path: str,
        output_sizes: dict[str, int] | None = None,
        force: bool = False,
    ) -> tuple[bool, str]:
        """Return `(should_build, reason)` for `(stage, trading_date)`."""
        if force:
            return True, "forced"
        existing = self.fingerprints.get(trading_date.isoformat())
        if existing is None:
            return True, "new"

        if output_sizes is not None:
            actual_size = output_sizes.get(output_rel_path)
            if actual_size is None:
                return True, "missing_output"
            if actual_size <= 0:
                return True, "empty_output"
            if existing.output_size_bytes > 0 and actual_size != existing.output_size_bytes:
                return True, "size_mismatch"
            if not self._storage.root_uri.startswith("gs://"):
                ok, reason = self._storage.verify_parquet_file(
                    output_rel_path,
                    expected_size=existing.output_size_bytes or None,
                )
                if not ok:
                    return True, reason
        else:
            ok, reason = self._storage.verify_parquet_file(
                output_rel_path,
                expected_size=existing.output_size_bytes or None,
            )
            if not ok:
                return True, reason

        if existing.schema_version != schema_version:
            return True, f"schema_upgraded({existing.schema_version}->{schema_version})"
        if existing.config_hash != config_hash:
            return True, "config_changed"
        if inputs_hash and existing.inputs_hash != inputs_hash:
            return True, "inputs_changed"

        return False, "up_to_date"

    def save_receipt(self, receipt: StageReceipt) -> str:
        """Atomically persist a per-day receipt."""
        rel = receipt_rel_path(self.stage, receipt.trading_date)
        uri = self._storage.write_text(
            rel,
            json.dumps(receipt.to_dict(), indent=2, sort_keys=False) + "\n",
            metadata=receipt.to_blob_metadata(),
        )
        self.fingerprints[receipt.trading_date] = receipt.to_fingerprint()
        return uri
