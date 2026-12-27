"""Thin compatibility facade delegating stage manifests to `forup_lake.manifest`."""

from forup_lake.manifest import (
    MANIFEST_FORMAT_VERSION,
    StageFingerprint,
    StageManifest,
    StageReceipt,
    hash_input_fingerprints,
    receipt_rel_path,
)

__all__ = [
    "MANIFEST_FORMAT_VERSION",
    "StageFingerprint",
    "StageManifest",
    "StageReceipt",
    "hash_input_fingerprints",
    "receipt_rel_path",
]
