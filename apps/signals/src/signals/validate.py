"""Cross-detector causality, uniqueness, and structural QA validator."""

from __future__ import annotations

import datetime as dt
import tempfile
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb
from forup_lake.duckdb_utils import configure_duckdb_from_config
from forup_lake.storage import StorageBackend

from signals.config import SignalsConfig
from signals.registry import DEFAULT_REGISTRY, DetectorRegistry, ValidationIssue


@dataclass(frozen=True)
class SignalsValidationReport:
    dates_checked: int
    detectors_checked: list[str]
    issues: list[ValidationIssue]

    @property
    def ok(self) -> bool:
        return not self.issues

    def to_dict(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "dates_checked": self.dates_checked,
            "detectors_checked": list(self.detectors_checked),
            "issue_count": len(self.issues),
            "issues": [asdict(i) for i in self.issues],
        }


def validate_signals_dates(
    dates: list[dt.date],
    *,
    config: SignalsConfig,
    signals_storage: StorageBackend,
    detectors: Iterable[str] | None = None,
    registry: DetectorRegistry | None = None,
    require_exists: bool = True,
) -> SignalsValidationReport:
    """Run registered detector invariants over built signal/feature Parquet partitions."""
    active_registry = registry if registry is not None else DEFAULT_REGISTRY
    resolved = active_registry.resolve(detectors)
    ordered_dates = sorted(set(dates))
    issues: list[ValidationIssue] = []

    base_scratch = Path(config.storage.scratch_dir) if config.storage.scratch_dir else None
    existing_files: set[str] = set()
    for det in resolved:
        existing_files.update(signals_storage.list_files(det.output_prefix(config)))

    with tempfile.TemporaryDirectory(prefix="sig_duck_", dir=base_scratch) as duck_tmpdir:
        con = duckdb.connect(database=":memory:")
        try:
            configure_duckdb_from_config(
                con, config.parquet, Path(duck_tmpdir), preserve_insertion_order=False
            )
            for day in ordered_dates:
                day_iso = day.isoformat()
                with tempfile.TemporaryDirectory(prefix="sig_val_", dir=base_scratch) as tmpdir:
                    tmp = Path(tmpdir)
                    for det in resolved:
                        rel = det.output_rel_path(day, config)
                        if rel not in existing_files:
                            if require_exists:
                                issues.append(
                                    ValidationIssue(
                                        det.name,
                                        day_iso,
                                        "missing_output",
                                        f"Missing output file: {signals_storage.uri_for(rel)}",
                                    )
                                )
                            continue
                        issues.extend(
                            det.validate_date(
                                day,
                                config=config,
                                signals_storage=signals_storage,
                                con=con,
                                tmp_dir=tmp,
                            )
                        )
        finally:
            con.close()

    return SignalsValidationReport(
        dates_checked=len(ordered_dates),
        detectors_checked=[d.name for d in resolved],
        issues=issues,
    )
