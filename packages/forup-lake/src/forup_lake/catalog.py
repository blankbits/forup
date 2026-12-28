"""Declarative GCS/local data catalog loader, renderer, and schema validator."""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

CATALOG_PATH = Path(__file__).resolve().parent / "catalog" / "datasets.yaml"


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    type: str
    description: str


@dataclass(frozen=True)
class DatasetSpec:
    id: str
    tier: str
    owner: str
    domain_prefix: str
    rel_path_template: str
    schema_version: int
    format: str
    partitioning: str
    grain: str
    causality: str
    upstream: tuple[str, ...]
    description: str
    columns: tuple[ColumnSpec, ...]
    path_version: int | None = None

    @property
    def effective_path_version(self) -> int:
        return self.path_version if self.path_version is not None else self.schema_version

    @property
    def lake_path_template(self) -> str:
        return f"{self.domain_prefix}/{self.rel_path_template}"

    def render_rel_path(self, **kwargs: Any) -> str:
        """Render path relative to the dataset's domain prefix (`massive/`, `refdata/`, etc.)."""
        params = {"version": self.effective_path_version, **kwargs}
        return self.rel_path_template.format(**params)

    def render_lake_path(self, **kwargs: Any) -> str:
        """Render path relative to the lake root (`FORUP_STORAGE_URI`)."""
        return f"{self.domain_prefix}/{self.render_rel_path(**kwargs)}"


_ALLOWED_COLUMN_KEYS = frozenset({"name", "type", "description"})


def _parse_dataset(raw: dict[str, Any]) -> DatasetSpec:
    dataset_id = str(raw["id"])
    parsed_columns: list[ColumnSpec] = []
    for c in raw.get("columns") or []:
        if not isinstance(c, dict):
            raise ValueError(f"Invalid column entry in dataset {dataset_id!r}: expected mapping")
        keys = set(c.keys())
        if keys != _ALLOWED_COLUMN_KEYS:
            raise ValueError(
                f"Invalid column keys in dataset {dataset_id!r} ({c.get('name')!r}): "
                f"expected {sorted(_ALLOWED_COLUMN_KEYS)}, got {sorted(keys)}"
            )
        parsed_columns.append(
            ColumnSpec(
                name=str(c["name"]),
                type=str(c["type"]),
                description=str(c["description"]),
            )
        )
    columns = tuple(parsed_columns)
    raw_path_ver = raw.get("path_version")
    return DatasetSpec(
        id=dataset_id,
        tier=str(raw["tier"]),
        owner=str(raw["owner"]),
        domain_prefix=str(raw["domain_prefix"]).strip("/"),
        rel_path_template=str(raw["rel_path_template"]).lstrip("/"),
        schema_version=int(raw["schema_version"]),
        path_version=int(raw_path_ver) if raw_path_ver is not None else None,
        format=str(raw["format"]),
        partitioning=str(raw["partitioning"]),
        grain=str(raw["grain"]),
        causality=str(raw["causality"]),
        upstream=tuple(str(u) for u in raw.get("upstream") or []),
        description=str(raw["description"]).strip(),
        columns=columns,
    )


@lru_cache(maxsize=4)
def _load_catalog_cached(path_str: str) -> tuple[DatasetSpec, ...]:
    raw = yaml.safe_load(Path(path_str).read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or not isinstance(raw.get("datasets"), list):
        raise ValueError(f"Invalid catalog YAML structure: {path_str}")
    specs = tuple(_parse_dataset(entry) for entry in raw["datasets"])
    ids = [s.id for s in specs]
    if len(ids) != len(set(ids)):
        raise ValueError(f"Duplicate dataset IDs in catalog: {path_str}")
    return specs


def load_catalog(catalog_path: Path | None = None) -> tuple[DatasetSpec, ...]:
    """Load and cache all dataset specifications from `datasets.yaml`."""
    target = catalog_path if catalog_path is not None else CATALOG_PATH
    return _load_catalog_cached(str(target.resolve()))


def list_datasets(
    *,
    tier: str | None = None,
    owner: str | None = None,
    catalog_path: Path | None = None,
) -> list[DatasetSpec]:
    """Return catalog datasets optionally filtered by tier or owner app."""
    specs = load_catalog(catalog_path)
    return [
        s
        for s in specs
        if (tier is None or s.tier == tier) and (owner is None or s.owner == owner)
    ]


def get_dataset(dataset_id: str, catalog_path: Path | None = None) -> DatasetSpec:
    """Look up a single dataset specification by canonical ID."""
    for spec in load_catalog(catalog_path):
        if spec.id == dataset_id:
            return spec
    raise KeyError(f"Unknown dataset ID in catalog: {dataset_id!r}")


def render_dataset_path(
    dataset_id: str,
    *,
    lake_relative: bool = False,
    catalog_path: Path | None = None,
    **kwargs: Any,
) -> str:
    """Render a dataset path from `datasets.yaml`."""
    spec = get_dataset(dataset_id, catalog_path=catalog_path)
    if lake_relative:
        return spec.render_lake_path(**kwargs)
    return spec.render_rel_path(**kwargs)


_DUCKDB_TYPE_ALIASES: dict[str, str] = {
    "BOOL": "BOOLEAN",
    "CHAR": "VARCHAR",
    "FLOAT4": "FLOAT",
    "FLOAT8": "DOUBLE",
    "INT": "INTEGER",
    "INT1": "TINYINT",
    "INT2": "SMALLINT",
    "INT4": "INTEGER",
    "INT8": "BIGINT",
    "LONG": "BIGINT",
    "REAL": "FLOAT",
    "SHORT": "SMALLINT",
    "SIGNED": "INTEGER",
    "STRING": "VARCHAR",
    "TEXT": "VARCHAR",
    "UINT1": "UTINYINT",
    "UINT2": "USMALLINT",
    "UINT4": "UINTEGER",
    "UINT8": "UBIGINT",
}


def _normalize_duckdb_type(raw_type: str) -> str:
    t = " ".join(raw_type.strip().upper().split())
    if t.endswith("[]"):
        return f"{_normalize_duckdb_type(t[:-2])}[]"
    if t.startswith("LIST(") and t.endswith(")"):
        return f"{_normalize_duckdb_type(t[5:-1])}[]"
    return _DUCKDB_TYPE_ALIASES.get(t, t)


def _describe_parquet_columns(parquet_path: Path | str) -> dict[str, str]:
    import duckdb

    safe_path = str(parquet_path).replace("'", "''")
    con = duckdb.connect(database=":memory:")
    try:
        rows = con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{safe_path}', hive_partitioning=false)"
        ).fetchall()
    finally:
        con.close()
    return {str(r[0]): str(r[1]) for r in rows}


def validate_parquet_columns(parquet_path: Path | str, dataset_id: str) -> list[str]:
    """Verify a Parquet file contains all catalog-declared columns for `dataset_id`.

    Returns a list of missing column names (empty list means valid).
    """
    spec = get_dataset(dataset_id)
    if not spec.columns:
        return []
    present = _describe_parquet_columns(parquet_path)
    return [c.name for c in spec.columns if c.name not in present]


def validate_parquet_schema(
    parquet_path: Path | str,
    dataset_id: str,
    *,
    allow_extra: bool = False,
) -> list[str]:
    """Verify a Parquet file matches catalog-declared column names and DuckDB types.

    When `allow_extra=False` (default), undeclared columns present in the Parquet file
    are also reported so writers and `datasets.yaml` cannot drift silently.

    Returns a list of mismatch descriptions (empty list means valid).
    """
    spec = get_dataset(dataset_id)
    if not spec.columns:
        return []
    present = _describe_parquet_columns(parquet_path)
    errors: list[str] = []
    for col in spec.columns:
        if col.name not in present:
            errors.append(f"missing column {col.name!r} (expected {col.type})")
            continue
        actual_norm = _normalize_duckdb_type(present[col.name])
        expected_norm = _normalize_duckdb_type(col.type)
        if actual_norm != expected_norm:
            errors.append(
                f"column {col.name!r} type mismatch: expected {expected_norm}, got {actual_norm}"
            )
    if not allow_extra:
        declared_names = {c.name for c in spec.columns}
        for col_name in sorted(set(present.keys()) - declared_names):
            errors.append(f"undeclared column {col_name!r} (not in datasets.yaml)")
    return errors


def render_markdown_catalog(catalog_path: Path | None = None) -> str:
    """Render a deterministic human-readable Markdown catalog from `datasets.yaml`."""
    specs = load_catalog(catalog_path)
    lines: list[str] = [
        "# `forup` Data Catalog",
        "",
        "<!-- AUTO-GENERATED from packages/forup-lake/src/forup_lake/catalog/datasets.yaml."
        " Do not edit by hand. -->",
        "",
        "Regenerate with:",
        "",
        "```bash",
        'python3 -c "from pathlib import Path; from forup_lake.catalog import '
        "render_markdown_catalog; Path('docs/data-catalog.md').write_text("
        'render_markdown_catalog())"',
        "```",
        "",
        "## Overview",
        "",
        "All apps resolve `FORUP_STORAGE_URI` to the **lake root** "
        "(e.g., `gs://blankbits-forup-market-data` or `./data`).",
        "",
        "| Dataset ID | Tier | Owner | Schema | Path Template | Grain | Causality |",
        "| :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
    ]
    for s in specs:
        ver_label = (
            f"v={s.effective_path_version} (schema v{s.schema_version})"
            if s.effective_path_version != s.schema_version
            else f"v={s.effective_path_version}"
        )
        lines.append(
            f"| `{s.id}` | `{s.tier}` | `{s.owner}` | `{ver_label}` | "
            f"`{s.lake_path_template}` | `{s.grain}` | {s.causality} |"
        )

    lines.extend(["", "## Dataset Details", ""])
    for s in specs:
        ver_label = (
            f"v={s.effective_path_version} (schema v{s.schema_version})"
            if s.effective_path_version != s.schema_version
            else f"v={s.effective_path_version}"
        )
        lines.append(f"### `{s.id}`")
        lines.append("")
        lines.append(s.description)
        lines.append("")
        lines.append(f"- **Path:** `{s.lake_path_template}`")
        lines.append(f"- **Owner:** `{s.owner}`")
        lines.append(
            f"- **Tier:** `{s.tier}` | **Format:** `{s.format}` | **Version:** `{ver_label}`"
        )
        lines.append(f"- **Partitioning:** `{s.partitioning}` | **Grain:** `{s.grain}`")
        lines.append(f"- **Causality:** {s.causality}")
        upstream_str = ", ".join(f"`{u}`" for u in s.upstream) if s.upstream else "none"
        lines.append(f"- **Upstream:** {upstream_str}")
        if s.columns:
            lines.extend(
                [
                    "",
                    "| Column | Type | Description |",
                    "| :--- | :--- | :--- |",
                ]
            )
            for c in s.columns:
                lines.append(f"| `{c.name}` | `{c.type}` | {c.description} |")
        lines.append("")

    return "\n".join(lines) + "\n"
