"""Mechanical repository invariant checks for `blankbits/forup`.

Run from repo root:
  packages/forup-lake/.venv/bin/pytest -v checks/test_repo_invariants.py
"""

from __future__ import annotations

import re
from pathlib import Path

from forup_lake.catalog import render_markdown_catalog

REPO_ROOT = Path(__file__).resolve().parent.parent
APPS_DIR = REPO_ROOT / "apps"
CANONICAL_FAVICON = REPO_ROOT / "packages" / "forup-web" / "src" / "forup_web" / "static" / "favicon.svg"


def _app_dirs() -> list[Path]:
    return sorted(p for p in APPS_DIR.iterdir() if p.is_dir() and not p.name.startswith("."))


def test_every_app_has_cloudbuild_readme_and_doc_entries() -> None:
    root_readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    arch_doc = (REPO_ROOT / "docs" / "architecture.md").read_text(encoding="utf-8")
    for app in _app_dirs():
        assert (app / "cloudbuild.yaml").is_file(), f"Missing {app.name}/cloudbuild.yaml"
        assert (app / "README.md").is_file(), f"Missing {app.name}/README.md"
        assert f"apps/{app.name}" in root_readme, f"{app.name} missing from root README.md"
        assert f"apps/{app.name}" in arch_doc, f"{app.name} missing from docs/architecture.md"


def test_data_catalog_markdown_is_in_sync() -> None:
    expected = render_markdown_catalog()
    actual = (REPO_ROOT / "docs" / "data-catalog.md").read_text(encoding="utf-8")
    assert actual == expected, (
        "docs/data-catalog.md is out of sync with packages/forup-lake/src/forup_lake/catalog/"
        "datasets.yaml. Regenerate with forup_lake.catalog.render_markdown_catalog()."
    )


def test_no_duplicate_storage_classes_in_apps() -> None:
    pattern = re.compile(r"^class\s+(GCSStorage|LocalStorage)\b", re.MULTILINE)
    violations: list[str] = []
    for py_file in APPS_DIR.glob("*/src/**/*.py"):
        text = py_file.read_text(encoding="utf-8")
        if pattern.search(text):
            violations.append(str(py_file.relative_to(REPO_ROOT)))
    assert not violations, (
        f"Duplicate StorageBackend classes found outside packages/forup-lake: {violations}"
    )


def test_catalog_domain_prefix_has_single_owner() -> None:
    from forup_lake.catalog import load_catalog

    owners_by_prefix: dict[str, set[str]] = {}
    for spec in load_catalog():
        owners_by_prefix.setdefault(spec.domain_prefix, set()).add(spec.owner)
    shared = {p: sorted(owners) for p, owners in owners_by_prefix.items() if len(owners) > 1}
    assert not shared, f"Top-level GCS domain_prefix must map 1-to-1 to a single owner: {shared}"


def test_no_hardcoded_lake_paths_in_python_app_src() -> None:
    forbidden = (
        "gs://blankbits-forup-market-data/derived/",
        "gs://blankbits-forup-market-data/signals/",
        "gs://blankbits-forup-market-data/experiments/",
        "gs://blankbits-forup-market-data/massive/silver/",
    )
    violations: list[str] = []
    for py_file in APPS_DIR.glob("*/src/**/*.py"):
        for lineno, line in enumerate(py_file.read_text(encoding="utf-8").splitlines(), start=1):
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            for token in forbidden:
                if token in line:
                    violations.append(f"{py_file.relative_to(REPO_ROOT)}:{lineno}: {token}")
    assert not violations, f"Hardcoded GCS lake paths found: {violations}"


def test_node_favicons_match_canonical_forup_web_asset() -> None:
    expected = CANONICAL_FAVICON.read_bytes()
    for fav in sorted(APPS_DIR.glob("*/public/favicon.svg")):
        assert fav.read_bytes() == expected, (
            f"{fav.relative_to(REPO_ROOT)} differs from packages/forup-web canonical favicon.svg"
        )


def test_backtest_engine_2025_lockbox_literal_guard() -> None:
    allowlist = {"lockbox.py", "config.py"}
    violations: list[str] = []
    bt_src = APPS_DIR / "backtest-engine" / "src"
    for py_file in bt_src.rglob("*.py"):
        if py_file.name in allowlist:
            continue
        for lineno, line in enumerate(py_file.read_text(encoding="utf-8").splitlines(), start=1):
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            if '"2025-' in line or "'2025-" in line:
                violations.append(f"{py_file.relative_to(REPO_ROOT)}:{lineno}: {stripped}")
    assert not violations, (
        f"Unguarded '2025-' literal outside lockbox/config in backtest-engine: {violations}"
    )


def test_no_hardcoded_lake_paths_in_js_apps() -> None:
    forbidden_re = re.compile(
        r"gs://blankbits-forup-market-data/(massive|refdata|derived|signals|experiments)\b"
    )
    candidates: list[Path] = []
    for app in _app_dirs():
        candidates.extend(sorted(app.glob("*.js")))
        src_dir = app / "src"
        if src_dir.is_dir():
            for ext in ("*.js", "*.ts", "*.tsx"):
                candidates.extend(sorted(src_dir.rglob(ext)))

    violations: list[str] = []
    for js_file in candidates:
        for lineno, line in enumerate(js_file.read_text(encoding="utf-8").splitlines(), start=1):
            stripped = line.strip()
            if stripped.startswith(("//", "/*", "*")):
                continue
            if forbidden_re.search(line):
                violations.append(f"{js_file.relative_to(REPO_ROOT)}:{lineno}: {stripped}")
    assert not violations, f"Hardcoded GCS lake paths found in JS/TS apps: {violations}"


def test_uv_workspace_and_lockfile_present() -> None:
    import tomllib

    root_pyproject = REPO_ROOT / "pyproject.toml"
    lockfile = REPO_ROOT / "uv.lock"
    assert root_pyproject.is_file(), "Missing root pyproject.toml"
    assert lockfile.is_file(), "Missing root uv.lock"

    data = tomllib.loads(root_pyproject.read_text(encoding="utf-8"))
    members = set(data.get("tool", {}).get("uv", {}).get("workspace", {}).get("members", []))
    expected_members: set[str] = set()
    for pkg_dir in sorted((REPO_ROOT / "packages").iterdir()):
        if (pkg_dir / "pyproject.toml").is_file():
            expected_members.add(f"packages/{pkg_dir.name}")
    for app_dir in _app_dirs():
        if (app_dir / "pyproject.toml").is_file():
            expected_members.add(f"apps/{app_dir.name}")

    # Allow glob `packages/*` to satisfy package members.
    resolved_members: set[str] = set()
    for m in members:
        if "*" in m:
            for match in REPO_ROOT.glob(m):
                if (match / "pyproject.toml").is_file():
                    resolved_members.add(str(match.relative_to(REPO_ROOT)))
        else:
            resolved_members.add(m)

    missing = sorted(expected_members - resolved_members)
    assert not missing, f"Python workspace members missing from root pyproject.toml: {missing}"
