"""Mechanical repository invariant checks for `blankbits/forup`.

Run from repo root:
  .venv/bin/pytest -v checks/test_repo_invariants.py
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
        "gs://blankbits-forup-market-data/massive/bronze/",
        "gs://blankbits-forup-market-data/refdata/",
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
    for app_dir in _app_dirs():
        if not (app_dir / "package.json").is_file():
            continue
        fav = app_dir / "public" / "favicon.svg"
        assert fav.is_file(), f"Missing {fav.relative_to(REPO_ROOT)}"
        assert fav.read_bytes() == expected, (
            f"{fav.relative_to(REPO_ROOT)} differs from packages/forup-web canonical favicon.svg"
        )


def test_backtest_engine_2025_lockbox_literal_guard() -> None:
    allowlist = {"lockbox.py"}
    guard_re = re.compile(
        r"2025-"
        r"|\b2025(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\b"
        r"|\bdate(?:time)?\(\s*2025\b"
        r"|\.year\s*[=!<>]+\s*2025\b"
    )
    violations: list[str] = []
    lockbox_apps = ("backtest-engine", "signals", "derived-market-data")
    for app_name in lockbox_apps:
        src_root = APPS_DIR / app_name / "src"
        for py_file in src_root.rglob("*.py"):
            if app_name == "backtest-engine" and py_file.name in allowlist:
                continue
            for lineno, line in enumerate(py_file.read_text(encoding="utf-8").splitlines(), start=1):
                stripped = line.strip()
                if stripped.startswith("#"):
                    continue
                if guard_re.search(line):
                    violations.append(f"{py_file.relative_to(REPO_ROOT)}:{lineno}: {stripped}")
        cfg_dir = APPS_DIR / app_name / "config"
        if cfg_dir.is_dir():
            for yaml_file in sorted(cfg_dir.glob("*.yaml")):
                for lineno, line in enumerate(yaml_file.read_text(encoding="utf-8").splitlines(), start=1):
                    stripped = line.strip()
                    if stripped.startswith("#"):
                        continue
                    if guard_re.search(line):
                        violations.append(f"{yaml_file.relative_to(REPO_ROOT)}:{lineno}: {stripped}")
    assert not violations, (
        f"Unguarded 2025 literal found in lockbox-protected apps: {violations}"
    )

    import datetime as dt

    lockbox_text = (APPS_DIR / "backtest-engine" / "src" / "backtest_engine" / "lockbox.py").read_text(
        encoding="utf-8"
    )
    m = re.search(
        r"^DEFAULT_RESEARCH_END_DATE\s*=\s*(?:dt\.)?date\(\s*(\d{4})\s*,\s*(\d{1,2})\s*,\s*(\d{1,2})\s*\)",
        lockbox_text,
        re.MULTILINE,
    )
    assert m is not None, "DEFAULT_RESEARCH_END_DATE literal not found in lockbox.py"
    ceiling = dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    assert ceiling <= dt.date(2024, 12, 31), (
        f"DEFAULT_RESEARCH_END_DATE must stay <= 2024-12-31, got {ceiling.isoformat()}"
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


def test_bun_lock_workspace_name_matches_package_json() -> None:
    import json

    for app_dir in _app_dirs():
        pkg_path = app_dir / "package.json"
        lock_path = app_dir / "bun.lock"
        if not pkg_path.is_file() or not lock_path.is_file():
            continue
        pkg = json.loads(pkg_path.read_text(encoding="utf-8"))
        pkg_name = str(pkg["name"])
        lock_text = lock_path.read_text(encoding="utf-8")
        cleaned = re.sub(r",\s*([}\]])", r"\1", lock_text)
        lock_data = json.loads(cleaned)
        ws_name = str(lock_data.get("workspaces", {}).get("", {}).get("name", ""))
        assert ws_name == pkg_name, (
            f"{lock_path.relative_to(REPO_ROOT)} workspace name {ws_name!r} "
            f"does not match package.json name {pkg_name!r}"
        )


def test_node_apps_import_canonical_theme_css() -> None:
    theme_rel = "packages/forup-web/src/forup_web/static/theme.css"
    for app_dir in _app_dirs():
        if not (app_dir / "package.json").is_file():
            continue
        css_path = app_dir / "src" / "styles" / "app.css"
        assert css_path.is_file(), f"Missing {css_path.relative_to(REPO_ROOT)}"
        css_text = css_path.read_text(encoding="utf-8")
        assert theme_rel in css_text, (
            f"{css_path.relative_to(REPO_ROOT)} must import {theme_rel}"
        )
        dockerfile = app_dir / "Dockerfile"
        assert dockerfile.is_file(), f"Missing {dockerfile.relative_to(REPO_ROOT)}"
        assert theme_rel in dockerfile.read_text(encoding="utf-8"), (
            f"{dockerfile.relative_to(REPO_ROOT)} must COPY {theme_rel}"
        )


def test_forup_hub_apps_json_valid() -> None:
    import json

    apps_json = APPS_DIR / "forup-hub" / "src" / "forup_hub" / "apps.json"
    assert apps_json.is_file(), f"Missing {apps_json.relative_to(REPO_ROOT)}"
    entries = json.loads(apps_json.read_text(encoding="utf-8"))
    assert isinstance(entries, list) and len(entries) > 0
    seen_names: set[str] = set()
    seen_urls: set[str] = set()
    domain_re = re.compile(r"^https://[a-z0-9][a-z0-9-]{4,61}[a-z0-9]\.cloud\.run$")
    arch_doc = (REPO_ROOT / "docs" / "architecture.md").read_text(encoding="utf-8")
    for item in entries:
        assert isinstance(item, dict)
        name = str(item.get("name") or "").strip()
        url = str(item.get("url") or "").strip()
        desc = str(item.get("description") or "").strip()
        assert name and desc and domain_re.match(url), f"Invalid apps.json entry: {item}"
        assert url in arch_doc, f"apps.json URL {url} missing from docs/architecture.md"
        assert name not in seen_names, f"Duplicate app name in apps.json: {name}"
        assert url not in seen_urls, f"Duplicate app URL in apps.json: {url}"
        seen_names.add(name)
        seen_urls.add(url)


def test_no_stale_main_py_in_cloudbuild_or_agents() -> None:
    targets: list[Path] = []
    targets.extend(sorted(REPO_ROOT.glob("cloudbuild*.yaml")))
    targets.extend(sorted(APPS_DIR.glob("*/cloudbuild*.yaml")))
    targets.extend(sorted((REPO_ROOT / "packages").glob("*/cloudbuild*.yaml")))
    agents_md = REPO_ROOT / "AGENTS.md"
    if agents_md.is_file():
        targets.append(agents_md)
    targets.extend(sorted((REPO_ROOT / ".agents").rglob("*.md")))

    violations: list[str] = []
    for path in targets:
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if "main.py" in line:
                violations.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {line.strip()}")
    assert not violations, f"Stale main.py references found: {violations}"


def test_shared_connection_alert_strip_contract() -> None:
    theme_css = (
        REPO_ROOT / "packages/forup-web/src/forup_web/static/theme.css"
    ).read_text(encoding="utf-8")
    assert ".forup-alert-strip" in theme_css, "theme.css must define .forup-alert-strip"

    alert_strip_js = (
        REPO_ROOT / "packages/forup-web/src/forup_web/static/alert_strip.js"
    )
    assert alert_strip_js.is_file(), "Missing shared alert_strip.js in packages/forup-web"
    assert "ForupAlertStrip" in alert_strip_js.read_text(encoding="utf-8")

    node_browser_js = (
        REPO_ROOT / "packages/forup-node-lake/src/browser.js"
    ).read_text(encoding="utf-8")
    assert "classifyConnectionError" in node_browser_js
    assert "formatAlertTime" in node_browser_js

    for node_app in ("price-chart", "price-ladder-viewer"):
        strip_tsx = (
            REPO_ROOT / f"apps/{node_app}/src/components/ConnectionAlertStrip.tsx"
        )
        assert strip_tsx.is_file(), f"Missing ConnectionAlertStrip.tsx in apps/{node_app}"
        assert "forup-alert-strip" in strip_tsx.read_text(encoding="utf-8")

    for py_app, pkg_name in (
        ("backtest-engine", "backtest_engine"),
        ("refdata", "refdata"),
        ("massive-ingest", "massive_ingest"),
    ):
        index_html = (
            REPO_ROOT / f"apps/{py_app}/src/{pkg_name}/static/index.html"
        ).read_text(encoding="utf-8")
        assert "forup-alert-strip" in index_html, (
            f"apps/{py_app} index.html must mount .forup-alert-strip"
        )
        web_py = (
            REPO_ROOT / f"apps/{py_app}/src/{pkg_name}/web.py"
        ).read_text(encoding="utf-8")
        assert "compose_app_js" in web_py, (
            f"apps/{py_app} web.py must compose shared alert_strip.js via compose_app_js"
        )


def test_datasets_yaml_no_symbol_column() -> None:
    from forup_lake.catalog import load_catalog

    violations: list[str] = []
    for spec in load_catalog():
        for col in spec.columns:
            if col.name == "symbol":
                violations.append(f"{spec.id}: symbol")
    assert not violations, (
        f"Canonical lake schemas must use 'ticker', not 'symbol': {violations}"
    )


def test_no_forbidden_lake_subpaths_in_deploy_and_docker() -> None:
    bad_re = re.compile(
        r"FORUP_STORAGE_URI[^\n]*(?:blankbits-forup-market-data|/data)/(massive|refdata|derived|signals|experiments)(?:/|\b)"
    )
    targets: list[Path] = []
    targets.extend(sorted(REPO_ROOT.glob("cloudbuild*.yaml")))
    targets.extend(sorted(APPS_DIR.glob("*/cloudbuild*.yaml")))
    targets.extend(sorted(APPS_DIR.glob("*/Dockerfile")))
    targets.extend(sorted(APPS_DIR.glob("*/deploy/gcp/*.sh")))

    violations: list[str] = []
    for path in targets:
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if line.strip().startswith("#"):
                continue
            if bad_re.search(line):
                violations.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {line.strip()}")
    assert not violations, (
        f"FORUP_STORAGE_URI must point to the lake root, not a domain subpath: {violations}"
    )


def test_node_dockerfiles_copy_imported_root_js() -> None:
    import_re = re.compile(r"""(?:from|import)\s+['"]\./([^'"]+\.js)['"]""")
    for app_dir in _app_dirs():
        server_js = app_dir / "server.js"
        dockerfile = app_dir / "Dockerfile"
        if not server_js.is_file() or not dockerfile.is_file():
            continue
        docker_text = dockerfile.read_text(encoding="utf-8")
        seen: set[str] = set()
        queue: list[str] = ["server.js"]
        while queue:
            rel_name = queue.pop(0)
            if rel_name in seen:
                continue
            seen.add(rel_name)
            js_path = app_dir / rel_name
            assert js_path.is_file(), f"Imported file missing: {js_path.relative_to(REPO_ROOT)}"
            assert f"apps/{app_dir.name}/{rel_name}" in docker_text, (
                f"{dockerfile.relative_to(REPO_ROOT)} missing COPY for apps/{app_dir.name}/{rel_name}"
            )
            for match in import_re.finditer(js_path.read_text(encoding="utf-8")):
                dep = match.group(1)
                if dep not in seen:
                    queue.append(dep)


def test_mini_lake_matches_strict_catalog_schema(tmp_path: Path) -> None:
    from forup_lake.catalog import validate_parquet_schema
    from forup_lake.paths import (
        ew_benchmark_rel_path,
        level_touches_rel_path,
        nbbo_features_rel_path,
        refdata_memberships_rel_path,
        refdata_splits_rel_path,
        rth_daily_summary_rel_path,
        session_levels_rel_path,
        tod_10s_daily_rel_path,
        trades_1s_rel_path,
    )
    from forup_lake.testing import MINI_LAKE_DATES, build_mini_lake

    root = build_mini_lake(tmp_path)
    day = MINI_LAKE_DATES[-1]
    checks = [
        (root / "refdata" / refdata_memberships_rel_path(), "refdata.silver.universe_memberships"),
        (root / "refdata" / refdata_splits_rel_path(), "refdata.silver.splits"),
        (root / "derived" / trades_1s_rel_path(day), "derived.bars.trades_1s"),
        (root / "derived" / rth_daily_summary_rel_path(day), "derived.rollups.rth_daily_summary"),
        (root / "derived" / tod_10s_daily_rel_path(day), "derived.rollups.tod_10s_daily"),
        (root / "derived" / ew_benchmark_rel_path(day), "derived.benchmarks.ew_sp500_1s"),
        (root / "derived" / session_levels_rel_path(day), "derived.baselines.session_levels"),
        (root / "signals" / level_touches_rel_path(day), "signals.level_touches"),
        (root / "signals" / nbbo_features_rel_path(day), "signals.features.level_touches_nbbo"),
    ]
    failures: dict[str, list[str]] = {}
    for path, ds_id in checks:
        errs = validate_parquet_schema(path, ds_id)
        if errs:
            failures[ds_id] = errs
    assert not failures, f"build_mini_lake() drifted from datasets.yaml: {failures}"


def test_python_dockerfiles_copy_uv_workspace_and_non_root() -> None:
    import tomllib

    workspace_members = tomllib.loads(
        (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    )["tool"]["uv"]["workspace"]["members"]
    assert workspace_members, "Expected non-empty [tool.uv.workspace].members"
    user_re = re.compile(r"^\s*USER\s+(?!root\b|0\b)\S+", re.MULTILINE)
    pip_re = re.compile(r"\bpip3?\s+install\b")
    for app_dir in _app_dirs():
        if not (app_dir / "pyproject.toml").is_file():
            continue
        dockerfile = app_dir / "Dockerfile"
        assert dockerfile.is_file(), f"Missing {dockerfile.relative_to(REPO_ROOT)}"
        text = dockerfile.read_text(encoding="utf-8")
        assert "pyproject.toml" in text and "uv.lock" in text, (
            f"{dockerfile.relative_to(REPO_ROOT)} must COPY root pyproject.toml and uv.lock"
        )
        missing_members = [
            member
            for member in workspace_members
            if f"{member}/pyproject.toml" not in text or f"{member}/README.md" not in text
        ]
        assert not missing_members, (
            f"{dockerfile.relative_to(REPO_ROOT)} missing uv workspace member COPYs: {missing_members}"
        )
        assert "uv sync --frozen" in text, (
            f"{dockerfile.relative_to(REPO_ROOT)} must run `uv sync --frozen`"
        )
        assert user_re.search(text), (
            f"{dockerfile.relative_to(REPO_ROOT)} must run as a non-root USER"
        )
        assert not pip_re.search(text), (
            f"{dockerfile.relative_to(REPO_ROOT)} must not use unpinned `pip install`"
        )


def test_gcp_boundaries_and_no_github_actions() -> None:
    assert not (REPO_ROOT / ".github" / "workflows").exists(), (
        "GitHub Actions workflows are disallowed (`blankbits` uses Cloud Build only)"
    )
    forbidden_re = re.compile(r"\b(?:vibe-card|us-west1)\b")
    targets: list[Path] = []
    targets.extend(sorted(REPO_ROOT.glob("cloudbuild*.yaml")))
    targets.extend(sorted(APPS_DIR.glob("*/cloudbuild*.yaml")))
    targets.extend(sorted((REPO_ROOT / "packages").glob("*/cloudbuild*.yaml")))
    targets.extend(sorted(APPS_DIR.glob("*/Dockerfile")))
    targets.extend(sorted(p for p in APPS_DIR.glob("*/deploy/**/*") if p.is_file()))
    targets.extend(sorted(p for p in APPS_DIR.glob("*/src/**/*") if p.is_file() and p.suffix in {".py", ".js", ".ts", ".tsx", ".yaml", ".yml"}))
    violations: list[str] = []
    for path in targets:
        for lineno, line in enumerate(path.read_text(encoding="utf-8", errors="ignore").splitlines(), start=1):
            if forbidden_re.search(line):
                violations.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {line.strip()}")
    assert not violations, f"Forbidden GCP boundary references found: {violations}"


def test_no_tracked_secrets_or_2025_data_files() -> None:
    import subprocess

    from checks.review.policy import (
        is_lockbox_data_path,
        is_secret_path,
        load_review_policy,
    )

    policy = load_review_policy(REPO_ROOT, "")
    out = subprocess.check_output(["git", "ls-files", "-z"], cwd=str(REPO_ROOT))
    tracked = [p for p in out.decode("utf-8", errors="replace").split("\x00") if p]
    violations = [rel for rel in tracked if is_secret_path(rel, policy) or is_lockbox_data_path(rel, policy)]
    assert not violations, f"Tracked secret or 2025 lockbox data files found: {violations}"


def test_massive_api_isolation() -> None:
    forbidden_re = re.compile(
        r"api\.massive\.com|api\.polygon\.io|files\.massive\.com|socket\.massive\.com|delayed\.massive\.com|MASSIVE_API_KEY|MASSIVE_S3_"
    )
    targets: list[Path] = []
    for app_dir in _app_dirs():
        if app_dir.name == "massive-ingest":
            continue
        if (app_dir / "src").is_dir():
            targets.extend(sorted(p for p in (app_dir / "src").rglob("*.py") if p.is_file()))
        hist = app_dir / "historicalStore.js"
        if hist.is_file():
            targets.append(hist)
    targets.extend(sorted(p for p in (REPO_ROOT / "packages").glob("*/src/**/*.py") if p.is_file()))
    violations: list[str] = []
    for path in targets:
        comment_prefixes = ("#",) if path.suffix == ".py" else ("//", "/*", "*")
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            stripped = line.strip()
            if stripped.startswith(comment_prefixes):
                continue
            if forbidden_re.search(line):
                violations.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {stripped}")
    assert not violations, f"Massive API/credential leak outside allowed boundary: {violations}"


def test_parquet_writers_use_validate_parquet_schema() -> None:
    writer_re = re.compile(r"\bparquet_copy_options(?:_from_config)?\b|\bFORMAT PARQUET\b")
    missing: list[str] = []
    for app_dir in _app_dirs():
        if not (app_dir / "pyproject.toml").is_file():
            continue
        py_files = sorted((app_dir / "src").rglob("*.py"))
        texts = [p.read_text(encoding="utf-8") for p in py_files]
        if any(writer_re.search(t) for t in texts) and not any("validate_parquet_schema(" in t for t in texts):
            missing.append(app_dir.name)
    assert not missing, f"Python apps writing Parquet without validate_parquet_schema(): {missing}"


def test_node_dockerfiles_run_as_non_root() -> None:
    user_re = re.compile(r"^\s*USER\s+(\S+)", re.MULTILINE)
    violations: list[str] = []
    for app_dir in _app_dirs():
        dockerfile = app_dir / "Dockerfile"
        if not dockerfile.is_file() or not ((app_dir / "package.json").is_file() or (app_dir / "server.js").is_file()):
            continue
        matches = user_re.findall(dockerfile.read_text(encoding="utf-8"))
        if not matches or matches[-1].lower().split(":", 1)[0] in {"root", "0"}:
            violations.append(str(dockerfile.relative_to(REPO_ROOT)))
    assert not violations, f"Node Dockerfiles must run as non-root USER: {violations}"


def test_web_servers_install_graceful_sigterm_shutdown() -> None:
    py_helper = (REPO_ROOT / "packages/forup-web/src/forup_web/server.py").read_text(encoding="utf-8")
    assert "signal.SIGTERM" in py_helper, "forup_web.server must register signal.SIGTERM"
    node_helper = (REPO_ROOT / "packages/forup-node-lake/src/httpServer.js").read_text(encoding="utf-8")
    assert "'SIGTERM'" in node_helper or '"SIGTERM"' in node_helper, "forup-node-lake httpServer.js must register SIGTERM"

    missing: list[str] = []
    for web_py in sorted(APPS_DIR.glob("*/src/*/web.py")):
        if "serve_http_with_graceful_shutdown(" not in web_py.read_text(encoding="utf-8"):
            missing.append(str(web_py.relative_to(REPO_ROOT)))
    for server_js in sorted(APPS_DIR.glob("*/server.js")):
        if "installGracefulShutdown(" not in server_js.read_text(encoding="utf-8"):
            missing.append(str(server_js.relative_to(REPO_ROOT)))
    assert not missing, f"Web servers missing graceful SIGTERM shutdown helper: {missing}"


def test_prod_file_and_python_function_size_ratchets() -> None:
    from checks.review.policy import load_review_policy
    from checks.size_guard import (
        BASELINE_FILENAME,
        check_file_size_ratchet,
        check_python_function_size_ratchet,
        load_size_baselines,
    )

    baselines = load_size_baselines(REPO_ROOT / BASELINE_FILENAME)
    policy = load_review_policy(REPO_ROOT, "")
    assert baselines["max_file_lines"] == policy.max_prepack_file_lines, (
        f"{BASELINE_FILENAME} max_file_lines ({baselines['max_file_lines']}) must match "
        f"checks/review_policy.json max_prepack_file_lines ({policy.max_prepack_file_lines})"
    )
    file_violations = check_file_size_ratchet(REPO_ROOT, baselines)
    assert not file_violations, "Production file size ratchet failed:\n" + "\n".join(file_violations)
    fn_violations = check_python_function_size_ratchet(REPO_ROOT, baselines)
    assert not fn_violations, "Python function size ratchet failed:\n" + "\n".join(fn_violations)


def test_biome_size_override_paths_exist() -> None:
    from checks.size_guard import check_biome_grandfathered_paths

    violations = check_biome_grandfathered_paths(REPO_ROOT)
    assert not violations, "Stale biome.json size override path(s):\n" + "\n".join(violations)

