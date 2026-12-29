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
    for fav in sorted(APPS_DIR.glob("*/public/favicon.svg")):
        assert fav.read_bytes() == expected, (
            f"{fav.relative_to(REPO_ROOT)} differs from packages/forup-web canonical favicon.svg"
        )


def test_backtest_engine_2025_lockbox_literal_guard() -> None:
    allowlist = {"lockbox.py", "config.py"}
    guard_re = re.compile(
        r"2025-"
        r"|\b2025(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\b"
        r"|\bdate(?:time)?\(\s*2025\b"
        r"|\.year\s*[=!<>]+\s*2025\b"
    )
    violations: list[str] = []
    scan_roots = (
        APPS_DIR / "backtest-engine" / "src",
        APPS_DIR / "signals" / "src",
        APPS_DIR / "derived-market-data" / "src",
    )
    for root in scan_roots:
        for py_file in root.rglob("*.py"):
            if root == APPS_DIR / "backtest-engine" / "src" and py_file.name in allowlist:
                continue
            for lineno, line in enumerate(py_file.read_text(encoding="utf-8").splitlines(), start=1):
                stripped = line.strip()
                if stripped.startswith("#"):
                    continue
                if guard_re.search(line):
                    violations.append(f"{py_file.relative_to(REPO_ROOT)}:{lineno}: {stripped}")
    for yaml_file in sorted((APPS_DIR / "backtest-engine" / "config").glob("*.yaml")):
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


def test_ci_code_review_script(tmp_path: Path) -> None:
    import ast
    import importlib.util
    import io
    import json
    import subprocess
    import urllib.request
    from unittest.mock import patch

    # Client-side Antigravity hooks must remain removed (enforcement is server-side).
    assert not (REPO_ROOT / ".agents" / "hooks.json").exists()
    assert not (REPO_ROOT / "checks" / "pre_push_guard.py").exists()
    assert (REPO_ROOT / ".agents" / "skills" / "code-review" / "RUBRIC.md").is_file()

    cb_root_text = (REPO_ROOT / "cloudbuild.yaml").read_text(encoding="utf-8")
    assert "ci-python:3.12" in cb_root_text
    assert "ruff check --select E,F,I,W,UP,B --ignore E501 checks" in cb_root_text
    assert "pyright" in cb_root_text

    cb_path = REPO_ROOT / "cloudbuild.code-review.yaml"
    script_path = REPO_ROOT / "checks" / "ci_code_review.py"
    assert cb_path.is_file() and script_path.is_file()
    cb_text = cb_path.read_text(encoding="utf-8")
    assert "checks/ci_code_review.py" in cb_text
    assert "forup-code-reviewer" in cb_text
    assert "ci-python:3.12" in cb_text

    script_source = script_path.read_text(encoding="utf-8")
    ast.parse(script_source, filename=str(script_path), feature_version=(3, 11))

    import sys

    spec = importlib.util.spec_from_file_location("ci_code_review", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.modules.pop(spec.name, None)

    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("TOP_SECRET\n", encoding="utf-8")

    def _git(*args: str) -> str:
        proc = subprocess.run(
            ["git", *args], cwd=str(repo), check=True, capture_output=True, text=True
        )
        return proc.stdout.strip()

    _git("init", "-b", "main")
    _git("config", "user.email", "test@example.com")
    _git("config", "user.name", "Test")
    (repo / ".agents" / "skills" / "code-review").mkdir(parents=True)
    (repo / ".agents" / "skills" / "code-review" / "RUBRIC.md").write_text(
        "# Trusted Rubric\nTRUSTED_RUBRIC_MARKER\n", encoding="utf-8"
    )
    (repo / "AGENTS.md").write_text("# Trusted Agents\nTRUSTED_AGENTS_MARKER\n", encoding="utf-8")
    (repo / "apps" / "demo").mkdir(parents=True)
    demo_file = repo / "apps" / "demo" / "app.py"
    demo_file.write_text("def add(a: int, b: int) -> int:\n    return a + b\n", encoding="utf-8")
    long_file = repo / "apps" / "demo" / "long.py"
    long_file.write_text("".join(f"v{i} = {i}\n" for i in range(1, 451)), encoding="utf-8")
    (repo / "apps" / "demo" / "AGENTS.md").write_text("# Demo rules\n", encoding="utf-8")
    (repo / "apps" / "demo" / "escape.txt").symlink_to(outside)
    (repo / "apps" / "demo" / ".env.example").write_text("FOO=bar\n", encoding="utf-8")
    lockbox_dir = repo / "data" / "year=2025" / "month=01"
    lockbox_dir.mkdir(parents=True)
    (lockbox_dir / "data.parquet").write_bytes(b"PAR1")
    _git("add", ".")
    _git("commit", "-m", "initial")
    _git("update-ref", "refs/remotes/origin/main", "HEAD")
    init_sha = _git("rev-parse", "HEAD")

    # Confinement: head_sha-pinned read_file blocks traversal, symlinks, .git/, lockbox, secrets.
    for bad_path in (
        "../secret.txt",
        "apps/demo/escape.txt",
        ".git/config",
        "data/year=2025/month=01/data.parquet",
        "data/YEAR=2025/data.parquet",
        "data/trades_2025.parquet",
        "experiments/_ledger/LOCKBOX_2025/run-1.json",
        "data/2025-01-02.csv.gz",
        "data/date=2025-01-02.csv.gz",
        "data/2025.duckdb",
        ".env",
        "apps/demo/.env.local",
        "apps/demo/deploy.secrets.yaml",
        "apps/demo/deploy.secrets.yml",
        "certs/server.pem",
        "service-account-prod.json",
        ".npmrc",
    ):
        assert "error" in mod._tool_read_file(repo, init_sha, {"path": bad_path}), bad_path

    env_ex = mod._tool_read_file(repo, init_sha, {"path": "apps/demo/.env.example"})
    assert "1: FOO=bar" in env_ex["content"]
    read_ok = mod._tool_read_file(
        repo, init_sha, {"path": "apps/demo/app.py", "start_line": 1, "end_line": 2}
    )
    assert "1: def add" in read_ok["content"] and read_ok["total_lines"] == 2
    read_tail = mod._tool_read_file(repo, init_sha, {"path": "apps/demo/long.py", "start_line": 420})
    assert "420: v420 = 420" in read_tail["content"] and read_tail["end_line"] == 450
    read_none = mod._tool_read_file(
        repo, init_sha, {"path": "apps/demo/long.py", "start_line": None, "end_line": None}
    )
    assert read_none["start_line"] == 1 and read_none["end_line"] == 400
    read_past = mod._tool_read_file(repo, init_sha, {"path": "apps/demo/app.py", "start_line": 99})
    assert read_past["content"] == "" and read_past["total_lines"] == 2
    assert "error" in mod._tool_read_file(repo, init_sha, {"path": "apps/demo/app.py", "start_line": True})
    assert "error" in mod._tool_read_file(repo, init_sha, {"path": "apps/demo/app.py", "end_line": False})

    # search_repo (literal + regex + byte-cap truncation) and list_files (500 cap + -z).
    assert mod._tool_search_repo(repo, init_sha, {"pattern": "def add"})["match_count"] == 1
    assert mod._tool_search_repo(repo, init_sha, {"pattern": "add(a: int", "literal": True})["match_count"] == 1
    assert mod._tool_search_repo(repo, init_sha, {"pattern": "def add|zzz_none"})["match_count"] == 1
    assert mod._tool_search_repo(repo, init_sha, {"pattern": "zzz_no_such_symbol"}) == {
        "match_count": 0,
        "truncated": False,
        "output": "",
    }
    with patch.object(mod, "_MAX_TOOL_BYTES", 20):
        trunc = mod._tool_search_repo(repo, init_sha, {"pattern": "v10"})
        assert trunc["truncated"] is True
    with patch.object(subprocess, "run", side_effect=subprocess.TimeoutExpired(["git", "grep"], 20)):
        assert "error" in mod._tool_search_repo(repo, init_sha, {"pattern": "def add"})
    assert "error" in mod._tool_search_repo(repo, init_sha, {"pattern": "x", "path_glob": ":(top)apps"})
    assert "apps/demo/app.py" in mod._tool_list_files(repo, init_sha, {"directory": "apps/demo"})["files"]
    assert "error" in mod._tool_list_files(repo, init_sha, {"directory": ".."})

    # Tier selection tests (hermetic against caller env overrides).
    def mk_stats(files: list[str], add: int, dele: int = 0, ren: dict[str, str] | None = None) -> object:
        return mod.DiffStatSummary(files, files, add, dele, "", ren or {})
    with patch.dict("os.environ", {"FORUP_REVIEW_MODEL": "", "FORUP_REVIEW_THINKING_LEVEL": ""}):
        t_docs = mod._select_review_tier(mk_stats(["README.md"], 10))
        t_small = mod._select_review_tier(mk_stats(["apps/demo/app.py"], 30))
        t_std = mod._select_review_tier(mk_stats([f"apps/demo/f{i}.py" for i in range(6)], 200))
        t_small_hr = mod._select_review_tier(mk_stats(["packages/forup-lake/x.py"], 20))
        t_small_gate = mod._select_review_tier(mk_stats(["cloudbuild.yaml"], 10))
        t_deep_risk = mod._select_review_tier(mk_stats(["packages/forup-lake/x.py"], 200))
        t_deep_big = mod._select_review_tier(mk_stats([f"apps/demo/f{i}.py" for i in range(21)], 100))
        t_deep_ren = mod._select_review_tier(mk_stats(["apps/demo/foo.py"], 1, 0, {"apps/demo/foo.py": "checks/foo.py"}))
        t_delta_app = mod._select_delta_tier(mk_stats(["apps/demo/app.py"], 10))
        t_delta_gate = mod._select_delta_tier(mk_stats(["checks/foo.py"], 10))
        t_hooks = mod._select_review_tier(mk_stats([".agents/hooks.json"], 5))
        t_hr_to_md = mod._select_review_tier(mk_stats(["docs/storage.md"], 200, 0, {"docs/storage.md": "packages/forup-lake/storage.py"}))
    assert (t_docs.name, t_docs.model, t_docs.explore_thinking_level, t_docs.verdict_thinking_level, t_docs.max_turns) == ("fast", mod._FAST_MODEL, "LOW", "LOW", 4)
    assert (t_small.name, t_small.explore_thinking_level, t_small.verdict_thinking_level, t_small.max_turns) == ("fast", "MEDIUM", "MEDIUM", 4)
    assert (t_std.name, t_std.model, t_std.explore_thinking_level, t_std.verdict_thinking_level, t_std.max_turns) == ("standard", mod._FAST_MODEL, "MEDIUM", "HIGH", 6)
    assert (t_small_hr.name, t_small_hr.model, t_small_hr.max_turns) == ("standard", mod._FAST_MODEL, 6)
    assert (t_small_gate.name, t_small_gate.model, t_small_gate.explore_thinking_level, t_small_gate.verdict_thinking_level, t_small_gate.max_turns) == ("deep", mod._DEEP_MODEL, "MEDIUM", "HIGH", 5)
    assert (t_deep_risk.name, t_deep_risk.model, t_deep_risk.explore_thinking_level, t_deep_risk.verdict_thinking_level, t_deep_risk.max_turns) == ("deep", mod._DEEP_MODEL, "MEDIUM", "HIGH", 8)
    assert (t_deep_big.name, t_deep_ren.name, t_hooks.name, t_hr_to_md.name) == ("deep", "deep", "deep", "deep")
    assert (t_delta_app.name, t_delta_app.model, t_delta_app.verdict_thinking_level, t_delta_app.max_turns) == ("delta", mod._FAST_MODEL, "MEDIUM", 4)
    assert (t_delta_gate.name, t_delta_gate.model, t_delta_gate.verdict_thinking_level, t_delta_gate.max_turns) == ("delta", mod._DEEP_MODEL, "HIGH", 4)

    # Tampered PR HEAD RUBRIC.md/AGENTS.md must be ignored when rubric_ref="origin/main".
    _git("checkout", "-b", "feat/change")
    (repo / ".agents" / "skills" / "code-review" / "RUBRIC.md").write_text("EVIL_RUBRIC\n", encoding="utf-8")
    (repo / "AGENTS.md").write_text("EVIL_AGENTS\n", encoding="utf-8")
    demo_file.write_text("def add(a: int, b: int) -> int:\n    return a + b + 0\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "noop change and tamper attempt")
    head_sha = _git("rev-parse", "HEAD")

    sys_instr = mod._build_system_instruction(repo, "origin/main")
    assert "TRUSTED_RUBRIC_MARKER" in sys_instr and "EVIL_RUBRIC" not in sys_instr
    stats = mod._collect_diff_stats(repo, init_sha, head_sha)
    ctx = mod._load_review_context(repo, init_sha, head_sha, stats, "origin/main")
    trusted_hdr, untrusted_body = ctx.user_prompt.split('<untrusted_pr_data nonce="', 1)
    assert "TRUSTED_AGENTS_MARKER" in trusted_hdr and "EVIL_AGENTS" not in trusted_hdr
    assert "EVIL_AGENTS" in untrusted_body
    assert "return a + b + 0" in mod._tool_get_file_diff(repo, init_sha, head_sha, {"path": "apps/demo/app.py"})["diff"]

    # Turn-0 text recovery + mixed [read_file, submit_review] rejection + thoughtSignature preservation.
    captured: list[dict[str, object]] = []
    def _mk_resp(parts: list[dict[str, object]]) -> dict[str, object]:
        return {"candidates": [{"content": {"role": "model", "parts": parts}}]}

    findings_sample = [
        {"severity": "Warning", "lens": "DRY", "location": "a.py:1", "issue": "Warn.", "fix": "Ref."},
        *({"severity": "Cleanup", "lens": "S", "location": f"a.py:{i}", "issue": f"C{i}.", "fix": f"F{i}."} for i in range(1, 5)),
    ]
    responses = [
        _mk_resp([{"text": "Let me inspect."}]),
        _mk_resp([
            {"functionCall": {"id": "c1", "name": "read_file", "args": {"path": "apps/demo/app.py"}}, "thoughtSignature": "sig1"},
            {"functionCall": {"id": "c2", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "early", "findings": []}}},
        ]),
        _mk_resp([
            {"functionCall": {"id": "c3", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "Checked.", "findings": findings_sample}}},
        ]),
    ]

    def _fake_call(**kwargs: object) -> tuple[object, str]:
        captured.append(json.loads(json.dumps(kwargs["payload"])))
        return responses[len(captured) - 1], "fake-token"

    with patch.object(mod, "_call_vertex_ai", side_effect=_fake_call):
        rc = mod.run_review(
            repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main",
            project="blankbits", location="global", max_turns_override=6, token="fake-token",
        )
    assert rc == 0  # [Warning] + [Cleanup] are non-blocking.
    assert "toolConfig" not in captured[1]  # Turn-0 text did NOT prematurely lock submit_review.
    turn3_contents = captured[2]["contents"]
    assert isinstance(turn3_contents, list)
    assert turn3_contents[3]["parts"][0]["thoughtSignature"] == "sig1"
    assert "error" in turn3_contents[4]["parts"][1]["functionResponse"]["response"]

    # [Cleanup] display cap at 3.
    rendered = mod._format_report(
        {"verdict": "PASS", "coverage_summary": "ok", "pre_existing_notes": [], "findings": findings_sample},
        True, [], tier=t_small, base_sha=init_sha, head_sha=head_sha, elapsed_s=1.0, turns_used=3,
    )
    assert "C3." in rendered and "C4." not in rendered

    # Deterministic merge gate + schema_grace_used recovery on final turn.
    def _run(**kw: object) -> int:
        return mod.run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", token="t", **kw)

    blocker_resp = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "x", "findings": [{"severity": "Blocker", "lens": "Sec", "location": "a.py:1", "issue": "B", "fix": "F"}]}}}]), "t")
    fail_empty_resp = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "FAIL", "coverage_summary": "x", "findings": []}}}]), "t")
    bad_sub = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "MAYBE"}}}]), "t")
    good_sub = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "ok", "findings": []}}}]), "t")
    with patch.object(mod, "_call_vertex_ai", return_value=blocker_resp):
        assert _run() == 1
    with patch.object(mod, "_call_vertex_ai", return_value=fail_empty_resp):
        assert _run() == 1
    with patch.object(mod, "_call_vertex_ai", side_effect=[bad_sub, good_sub]) as mock_g:
        assert _run(max_turns_override=1) == 0 and mock_g.call_count == 2

    # Hard PR size cap, high-risk rename tiering, and parallel read cache dedupe.
    _git("checkout", "-b", "feat/size", "main")
    (repo / "uv.lock").write_text("x = 1\n" * 200, encoding="utf-8")
    (repo / "docs").mkdir(exist_ok=True)
    (repo / "docs" / "data-catalog.md").write_text("row\n" * 200, encoding="utf-8")
    _git("mv", "apps/demo/long.py", "apps/demo/long_renamed.py")
    _git("add", ".")
    _git("commit", "-m", "lockfiles and rename")
    ren_sha = _git("rev-parse", "HEAD")
    sz_stats = mod._collect_diff_stats(repo, init_sha, ren_sha)
    assert sz_stats.added_lines == 0 and sz_stats.non_generated_files == ["apps/demo/long_renamed.py"]
    assert "rename from apps/demo/long.py" in mod._tool_get_file_diff(repo, init_sha, ren_sha, {"path": "apps/demo/long_renamed.py"}, sz_stats.rename_sources)["diff"]
    with patch.object(mod, "_call_vertex_ai", return_value=fail_empty_resp) as mock_v:
        assert _run(max_added_lines=5, max_files=2) == 1
        mock_v.assert_called_once()
    (repo / "apps" / "demo" / "big.py").write_text("a = 1\n" * 10, encoding="utf-8")
    _git("add", "apps/demo/big.py")
    _git("commit", "-m", "exceed lines")
    big_sha = _git("rev-parse", "HEAD")
    with patch.object(mod, "_call_vertex_ai") as mock_v2:
        assert _run(max_added_lines=5, max_files=30) == 1
        assert _run(max_added_lines=100, max_files=1) == 1
        mock_v2.assert_not_called()
    with patch.object(mod, "_MAX_DIFF_BYTES", 20):
        ctx_ov = mod._load_review_context(repo, init_sha, big_sha, mod._collect_diff_stats(repo, init_sha, big_sha), "origin/main")
        assert "apps/demo/big.py" in ctx_ov.omitted_files and "Omitted Diff Files" in ctx_ov.user_prompt
    cache: dict[tuple[str, str], dict[str, object]] = {}
    with patch.object(mod, "_tool_read_file", return_value={"ok": True}) as mock_rf:
        res_par = mod._execute_read_tools_parallel(repo, init_sha, big_sha, [("read_file", {"path": "a"}), ("read_file", {"path": "a"})], cache)
        assert res_par == [{"ok": True}, {"ok": True}] and mock_rf.call_count == 1
        mod._execute_read_tools_parallel(repo, init_sha, big_sha, [("read_file", {"path": "a"})], cache)
        assert mock_rf.call_count == 1

    # Non-ASCII, colon paths, get_file_diff confinement, rename-from-secret & all-redacted diffs.
    _git("checkout", "-b", "feat/paths", "main")
    cafe = repo / "apps" / "café"
    cafe.mkdir(parents=True)
    (cafe / ".env").write_text("NON_ASCII_SECRET=1\n", encoding="utf-8")
    (cafe / "trades_2025.csv").write_text("NON_ASCII_LOCKBOX=1\n", encoding="utf-8")
    _git("add", "-f", "apps/café/.env", "apps/café/trades_2025.csv")
    _git("commit", "-m", "all redacted")
    all_red_sha = _git("rev-parse", "HEAD")
    ctx_all = mod._load_review_context(repo, init_sha, all_red_sha, mod._collect_diff_stats(repo, init_sha, all_red_sha), "origin/main")
    assert "All changed file diffs redacted." in ctx_all.user_prompt and "NON_ASCII_SECRET" not in ctx_all.user_prompt
    (cafe / "notes.py").write_text("NON_ASCII_OK = 1\n", encoding="utf-8")
    colon = repo / "apps" / "a:b"
    colon.mkdir(parents=True)
    (colon / ".env").write_text("COLON_SECRET=1\n", encoding="utf-8")
    _git("add", "-f", "apps/café/notes.py", "apps/a:b/.env")
    _git("commit", "-m", "non-ascii and colon paths")
    paths_sha = _git("rev-parse", "HEAD")
    for bad_d in ("apps/café", "apps", ":(glob)**/.env*", "apps/café/.env", "apps/café/trades_2025.csv"):
        assert "error" in mod._tool_get_file_diff(repo, init_sha, paths_sha, {"path": bad_d}), bad_d
    for lit_glob in ("*", "apps/café/.env*"):
        assert mod._tool_get_file_diff(repo, init_sha, paths_sha, {"path": lit_glob})["diff"] == ""
    assert "error" in mod._tool_get_file_diff(repo, init_sha, paths_sha, {"path": "apps/café/notes.py"}, {"apps/café/notes.py": "apps/café/.env"})
    listed = mod._tool_list_files(repo, paths_sha, {"directory": "apps"})["files"]
    assert "apps/café/notes.py" in listed and "apps/café/.env" not in listed
    assert "apps/café/trades_2025.csv" not in listed and "apps/a:b/.env" not in listed
    assert mod._tool_search_repo(repo, paths_sha, {"pattern": "NON_ASCII_OK"})["output"].startswith("apps/café/notes.py:1:")
    assert mod._tool_search_repo(repo, paths_sha, {"pattern": "NON_ASCII_SECRET|NON_ASCII_LOCKBOX|COLON_SECRET"})["match_count"] == 0
    ctx_red = mod._load_review_context(repo, init_sha, paths_sha, mod._collect_diff_stats(repo, init_sha, paths_sha), "origin/main")
    assert "NON_ASCII_SECRET" not in ctx_red.user_prompt and "NON_ASCII_LOCKBOX" not in ctx_red.user_prompt
    assert "DIFF REDACTED" in ctx_red.user_prompt and "NON_ASCII_OK" in ctx_red.user_prompt

    # Sticky PR comment upsert: POST when absent, PATCH when marker exists.
    def _mock_urlopen(existing: list[dict[str, object]], calls: list[tuple[str, str]]):
        def _fake(req: urllib.request.Request, timeout: int = 15):
            calls.append((req.get_method(), req.full_url))
            return io.BytesIO(json.dumps(existing if req.get_method() == "GET" else {"id": 99}).encode())
        return _fake

    post_calls, untrusted_calls, patch_calls = [], [], []
    with patch.object(urllib.request, "urlopen", side_effect=_mock_urlopen([], post_calls)):
        mod._upsert_github_pr_comment(repo_slug="blankbits/forup", pr_number=7, body=f"{mod._PR_COMMENT_MARKER}\nhi", github_token="tok")
    with patch.object(urllib.request, "urlopen", side_effect=_mock_urlopen([{"id": 41, "body": mod._PR_COMMENT_MARKER, "author_association": "NONE"}], untrusted_calls)):
        mod._upsert_github_pr_comment(repo_slug="blankbits/forup", pr_number=7, body=f"{mod._PR_COMMENT_MARKER}\nupd", github_token="tok")
    with patch.object(urllib.request, "urlopen", side_effect=_mock_urlopen([{"id": 42, "body": mod._PR_COMMENT_MARKER, "author_association": "OWNER"}], patch_calls)):
        mod._upsert_github_pr_comment(repo_slug="blankbits/forup", pr_number=7, body=f"{mod._PR_COMMENT_MARKER}\nupd", github_token="tok")
    assert post_calls[1][0] == "POST" and post_calls[1][1].endswith("/issues/7/comments")
    assert untrusted_calls[1][0] == "POST" and untrusted_calls[1][1].endswith("/issues/7/comments")
    assert patch_calls[1][0] == "PATCH" and patch_calls[1][1].endswith("/issues/comments/42")

    # File-to-dir replacement (cfg -> cfg/.env) and rename + dir (cfg -> cfg_moved.py + cfg/.env) must not leak.
    _git("checkout", "-b", "feat/f2d-base", "main")
    (repo / "apps" / "demo" / "cfg").write_text("OLD_CFG=1\n", encoding="utf-8")
    _git("add", "apps/demo/cfg")
    _git("commit", "-m", "add cfg file")
    f2d_base = _git("rev-parse", "HEAD")
    (repo / "apps" / "demo" / "cfg").unlink()
    (repo / "apps" / "demo" / "cfg").mkdir()
    (repo / "apps" / "demo" / "cfg" / ".env").write_text("F2D_SECRET=1\n", encoding="utf-8")
    _git("add", "-A", "-f")
    _git("commit", "-m", "replace file with dir secret")
    f2d_sha = _git("rev-parse", "HEAD")
    ctx_f2d = mod._load_review_context(repo, f2d_base, f2d_sha, mod._collect_diff_stats(repo, f2d_base, f2d_sha), "origin/main")
    assert "OLD_CFG=1" in ctx_f2d.user_prompt and "F2D_SECRET" not in ctx_f2d.user_prompt
    d_f2d = mod._tool_get_file_diff(repo, f2d_base, f2d_sha, {"path": "apps/demo/cfg"})["diff"]
    assert "OLD_CFG=1" in d_f2d and "F2D_SECRET" not in d_f2d
    _git("checkout", "-b", "feat/f2d-ren", f2d_base)
    (repo / "apps" / "demo" / "cfg").rename(repo / "apps" / "demo" / "cfg_moved.py")
    (repo / "apps" / "demo" / "cfg").mkdir()
    (repo / "apps" / "demo" / "cfg" / ".env").write_text("F2D_REN_SECRET=1\n", encoding="utf-8")
    _git("add", "-A", "-f")
    _git("commit", "-m", "rename cfg and add dir secret")
    f2d_ren_sha = _git("rev-parse", "HEAD")
    f2d_ren_stats = mod._collect_diff_stats(repo, f2d_base, f2d_ren_sha)
    ctx_f2d_r = mod._load_review_context(repo, f2d_base, f2d_ren_sha, f2d_ren_stats, "origin/main")
    assert "rename from apps/demo/cfg" in ctx_f2d_r.user_prompt and "F2D_REN_SECRET" not in ctx_f2d_r.user_prompt
    d_f2d_r = mod._tool_get_file_diff(repo, f2d_base, f2d_ren_sha, {"path": "apps/demo/cfg_moved.py"}, f2d_ren_stats.rename_sources)["diff"]
    assert "rename from apps/demo/cfg" in d_f2d_r and "F2D_REN_SECRET" not in d_f2d_r

    # _call_vertex_ai: HTTP 401 refresh still executes after _MAX_API_RETRIES - 1 retryable 429s.
    import urllib.error
    from email.message import Message
    seen_auth: list[str] = []
    http_seq: list[int] = [429] * (mod._MAX_API_RETRIES - 1) + [401, 200]
    def _fake_vertex_open(req: urllib.request.Request, timeout: int = 120):
        seen_auth.append(req.get_header("Authorization") or "")
        code = http_seq.pop(0)
        if code != 200:
            raise urllib.error.HTTPError(req.full_url, code, "err", Message(), io.BytesIO(b"err"))
        return io.BytesIO(b'{"ok": true}')
    with patch.object(urllib.request, "urlopen", side_effect=_fake_vertex_open), patch.object(mod, "_get_access_token", return_value="new-tok"), patch.object(mod.time, "sleep"):
        res_ok, final_tok = mod._call_vertex_ai(endpoint="https://x", token="old-tok", payload={}, allow_token_refresh=True)
    assert res_ok == {"ok": True} and final_tok == "new-tok" and seen_auth[-1] == "Bearer new-tok"

    # Pre-LLM deterministic fail-closed blocking on secret/2025-lockbox paths.
    _git("checkout", "feat/paths")
    with patch.object(mod, "_call_vertex_ai") as mock_blocked_v:
        assert _run() == 1
        mock_blocked_v.assert_not_called()

    # SSE streaming parser: merges text/thought, preserves functionCall+thoughtSignature, captures usage, JSON fallback, retryable error, EOF, empty-parts candidate.
    import http.client
    sse_lines = [
        b'data: {"candidates":[{"content":{"parts":[{"text":"Think ","thought":true}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":"hard.","thought":true}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":"Checking "}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":"diff."}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"functionCall":{"name":"submit_review","id":"c9","args":{"verdict":"PASS","coverage_summary":"ok","findings":[]}},"thoughtSignature":"sig9"}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":100,"thoughtsTokenCount":12,"candidatesTokenCount":20}}\n',
        b'data: [DONE]\n',
    ]
    parsed_sse = mod._parse_sse_response(sse_lines)
    sse_parts = parsed_sse["candidates"][0]["content"]["parts"]
    assert sse_parts[0] == {"text": "Think hard.", "thought": True}
    assert sse_parts[1] == {"text": "Checking diff."}
    assert sse_parts[2]["thoughtSignature"] == "sig9" and sse_parts[2]["functionCall"]["id"] == "c9"
    assert parsed_sse["candidates"][0]["finishReason"] == "STOP"
    assert parsed_sse["usageMetadata"]["thoughtsTokenCount"] == 12
    assert mod._parse_sse_response([b'{"candidates": []}']) == {"candidates": []}
    safety_empty = mod._parse_sse_response([b'data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"SAFETY"}],"promptFeedback":{"blockReason":"NONE"}}\n'])
    assert "content" not in safety_empty["candidates"][0] and safety_empty["candidates"][0]["finishReason"] == "SAFETY"
    try:
        mod._parse_sse_response([b'data: {"error":{"code":503,"message":"overloaded"}}\n'])
        raise AssertionError("Expected _RetryableSSEError for 503 SSE error chunk")
    except mod._RetryableSSEError as exc:
        assert "overloaded" in str(exc)
    try:
        mod._parse_sse_response([b'data: {"error":{"code":400,"message":"bad"}}\n'])
        raise AssertionError("Expected RuntimeError for 400 SSE error chunk")
    except RuntimeError as exc:
        assert not isinstance(exc, mod._RetryableSSEError) and "bad" in str(exc)
    for trunc_lines in (
        [],
        [b'data: {"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}\n'],
        [b'data: {"candidates":[{"content":{"parts":[{"text":"partial"}]}}],"promptFeedback":{"blockReason":"OTHER"}}\n'],
    ):
        try:
            mod._parse_sse_response(trunc_lines)
            raise AssertionError(f"Expected IncompleteRead for {trunc_lines!r}")
        except http.client.IncompleteRead:
            pass
    # End-to-end _call_vertex_ai retries SSE 503 & truncated stream, fails fast on 400 SSE error.
    sse_streams = [
        io.BytesIO(b'data: {"error":{"code":503,"message":"temp"}}\n'),
        io.BytesIO(b'data: {"candidates":[{"content":{"parts":[{"text":"half"}]}}]}\n'),
        io.BytesIO(b'data: {"candidates":[{"content":{"parts":[{"text":"ok"}]},"finishReason":"STOP"}]}\n'),
    ]
    sse_attempts = 0
    def _mock_sse_retry(req: urllib.request.Request, timeout: int = 240):
        nonlocal sse_attempts
        sse_attempts += 1
        return sse_streams.pop(0)
    with patch.object(urllib.request, "urlopen", side_effect=_mock_sse_retry), patch.object(mod.time, "sleep"):
        sse_ok, _ = mod._call_vertex_ai(endpoint="https://x", token="t", payload={})
    assert sse_attempts == 3 and sse_ok["candidates"][0]["finishReason"] == "STOP"
    sse_bad_attempts = 0
    def _mock_sse_400(req: urllib.request.Request, timeout: int = 240):
        nonlocal sse_bad_attempts
        sse_bad_attempts += 1
        return io.BytesIO(b'data: {"error":{"code":400,"message":"invalid"}}\n')
    with patch.object(urllib.request, "urlopen", side_effect=_mock_sse_400), patch.object(mod.time, "sleep"):
        try:
            mod._call_vertex_ai(endpoint="https://x", token="t", payload={})
            raise AssertionError("Expected RuntimeError for 400 SSE error")
        except RuntimeError as exc:
            assert "invalid" in str(exc)
    assert sse_bad_attempts == 1

    # Dynamic per-turn thinkingLevel + pre-packed changed files + PR commit messages.
    _git("checkout", "feat/change")
    assert "### Pre-Packed Changed Files (Head)" in ctx.user_prompt
    assert "1: def add(a: int, b: int) -> int:" in ctx.user_prompt
    assert "### PR Commit Messages (Intent)" in ctx.user_prompt
    assert "noop change and tamper attempt" in ctx.user_prompt
    assert mod._prepack_changed_files(repo, init_sha, ["apps/demo/long.py"])[1] == 0
    assert mod._prepack_changed_files(repo, init_sha, ["apps/demo/.env"])[1] == 0
    seen_levels: list[str] = []
    dyn_resps = [
        _mk_resp([{"functionCall": {"id": "r1", "name": "read_file", "args": {"path": "apps/demo/app.py"}}}]),
        _mk_resp([{"functionCall": {"id": "r2", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "ok", "findings": []}}}]),
    ]
    def _capture_levels(**kwargs: object) -> tuple[object, str]:
        p = kwargs["payload"]
        assert isinstance(p, dict)
        seen_levels.append(p["generationConfig"]["thinkingConfig"]["thinkingLevel"])
        return dyn_resps[len(seen_levels) - 1], "t"
    with patch.dict("os.environ", {"FORUP_REVIEW_MODEL": "", "FORUP_REVIEW_THINKING_LEVEL": ""}), patch.object(mod, "_call_vertex_ai", side_effect=_capture_levels):
        assert _run(max_turns_override=2) == 0
    assert seen_levels == ["MEDIUM", "HIGH"]
    rendered_exec = mod._format_report(
        {"verdict": "PASS", "coverage_summary": "ok", "pre_existing_notes": [], "findings": []},
        True, [], tier=t_std, base_sha=init_sha, head_sha=head_sha, elapsed_s=1.0, turns_used=1,
        executed_levels=["MEDIUM"],
    )
    assert "`thinkingLevel=MEDIUM`" in rendered_exec and "MEDIUM->HIGH" not in rendered_exec

    # HMAC state validation, untrusted replay rejection, and delta eligibility/fallback.
    _git("checkout", "-b", "feat/delta", "feat/change")
    demo_file.write_text("def add(a: int, b: int) -> int:\n    return a + b + 1\n", encoding="utf-8")
    _git("add", "apps/demo/app.py")
    _git("commit", "-m", "fix blocker in app.py")
    delta_head = _git("rev-parse", "HEAD")
    rubric_sha = mod._compute_rubric_sha(repo, "origin/main")
    full_stats_d = mod._collect_diff_stats(repo, init_sha, delta_head)
    # _build_review_state returns None rather than silently truncating or storing empty FAIL.
    assert mod._build_review_state(base_sha=init_sha, head_sha=head_sha, rubric_sha=rubric_sha, passed=False, blockers=[], full_stats=full_stats_d) is None
    many_blockers = [{"location": f"a.py:{i}", "issue": "x"} for i in range(mod._MAX_STATE_BLOCKERS + 1)]
    assert mod._build_review_state(base_sha=init_sha, head_sha=head_sha, rubric_sha=rubric_sha, passed=False, blockers=many_blockers, full_stats=full_stats_d) is None
    long_blocker = [{"location": "a.py:1", "issue": "x" * (mod._MAX_STATE_STR_LEN + 1)}]
    assert mod._build_review_state(base_sha=init_sha, head_sha=head_sha, rubric_sha=rubric_sha, passed=False, blockers=long_blocker, full_stats=full_stats_d) is None
    valid_state = {
        "v": 1, "base_sha": init_sha, "head_sha": head_sha, "rubric_sha": rubric_sha,
        "verdict": "FAIL", "blockers": [{"location": "apps/demo/app.py:2", "issue": "wrong return"}],
        "files": ["apps/demo/app.py"],
    }
    signed_comment = f"{mod._PR_COMMENT_MARKER}\n{mod._encode_state_comment(valid_state, 'secret-tok')}"
    assert mod._verify_and_parse_state(signed_comment, "secret-tok") == valid_state
    assert mod._verify_and_parse_state(signed_comment.replace("wrong return", "tampered"), "secret-tok") is None
    assert mod._verify_and_parse_state(signed_comment, "wrong-tok") is None
    # Untrusted commenter copying a valid signed comment cannot hijack sticky ID or delta state.
    owner_comment = {"id": 1, "body": signed_comment, "author_association": "OWNER"}
    copied_untrusted = {"id": 999, "body": signed_comment, "author_association": "NONE"}
    assert mod._find_sticky_comment_id([owner_comment, copied_untrusted], "secret-tok") == 1
    assert mod._try_load_delta_review(
        repo_root=repo, base_sha=init_sha, head_sha=delta_head, rubric_sha=rubric_sha,
        existing_comments=[copied_untrusted], github_token="secret-tok",
    ) is None
    # Rejects base_sha / rubric_sha mismatch, same head_sha, and non-ancestor.
    assert mod._try_load_delta_review(
        repo_root=repo, base_sha="0" * 40, head_sha=delta_head, rubric_sha=rubric_sha,
        existing_comments=[owner_comment], github_token="secret-tok",
    ) is None
    assert mod._try_load_delta_review(
        repo_root=repo, base_sha=init_sha, head_sha=delta_head, rubric_sha="bad",
        existing_comments=[owner_comment], github_token="secret-tok",
    ) is None
    assert mod._try_load_delta_review(
        repo_root=repo, base_sha=init_sha, head_sha=head_sha, rubric_sha=rubric_sha,
        existing_comments=[owner_comment], github_token="secret-tok",
    ) is None
    _git("checkout", "-b", "feat/diverged", "main")
    (repo / "apps" / "demo" / "div.py").write_text("D = 1\n", encoding="utf-8")
    _git("add", "apps/demo/div.py")
    _git("commit", "-m", "diverged branch")
    div_head = _git("rev-parse", "HEAD")
    assert mod._try_load_delta_review(
        repo_root=repo, base_sha=init_sha, head_sha=div_head, rubric_sha=rubric_sha,
        existing_comments=[owner_comment], github_token="secret-tok",
    ) is None
    # Happy-path delta review + end-to-end run_review() delta pass.
    _git("checkout", "feat/delta")
    delta_ok = mod._try_load_delta_review(
        repo_root=repo, base_sha=init_sha, head_sha=delta_head, rubric_sha=rubric_sha,
        existing_comments=[owner_comment], github_token="secret-tok",
    )
    assert delta_ok is not None and delta_ok.prior_head_sha == head_sha and len(delta_ok.prior_blockers) == 1
    with patch.object(mod, "_DELTA_MAX_CHURN", 0):
        assert mod._try_load_delta_review(
            repo_root=repo, base_sha=init_sha, head_sha=delta_head, rubric_sha=rubric_sha,
            existing_comments=[owner_comment], github_token="secret-tok",
        ) is None
    posted_bodies: list[dict[str, object]] = []
    def _mock_gh_delta(req: urllib.request.Request, timeout: int = 15):
        if req.get_method() == "GET":
            return io.BytesIO(json.dumps([owner_comment]).encode())
        assert isinstance(req.data, bytes)
        posted_bodies.append(json.loads(req.data.decode("utf-8")))
        return io.BytesIO(b'{"id": 1}')
    with patch.dict("os.environ", {"GITHUB_REVIEW_TOKEN": "secret-tok"}), patch.object(urllib.request, "urlopen", side_effect=_mock_gh_delta), patch.object(mod, "_call_vertex_ai", return_value=good_sub):
        assert _run(pr_number=7) == 0
    assert posted_bodies and "incremental delta" in str(posted_bodies[0]["body"])
    new_state = mod._verify_and_parse_state(str(posted_bodies[0]["body"]), "secret-tok")
    assert new_state is not None and new_state["head_sha"] == delta_head and new_state["verdict"] == "PASS"
    # New high-risk file introduced in delta triggers fallback to full review.
    (repo / "packages" / "x").mkdir(parents=True)
    (repo / "packages" / "x" / "new.py").write_text("X = 1\n", encoding="utf-8")
    _git("add", "packages/x/new.py")
    _git("commit", "-m", "add new high-risk file")
    hr_delta_head = _git("rev-parse", "HEAD")
    assert mod._try_load_delta_review(
        repo_root=repo, base_sha=init_sha, head_sha=hr_delta_head, rubric_sha=rubric_sha,
        existing_comments=[owner_comment], github_token="secret-tok",
    ) is None

    # Fail-closed CLI paths: API error, missing submit_review exhaustion, empty diff.
    cli_args = ["--base-ref", "origin/main", "--pr-sha", "HEAD", "--repo-root", str(repo)]
    with patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": "fake"}), patch.object(mod, "_call_vertex_ai", side_effect=RuntimeError("HTTP 500")):
        assert mod.main(cli_args) == 1
    with patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": "fake"}), patch.object(mod, "_call_vertex_ai", return_value=(_mk_resp([{"text": "ok"}]), "t")):
        assert mod.main([*cli_args, "--max-turns", "2"]) == 1
    _git("checkout", "main")
    assert mod.main(cli_args) == 1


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
    import fnmatch
    import subprocess

    out = subprocess.check_output(["git", "ls-files", "-z"], cwd=str(REPO_ROOT))
    tracked = [p for p in out.decode("utf-8", errors="replace").split("\x00") if p]
    lock_re = re.compile(r"(?:^|/)(?:year=2025|date=2025-\d{2}-\d{2}|lockbox_2025)(?:/|\.|$)", re.IGNORECASE)
    yr_re = re.compile(r"(?:^|[/_-])2025(?:[-_/.]|$)")
    data_exts = (".parquet", ".csv", ".csv.gz", ".tsv", ".tsv.gz", ".jsonl", ".jsonl.gz", ".feather", ".arrow", ".duckdb", ".duckdb.wal")
    secret_suffixes = (".secrets.yaml", ".secrets.yml", ".pem", ".key", ".p12")
    secret_names = {".env", ".npmrc", ".envrc"}
    violations: list[str] = []
    for rel in tracked:
        name = rel.rsplit("/", 1)[-1].lower()
        is_secret = (
            name in secret_names
            or (name.startswith(".env.") and name != ".env.example")
            or name.endswith(secret_suffixes)
            or fnmatch.fnmatch(name, "service-account*.json")
            or fnmatch.fnmatch(name, "*credentials*.json")
        )
        is_lockbox = bool(lock_re.search(rel)) or (rel.lower().endswith(data_exts) and bool(yr_re.search(rel)))
        if is_secret or is_lockbox:
            violations.append(rel)
    assert not violations, f"Tracked secret or 2025 lockbox data files found: {violations}"


def test_massive_api_isolation() -> None:
    forbidden_re = re.compile(r"api\.massive\.com|api\.polygon\.io|files\.massive\.com|MASSIVE_API_KEY|MASSIVE_S3_")
    targets: list[Path] = []
    for app_name in ("refdata", "derived-market-data", "signals", "backtest-engine", "forup-hub"):
        targets.extend(sorted(p for p in (APPS_DIR / app_name / "src").rglob("*.py") if p.is_file()))
    for app_name in ("price-chart", "price-ladder-viewer"):
        hist = APPS_DIR / app_name / "historicalStore.js"
        if hist.is_file():
            targets.append(hist)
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
    writer_re = re.compile(r"\bparquet_copy_options\b|\bFORMAT PARQUET\b")
    missing: list[str] = []
    for app_dir in _app_dirs():
        if not (app_dir / "pyproject.toml").is_file():
            continue
        py_files = sorted((app_dir / "src").rglob("*.py"))
        texts = [p.read_text(encoding="utf-8") for p in py_files]
        if any(writer_re.search(t) for t in texts) and not any("validate_parquet_schema(" in t for t in texts):
            missing.append(app_dir.name)
    assert not missing, f"Python apps writing Parquet without validate_parquet_schema(): {missing}"
