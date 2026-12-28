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
    assert not violations, (
        f"Unguarded 2025 literal found in lockbox-protected apps: {violations}"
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
    for item in entries:
        assert isinstance(item, dict)
        name = str(item.get("name") or "").strip()
        url = str(item.get("url") or "").strip()
        desc = str(item.get("description") or "").strip()
        assert name and desc and url.startswith("https://"), f"Invalid apps.json entry: {item}"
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
    import importlib.util
    import json
    import subprocess
    from unittest.mock import patch

    # Client-side Antigravity hooks must remain removed (enforcement is server-side).
    assert not (REPO_ROOT / ".agents" / "hooks.json").exists(), (
        "Legacy client-side .agents/hooks.json must be removed"
    )
    assert not (REPO_ROOT / "checks" / "pre_push_guard.py").exists(), (
        "Legacy checks/pre_push_guard.py must be removed"
    )

    cb_path = REPO_ROOT / "cloudbuild.code-review.yaml"
    script_path = REPO_ROOT / "checks" / "ci_code_review.py"
    assert cb_path.is_file(), "Missing cloudbuild.code-review.yaml"
    assert script_path.is_file(), "Missing checks/ci_code_review.py"
    cb_text = cb_path.read_text(encoding="utf-8")
    assert "checks/ci_code_review.py" in cb_text
    assert "forup-code-reviewer" in cb_text

    spec = importlib.util.spec_from_file_location("ci_code_review", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # Build an isolated temporary git repository matching required layout.
    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("TOP_SECRET\n", encoding="utf-8")

    def _git(*args: str) -> None:
        subprocess.run(["git", *args], cwd=str(repo), check=True, capture_output=True)

    _git("init", "-b", "main")
    _git("config", "user.email", "test@example.com")
    _git("config", "user.name", "Test")
    (repo / ".agents" / "skills" / "code-review").mkdir(parents=True)
    (repo / ".agents" / "skills" / "code-review" / "SKILL.md").write_text(
        "# Test Rubric\nCheck correctness.\n", encoding="utf-8"
    )
    (repo / "AGENTS.md").write_text("# Agents\n", encoding="utf-8")
    (repo / "apps" / "demo").mkdir(parents=True)
    demo_file = repo / "apps" / "demo" / "app.py"
    demo_file.write_text("def add(a: int, b: int) -> int:\n    return a + b\n", encoding="utf-8")
    (repo / "apps" / "demo" / "AGENTS.md").write_text("# Demo rules\n", encoding="utf-8")
    (repo / "apps" / "demo" / "escape.txt").symlink_to(outside)
    lockbox_dir = repo / "data" / "year=2025" / "month=01"
    lockbox_dir.mkdir(parents=True)
    (lockbox_dir / "data.parquet").write_bytes(b"PAR1")
    _git("add", ".")
    _git("commit", "-m", "initial")
    _git("update-ref", "refs/remotes/origin/main", "HEAD")

    # Tool confinement: read_file blocks traversal, symlinks, .git/, and 2025 lockbox data.
    assert "error" in mod._tool_read_file(repo, {"path": "../secret.txt"})
    assert "error" in mod._tool_read_file(repo, {"path": "apps/demo/escape.txt"})
    assert "error" in mod._tool_read_file(repo, {"path": ".git/config"})
    assert "error" in mod._tool_read_file(repo, {"path": "data/year=2025/month=01/data.parquet"})
    assert "error" in mod._tool_read_file(repo, {"path": "data/2025.parquet"})
    assert "error" in mod._tool_read_file(repo, {"path": "data/trades_2025.parquet"})
    assert "error" in mod._tool_read_file(repo, {"path": "experiments/_ledger/lockbox_2025/run-1.json"})
    assert "error" in mod._tool_read_file(repo, {"path": "data/2025-01-02.csv.gz"})
    assert "error" in mod._tool_read_file(repo, {"path": "data/date=2025-01-02.csv.gz"})
    assert "error" in mod._tool_read_file(repo, {"path": "data/2025.duckdb"})

    # Secret/env files matching .gitignore/.gcloudignore are blocked; .env.example is allowed.
    (repo / ".env").write_text("SECRET=1\n", encoding="utf-8")
    (repo / "apps" / "demo" / ".env.local").write_text("SECRET=2\n", encoding="utf-8")
    (repo / "apps" / "demo" / "deploy.secrets.yaml").write_text("key: val\n", encoding="utf-8")
    (repo / "apps" / "demo" / ".env.example").write_text("FOO=bar\n", encoding="utf-8")
    assert "error" in mod._tool_read_file(repo, {"path": ".env"})
    assert "error" in mod._tool_read_file(repo, {"path": "apps/demo/.env.local"})
    assert "error" in mod._tool_read_file(repo, {"path": "apps/demo/deploy.secrets.yaml"})
    env_example = mod._tool_read_file(repo, {"path": "apps/demo/.env.example"})
    assert "1: FOO=bar" in env_example["content"]

    read_ok = mod._tool_read_file(repo, {"path": "apps/demo/app.py", "start_line": 1, "end_line": 2})
    assert "1: def add" in read_ok["content"]
    assert read_ok["total_lines"] == 2

    # read_file handles start_line > 200 with omitted/None end_line and explicit None start_line.
    long_file = repo / "apps" / "demo" / "long.py"
    long_file.write_text("".join(f"v{i} = {i}\n" for i in range(1, 261)), encoding="utf-8")
    read_tail = mod._tool_read_file(repo, {"path": "apps/demo/long.py", "start_line": 250})
    assert "250: v250 = 250" in read_tail["content"]
    assert read_tail["end_line"] == 260
    read_none = mod._tool_read_file(
        repo, {"path": "apps/demo/long.py", "start_line": None, "end_line": None}
    )
    assert read_none["start_line"] == 1
    assert read_none["end_line"] == 200
    assert "error" in mod._tool_read_file(repo, {"path": "apps/demo/app.py", "start_line": True})
    assert "error" in mod._tool_read_file(repo, {"path": "apps/demo/app.py", "end_line": False})

    # search_repo & list_files work inside repo (including extended regex) and reject escapes.
    search_ok = mod._tool_search_repo(repo, {"pattern": "def add"})
    assert search_ok["match_count"] == 1
    search_none = mod._tool_search_repo(repo, {"pattern": "def add", "path_glob": None})
    assert search_none["match_count"] == 1
    search_empty = mod._tool_search_repo(repo, {"pattern": "zzz_no_such_symbol_zzz"})
    assert search_empty == {"match_count": 0, "truncated": False, "output": ""}
    search_alt = mod._tool_search_repo(repo, {"pattern": "def add|nonexistent_symbol"})
    assert search_alt["match_count"] == 1
    with patch.object(
        subprocess,
        "run",
        side_effect=subprocess.TimeoutExpired(cmd=["git", "grep"], timeout=20),
    ):
        timeout_res = mod._tool_search_repo(repo, {"pattern": "def add"})
    assert "error" in timeout_res
    assert "error" in mod._tool_search_repo(repo, {"pattern": "x", "path_glob": "../secret.txt"})
    assert "error" in mod._tool_search_repo(repo, {"pattern": "x", "path_glob": ".git/config"})
    assert "error" in mod._tool_search_repo(repo, {"pattern": "x", "path_glob": ":(top)apps"})
    list_ok = mod._tool_list_files(repo, {"directory": "apps/demo"})
    assert "apps/demo/app.py" in list_ok["files"]
    list_none = mod._tool_list_files(repo, {"directory": None})
    assert "apps/demo/app.py" in list_none["files"]
    assert "error" in mod._tool_list_files(repo, {"directory": ".."})

    # Make a change so merge-base diff is non-empty.
    _git("checkout", "-b", "feat/change")
    demo_file.write_text("def add(a: int, b: int) -> int:\n    return a + b + 0\n", encoding="utf-8")
    _git("add", "apps/demo/app.py")
    _git("commit", "-m", "noop change")

    # Multi-turn mocked Vertex AI loop: verifies thoughtSignature & call id preservation.
    captured_payloads: list[dict[str, object]] = []
    turn_responses = [
        {
            "candidates": [
                {
                    "content": {
                        "role": "model",
                        "parts": [
                            {
                                "functionCall": {
                                    "id": "call_123",
                                    "name": "read_file",
                                    "args": {"path": "apps/demo/app.py"},
                                },
                                "thoughtSignature": "sig_abc_preserve_me",
                            }
                        ],
                    }
                }
            ]
        },
        {
            "candidates": [
                {
                    "content": {
                        "role": "model",
                        "parts": [
                            {
                                "functionCall": {
                                    "id": "call_456",
                                    "name": "submit_review",
                                    "args": {
                                        "verdict": "PASS",
                                        "coverage_summary": "Inspected apps/demo/app.py.",
                                        "findings": [
                                            {
                                                "severity": "Cleanup",
                                                "lens": "Correctness",
                                                "location": "apps/demo/app.py:2",
                                                "issue": "Redundant + 0.",
                                                "fix": "Simplify to return a + b.",
                                            }
                                        ],
                                    },
                                }
                            }
                        ],
                    }
                }
            ]
        },
    ]

    def _fake_call(**kwargs: object) -> object:
        payload = kwargs["payload"]
        assert isinstance(payload, dict)
        captured_payloads.append(json.loads(json.dumps(payload)))
        return turn_responses[len(captured_payloads) - 1]

    with patch.object(mod, "_call_vertex_ai", side_effect=_fake_call):
        rc = mod.run_review(
            repo_root=repo,
            base_ref="origin/main",
            head_ref="HEAD",
            project="blankbits",
            location="global",
            model="gemini-4-neon",
            max_turns=5,
            token="fake-token",
        )
    assert rc == 0
    assert len(captured_payloads) == 2
    turn2_contents = captured_payloads[1]["contents"]
    assert isinstance(turn2_contents, list)
    model_part = turn2_contents[1]["parts"][0]
    assert model_part["thoughtSignature"] == "sig_abc_preserve_me"
    fn_resp = turn2_contents[2]["parts"][0]["functionResponse"]
    assert fn_resp["id"] == "call_123"
    assert fn_resp["name"] == "read_file"

    # Deterministic override: verdict='PASS' with a Warning MUST exit 1.
    warn_response = {
        "candidates": [
            {
                "content": {
                    "role": "model",
                    "parts": [
                        {
                            "functionCall": {
                                "name": "submit_review",
                                "args": {
                                    "verdict": "PASS",
                                    "coverage_summary": "Checked demo.",
                                    "findings": [
                                        {
                                            "severity": "Warning",
                                            "lens": "DRY",
                                            "location": "apps/demo/app.py:2",
                                            "issue": "Warn issue.",
                                            "fix": "Fix warning.",
                                        }
                                    ],
                                },
                            }
                        }
                    ],
                }
            }
        ]
    }
    with patch.object(mod, "_call_vertex_ai", return_value=warn_response):
        rc_warn = mod.run_review(
            repo_root=repo,
            base_ref="origin/main",
            head_ref="HEAD",
            project="blankbits",
            location="global",
            model="gemini-4-neon",
            max_turns=5,
            token="fake-token",
        )
    assert rc_warn == 1

    # Explicit FAIL verdict with Blocker exits 1.
    fail_response = {
        "candidates": [
            {
                "content": {
                    "role": "model",
                    "parts": [
                        {
                            "functionCall": {
                                "name": "submit_review",
                                "args": {
                                    "verdict": "FAIL",
                                    "coverage_summary": "Checked demo.",
                                    "findings": [
                                        {
                                            "severity": "Blocker",
                                            "lens": "Security",
                                            "location": "apps/demo/app.py:1",
                                            "issue": "Blocker issue.",
                                            "fix": "Fix blocker.",
                                        }
                                    ],
                                },
                            }
                        }
                    ],
                }
            }
        ]
    }
    with patch.object(mod, "_call_vertex_ai", return_value=fail_response):
        rc_fail = mod.run_review(
            repo_root=repo,
            base_ref="origin/main",
            head_ref="HEAD",
            project="blankbits",
            location="global",
            model="gemini-4-neon",
            max_turns=5,
            token="fake-token",
        )
    assert rc_fail == 1

    # Fail-closed: empty diff, API HTTP error, and missing submit_review all fail.
    _git("checkout", "main")
    assert (
        mod.main(
            [
                "--base-ref",
                "origin/main",
                "--pr-sha",
                "HEAD",
                "--repo-root",
                str(repo),
            ]
        )
        == 1
    )

    _git("checkout", "feat/change")
    with (
        patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": "fake"}),
        patch.object(mod, "_call_vertex_ai", side_effect=RuntimeError("HTTP 500")) as mock_call,
    ):
        assert (
            mod.main(
                [
                    "--base-ref",
                    "origin/main",
                    "--pr-sha",
                    "HEAD",
                    "--repo-root",
                    str(repo),
                ]
            )
            == 1
        )
        mock_call.assert_called_once()

    no_tool_response = {
        "candidates": [{"content": {"role": "model", "parts": [{"text": "Looks good!"}]}}]
    }
    with (
        patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": "fake"}),
        patch.object(mod, "_call_vertex_ai", return_value=no_tool_response),
    ):
        assert (
            mod.main(
                [
                    "--base-ref",
                    "origin/main",
                    "--pr-sha",
                    "HEAD",
                    "--repo-root",
                    str(repo),
                    "--max-turns",
                    "2",
                ]
            )
            == 1
        )

    # _load_review_context redacts secret/env & 2025 lockbox diffs (mixed & all-redacted).
    _git("checkout", "-b", "feat/secret-leak", "main")
    secret_env = repo / "apps" / "demo" / ".env.local"
    secret_env.write_text("TOP_SECRET_API_KEY=do_not_send_to_llm\n", encoding="utf-8")
    lockbox_csv = repo / "data" / "year=2025" / "month=01" / "trades.csv"
    lockbox_csv.parent.mkdir(parents=True, exist_ok=True)
    lockbox_csv.write_text("px\n99999.01\n", encoding="utf-8")
    _git("add", "-f", "apps/demo/.env.local", "data/year=2025/month=01/trades.csv")
    _git("commit", "-m", "accidental secret and lockbox")
    _, _, all_redacted_prompt = mod._load_review_context(repo, "origin/main", "HEAD")
    assert "apps/demo/.env.local" in all_redacted_prompt
    assert "data/year=2025/month=01/trades.csv" in all_redacted_prompt
    assert "do_not_send_to_llm" not in all_redacted_prompt
    assert "99999.01" not in all_redacted_prompt
    assert "All changed file diffs redacted" in all_redacted_prompt

    demo_file.write_text("def add(a: int, b: int) -> int:\n    return a + b + 1\n", encoding="utf-8")
    _git("add", "apps/demo/app.py")
    _git("commit", "-m", "mixed normal and redacted")
    _, _, mixed_prompt = mod._load_review_context(repo, "origin/main", "HEAD")
    assert "apps/demo/.env.local" in mixed_prompt
    assert "data/year=2025/month=01/trades.csv" in mixed_prompt
    assert "do_not_send_to_llm" not in mixed_prompt
    assert "99999.01" not in mixed_prompt
    assert "DIFF REDACTED" in mixed_prompt
    assert "return a + b + 1" in mixed_prompt

    # Non-ASCII and colon-containing tracked paths must stay unquoted and properly filtered.
    cafe_dir = repo / "apps" / "café"
    cafe_dir.mkdir(parents=True, exist_ok=True)
    (cafe_dir / ".env").write_text("NON_ASCII_SECRET=1\n", encoding="utf-8")
    (cafe_dir / "trades_2025.csv").write_text("NON_ASCII_LOCKBOX=1\n", encoding="utf-8")
    (cafe_dir / "notes.py").write_text("NON_ASCII_OK = 1\n", encoding="utf-8")
    colon_dir = repo / "apps" / "a:b"
    colon_dir.mkdir(parents=True, exist_ok=True)
    (colon_dir / ".env").write_text("COLON_SECRET=1\n", encoding="utf-8")
    _git(
        "add",
        "-f",
        "apps/café/.env",
        "apps/café/trades_2025.csv",
        "apps/café/notes.py",
        "apps/a:b/.env",
    )
    _git("commit", "-m", "non-ascii and colon path tests")

    listed = mod._tool_list_files(repo, {"directory": "apps"})["files"]
    assert "apps/café/notes.py" in listed
    assert "apps/café/.env" not in listed
    assert "apps/café/trades_2025.csv" not in listed
    assert "apps/a:b/.env" not in listed

    ok_search = mod._tool_search_repo(repo, {"pattern": "NON_ASCII_OK"})
    assert ok_search["match_count"] == 1
    assert ok_search["output"].startswith("apps/café/notes.py:1:")
    assert mod._tool_search_repo(repo, {"pattern": "NON_ASCII_SECRET"})["match_count"] == 0
    assert mod._tool_search_repo(repo, {"pattern": "NON_ASCII_LOCKBOX"})["match_count"] == 0
    assert mod._tool_search_repo(repo, {"pattern": "COLON_SECRET"})["match_count"] == 0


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
