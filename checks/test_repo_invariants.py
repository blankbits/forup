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


def test_pre_push_guard_script(tmp_path: Path) -> None:
    import importlib.util
    import json
    import subprocess
    import sys

    hooks_path = REPO_ROOT / ".agents" / "hooks.json"
    assert hooks_path.is_file(), "Missing .agents/hooks.json"
    hooks = json.loads(hooks_path.read_text(encoding="utf-8"))
    guard_cfg = hooks["pre-push-invariants"]["PreToolUse"][0]["hooks"][0]
    cmd_parts = str(guard_cfg["command"]).split()
    script_path = (hooks_path.parent / cmd_parts[-1]).resolve()
    assert script_path.is_file(), f"Hook script missing: {script_path}"

    post_groups = hooks["pre-push-invariants"]["PostToolUse"]
    assert post_groups[0]["matcher"] == "invoke_subagent"
    post_cmd = str(post_groups[0]["hooks"][0]["command"]).split()
    assert (hooks_path.parent / post_cmd[-1]).resolve() == script_path

    payload = json.dumps(
        {"toolCall": {"name": "run_command", "args": {"CommandLine": "git status"}}}
    )
    proc = subprocess.run(
        [sys.executable, str(script_path)],
        input=payload,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert json.loads(proc.stdout) == {"decision": "allow"}

    # PostToolUse must output `{}` strictly (and ignore non-review subagents).
    non_review_post = json.dumps(
        {
            "hookEventName": "PostToolUse",
            "conversationId": "conv-a",
            "toolCall": {
                "name": "invoke_subagent",
                "args": {
                    "Subagents": [
                        {"TypeName": "browser", "Role": "Web Helper", "Prompt": "Open page"}
                    ]
                },
            },
        }
    )
    proc_post = subprocess.run(
        [sys.executable, str(script_path)],
        input=non_review_post,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert json.loads(proc_post.stdout) == {}

    spec = importlib.util.spec_from_file_location("pre_push_guard", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # Verify shlex parser avoids commit-message false positives and catches /usr/bin/git push.
    assert mod._is_git_push_command("git status") is False
    assert mod._is_git_push_command('git commit -m "fix git push guard"') is False
    assert mod._is_git_push_command("git push origin main") is True
    assert mod._is_git_push_command("/usr/bin/git -C /repo push origin main") is True
    assert mod._is_git_push_command("FOO=1 git status && /usr/bin/git push") is True
    assert mod._find_git_push("git -C /wt --work-tree=/alt --git-dir=/gd push origin main") == (
        True,
        ["/wt"],
        "/alt",
        "/gd",
    )

    # Verify review subagent classifier (research only; tight prompt/role matching).
    assert (
        mod._is_review_subagent_call(
            {
                "name": "invoke_subagent",
                "args": {
                    "Subagents": [
                        {
                            "TypeName": "research",
                            "Role": "Python Code Reviewer",
                            "Prompt": "Inspect diff",
                        }
                    ]
                },
            }
        )
        is True
    )
    assert (
        mod._is_review_subagent_call(
            {
                "name": "invoke_subagent",
                "args": {
                    "Subagents": [
                        {
                            "TypeName": "research",
                            "Role": "Diff Helper",
                            "Prompt": "Follow .agents/skills/code-review/SKILL.md on HEAD",
                        }
                    ]
                },
            }
        )
        is True
    )
    assert (
        mod._is_review_subagent_call(
            {
                "name": "invoke_subagent",
                "args": {
                    "Subagents": [
                        {
                            "TypeName": "self",
                            "Role": "Code Reviewer",
                            "Prompt": "Follow .agents/skills/code-review/SKILL.md",
                        }
                    ]
                },
            }
        )
        is False
    )
    assert (
        mod._is_review_subagent_call(
            {
                "name": "invoke_subagent",
                "args": {
                    "Subagents": [
                        {
                            "TypeName": "research",
                            "Role": "Docs Finder",
                            "Prompt": "Find references to audit trail and literature review docs",
                        }
                    ]
                },
            }
        )
        is False
    )
    assert (
        mod._is_review_subagent_call(
            {
                "name": "invoke_subagent",
                "args": {
                    "Subagents": [
                        {
                            "TypeName": "browser",
                            "Role": "UI Review",
                            "Prompt": "Review visual layout",
                        }
                    ]
                },
            }
        )
        is False
    )

    # Verify protected path matching covers .agents/, packages/, checks/, and cloudbuild*.yaml.
    assert mod._is_protected_path(".agents/hooks.json") is True
    assert mod._is_protected_path("./.agents/skills/code-review/SKILL.md") is True
    assert mod._is_protected_path("packages/forup-lake/pyproject.toml") is True
    assert mod._is_protected_path("checks/pre_push_guard.py") is True
    assert mod._is_protected_path("apps/demo/Dockerfile") is True
    assert mod._is_protected_path("apps/demo/cloudbuild.deploy.yaml") is True
    assert mod._is_protected_path("cloudbuild.cd-python.yaml") is True
    assert mod._is_protected_path("apps/demo/app.py") is False

    # Verify review gate behavior in an isolated temporary git repository.
    repo = tmp_path / "repo"
    repo.mkdir()

    def _git(*args: str, cwd: Path | None = None) -> None:
        subprocess.run(["git", *args], cwd=str(cwd or repo), check=True, capture_output=True)

    _git("init", "-b", "main")
    _git("config", "user.email", "test@example.com")
    _git("config", "user.name", "Test")
    (repo / "apps" / "demo").mkdir(parents=True)
    demo_file = repo / "apps" / "demo" / "app.py"
    demo_file.write_text("x = 1\n", encoding="utf-8")
    (repo / "packages").mkdir(parents=True)
    pkg_file = repo / "packages" / "helper.py"
    pkg_file.write_text("def f():\n    return 1\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "initial")
    _git("update-ref", "refs/remotes/origin/main", "HEAD")

    # Trivial commit (<= 20 lines, <= 2 non-protected files) passes without stamp.
    demo_file.write_text("x = 2\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "trivial edit")
    assert mod._check_code_review_gate(repo, "conv-1") is None

    # Protected path (.agents/hooks.json) requires review even for a 1-line edit.
    (repo / ".agents").mkdir(parents=True)
    (repo / ".agents" / "hooks.json").write_text("{}\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "add hooks config")
    assert mod._check_code_review_gate(repo, "conv-1") is not None

    # Protected path (Dockerfile) requires review even for a 1-line edit.
    _git("update-ref", "refs/remotes/origin/main", "HEAD")
    dockerfile = repo / "apps" / "demo" / "Dockerfile"
    dockerfile.write_text("FROM python:3.12-slim\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "add dockerfile")
    assert mod._check_code_review_gate(repo, "conv-1") is not None

    # Protected path (cloudbuild.deploy.yaml) requires review even for a 1-line edit.
    _git("update-ref", "refs/remotes/origin/main", "HEAD")
    deploy_yaml = repo / "apps" / "demo" / "cloudbuild.deploy.yaml"
    deploy_yaml.write_text("steps: []\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "add deploy yaml")
    assert mod._check_code_review_gate(repo, "conv-1") is not None

    # Renaming out of a protected directory must NOT bypass review via rename detection.
    _git("update-ref", "refs/remotes/origin/main", "HEAD")
    _git("mv", "packages/helper.py", "apps/demo/helper.py")
    _git("commit", "-m", "move helper out of packages")
    assert mod._check_code_review_gate(repo, "conv-1") is not None

    # Non-trivial diff (> 20 lines) requires review stamp.
    _git("update-ref", "refs/remotes/origin/main", "HEAD")
    demo_file.write_text("".join(f"line_{i} = {i}\n" for i in range(25)), encoding="utf-8")
    assert mod._check_code_review_gate(repo, "conv-1") is None  # not committed yet
    mod._write_review_stamp(repo, "conv-1")
    _git("add", ".")
    _git("commit", "-m", "large change")
    # Stamp recorded before commit stays valid after committing the exact same contents.
    assert mod._check_code_review_gate(repo, "conv-1") is None
    # Stamp from a different conversation or missing conversationId is rejected.
    conv_err = mod._check_code_review_gate(repo, "conv-2")
    assert conv_err is not None and "conversation" in conv_err
    empty_conv_err = mod._check_code_review_gate(repo, "")
    assert empty_conv_err is not None and "conversation" in empty_conv_err
    # Stamp with empty conversationId is rejected even if caller passes one.
    stamp_file = mod._stamp_path(repo)
    assert stamp_file is not None
    stamp_data = json.loads(stamp_file.read_text(encoding="utf-8"))
    stamp_data["conversationId"] = ""
    stamp_file.write_text(json.dumps(stamp_data), encoding="utf-8")
    assert mod._check_code_review_gate(repo, "conv-1") is not None
    # Restore valid stamp for conv-1.
    mod._write_review_stamp(repo, "conv-1")
    assert mod._check_code_review_gate(repo, "conv-1") is None

    # PostToolUse subprocess stamps on valid review call and ignores error payloads.
    non_ascii_file = repo / "apps" / "demo" / "café.py"
    non_ascii_file.write_text("v = 1\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "add non-ascii file")
    stale_err = mod._check_code_review_gate(repo, "conv-1")
    assert stale_err is not None and "stale" in stale_err

    review_post = json.dumps(
        {
            "hookEventName": "PostToolUse",
            "cwd": str(repo),
            "conversationId": "conv-1",
            "error": "subagent failed",
            "toolCall": {
                "name": "invoke_subagent",
                "args": {
                    "Subagents": [
                        {
                            "TypeName": "research",
                            "Role": "Code Reviewer",
                            "Prompt": "Review current diff",
                        }
                    ]
                },
            },
        }
    )
    proc_err_post = subprocess.run(
        [sys.executable, str(script_path)],
        input=review_post,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert json.loads(proc_err_post.stdout) == {}
    # Error payload must NOT update the stamp.
    assert mod._check_code_review_gate(repo, "conv-1") is not None

    ok_post_payload = json.loads(review_post)
    ok_post_payload.pop("error")
    proc_ok_post = subprocess.run(
        [sys.executable, str(script_path)],
        input=json.dumps(ok_post_payload),
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert json.loads(proc_ok_post.stdout) == {}
    assert mod._check_code_review_gate(repo, "conv-1") is None

    # Editing a non-ASCII filename after stamping invalidates the fingerprint.
    non_ascii_file.write_text("v = 2\n", encoding="utf-8")
    _git("add", ".")
    _git("commit", "-m", "update non-ascii file")
    stale_non_ascii = mod._check_code_review_gate(repo, "conv-1")
    assert stale_non_ascii is not None and "stale" in stale_non_ascii

    # PreToolUse subprocess denies an unreviewed push targeting repo via `git -C`.
    deny_payload = json.dumps(
        {
            "hookEventName": "PreToolUse",
            "cwd": str(tmp_path),
            "conversationId": "conv-1",
            "toolCall": {
                "name": "run_command",
                "args": {
                    "Cwd": str(tmp_path),
                    "CommandLine": f"git -C {repo} push origin main",
                },
            },
        }
    )
    proc_deny = subprocess.run(
        [sys.executable, str(script_path)],
        input=deny_payload,
        capture_output=True,
        text=True,
        check=True,
        timeout=20,
    )
    deny_out = json.loads(proc_deny.stdout)
    assert deny_out["decision"] == "deny"
    assert "code-review stamp is stale" in deny_out["reason"].lower()

    # Worktree resolution via `git -C <worktree>` and `--git-dir` points to the right repo.
    wt = tmp_path / "wt"
    _git("worktree", "add", "-b", "wt-branch", str(wt))
    wt_root = mod._resolve_repo_root(
        {"cwd": str(tmp_path)},
        {"Cwd": str(tmp_path)},
        git_c_dirs=[str(wt)],
    )
    assert wt_root == wt.resolve()

    repo_gd_root = mod._resolve_repo_root(
        {"cwd": str(tmp_path)},
        {"Cwd": str(tmp_path)},
        git_dir=str(repo / ".git"),
    )
    assert repo_gd_root == repo.resolve()

    wt_git_dir = mod._resolve_git_dir(wt)
    assert wt_git_dir is not None
    wt_gd_root = mod._resolve_repo_root(
        {"cwd": str(tmp_path)},
        {"Cwd": str(tmp_path)},
        git_dir=str(wt_git_dir),
    )
    assert wt_gd_root == wt.resolve()

    # Relative `gitdir` entry (Git 2.48+ relative worktrees) resolves against `gd_path`.
    rel_gd = tmp_path / "rel_meta"
    rel_gd.mkdir()
    rel_wt = tmp_path / "rel_wt"
    rel_wt.mkdir()
    (rel_gd / "gitdir").write_text("../rel_wt/.git\n", encoding="utf-8")
    rel_gd_root = mod._resolve_repo_root(
        {"cwd": str(tmp_path)},
        {"Cwd": str(tmp_path)},
        git_dir=str(rel_gd),
    )
    assert rel_gd_root == rel_wt.resolve()

    # Combined --work-tree + --git-dir and custom-named --git-dir do not fall back to forup.
    plain_wt = tmp_path / "plain_wt"
    plain_wt.mkdir()
    assert (
        mod._resolve_repo_root(
            {"cwd": str(tmp_path)},
            {"Cwd": str(tmp_path)},
            work_tree=str(plain_wt),
            git_dir=str(tmp_path / "bare.git"),
        )
        == plain_wt.resolve()
    )
    custom_gd = tmp_path / "bare.git"
    custom_gd.mkdir()
    assert (
        mod._resolve_repo_root(
            {"cwd": str(tmp_path)},
            {"Cwd": str(tmp_path)},
            git_dir=str(custom_gd),
        )
        != REPO_ROOT
    )

    # PostToolUse with empty conversationId must NOT clobber an existing valid stamp.
    mod._write_review_stamp(repo, "conv-1")
    assert mod._check_code_review_gate(repo, "conv-1") is None
    empty_conv_post = json.loads(review_post)
    empty_conv_post.pop("error")
    empty_conv_post["conversationId"] = ""
    proc_empty_conv = subprocess.run(
        [sys.executable, str(script_path)],
        input=json.dumps(empty_conv_post),
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert json.loads(proc_empty_conv.stdout) == {}
    assert mod._check_code_review_gate(repo, "conv-1") is None

    # Working-tree vs HEAD mismatch: modifying a tracked file without committing blocks push
    # even if a review stamp matches the dirty working tree.
    saved_demo = demo_file.read_text(encoding="utf-8")
    demo_file.write_text(saved_demo + "uncommitted = 1\n", encoding="utf-8")
    mod._write_review_stamp(repo, "conv-1")
    dirty_err = mod._check_code_review_gate(repo, "conv-1")
    assert dirty_err is not None and "uncommitted tracked changes" in dirty_err.lower()
    demo_file.write_text(saved_demo, encoding="utf-8")
    mod._write_review_stamp(repo, "conv-1")
    assert mod._check_code_review_gate(repo, "conv-1") is None

    # Corrupted non-UTF-8 stamp file fails closed without raising UnicodeDecodeError.
    assert stamp_file is not None
    saved_stamp = stamp_file.read_bytes()
    stamp_file.write_bytes(b"\xff\xfe\x00not-utf8")
    corrupt_err = mod._check_code_review_gate(repo, "conv-1")
    assert corrupt_err is not None and "code review required" in corrupt_err.lower()
    stamp_file.write_bytes(saved_stamp)

    # Fail closed on git errors in rev-list / diff / ls-files / numstat / diff HEAD and OSError.
    from unittest.mock import patch

    import pytest

    orig_git_output = mod._git_output
    with patch.object(
        mod,
        "_git_output",
        side_effect=lambda r, a, **kw: (
            None if a[:2] == ["rev-list", "--count"] else orig_git_output(r, a, **kw)
        ),
    ):
        rev_err = mod._check_code_review_gate(repo, "conv-1")
        assert rev_err is not None and "rev-list" in rev_err

    with patch.object(
        mod,
        "_git_output",
        side_effect=lambda r, a, **kw: (
            None if a[:2] == ["diff", "--name-only"] else orig_git_output(r, a, **kw)
        ),
    ):
        assert mod._compute_diff_fingerprint(repo) is None

    with patch.object(
        mod,
        "_git_output",
        side_effect=lambda r, a, **kw: (
            None if a[:1] == ["ls-files"] else orig_git_output(r, a, **kw)
        ),
    ):
        assert mod._compute_diff_fingerprint(repo) is None
        ls_err = mod._check_code_review_gate(repo, "conv-1")
        assert ls_err is not None and "fingerprint" in ls_err.lower()

    with patch.object(
        mod,
        "_git_output",
        side_effect=lambda r, a, **kw: (
            None if a[:2] == ["diff", "--numstat"] else orig_git_output(r, a, **kw)
        ),
    ):
        assert mod._is_trivial_push(repo, mod._resolve_base_ref(repo)) is False

    with patch.object(
        mod,
        "_git_output",
        side_effect=lambda r, a, **kw: (
            None if a == ["diff", "--name-only", "-z", "HEAD"] else orig_git_output(r, a, **kw)
        ),
    ):
        head_err = mod._check_code_review_gate(repo, "conv-1")
        assert head_err is not None and "head" in head_err.lower()

    orig_open = Path.open

    def _fail_on_demo(self: Path, *args: object, **kwargs: object) -> object:
        if self.resolve() == demo_file.resolve() and args and args[0] == "rb":
            raise OSError("boom")
        return orig_open(self, *args, **kwargs)  # type: ignore[arg-type]

    with patch.object(Path, "open", _fail_on_demo):
        assert mod._compute_diff_fingerprint(repo) is None

    # Atomic stamp write cleans up temp files if Path.replace raises.
    with (
        patch.object(Path, "replace", side_effect=OSError("replace failed")),
        pytest.raises(OSError, match="replace failed"),
    ):
        mod._write_review_stamp(repo, "conv-1")
    assert list(stamp_file.parent.glob(".forup_stamp_*.tmp")) == []

    # _git_output catches UnicodeDecodeError and returns None cleanly.
    with patch.object(
        subprocess,
        "run",
        side_effect=UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad byte"),
    ):
        assert mod._git_output(repo, ["status"]) is None

    # Verify hooks timeout was bumped so sequential checks do not time out prematurely.
    assert guard_cfg["timeout"] >= 60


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
