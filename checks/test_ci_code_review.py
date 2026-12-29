"""Unit and contract tests for checks/ci_code_review.py and checks/review_policy.json."""

from __future__ import annotations

import ast
import dataclasses
import importlib.util
import io
import json
import subprocess
import sys
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

import pytest

from checks.review.agent import (
    evaluate_verdict,
    execute_read_batch,
    execute_tool_call,
    run_review,
    select_delta_tier,
    select_review_tier,
    validate_submission,
)
from checks.review.context import (
    CATALOG_PATH,
    build_system_instruction,
    load_review_context,
    prepack_changed_files,
)
from checks.review.git_tools import (
    DiffStatSummary,
    collect_diff_stats,
    tool_list_files,
    tool_read_file,
    tool_search_repo,
)
from checks.review.github import (
    INLINE_REVIEW_MARKER,
    MAX_STATE_BLOCKERS,
    MAX_STATE_STR_LEN,
    PR_COMMENT_MARKER,
    build_review_state,
    encode_state_comment,
    extract_diff_hunk_lines,
    find_sticky_comment_id,
    post_inline_pr_review,
    try_load_delta_review,
    upsert_github_pr_comment,
    verify_and_parse_state,
)
from checks.review.policy import (
    DEFAULT_POLICY,
    compute_rubric_sha,
    glob_to_regex,
    is_secret_path,
    load_review_policy,
)
from checks.review.render import estimate_cost_usd, format_report, log_event
from checks.review.vertex import (
    MAX_API_RETRIES,
    RetryableSSEError,
    call_vertex_ai,
    parse_sse_response,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_mod() -> ModuleType:
    script_path = REPO_ROOT / "checks" / "ci_code_review.py"
    spec = importlib.util.spec_from_file_location("ci_code_review", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.modules.pop(spec.name, None)
    return mod


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=str(repo), check=True, capture_output=True, text=True
    ).stdout.strip()


def _mk_resp(parts: list[dict[str, object]]) -> dict[str, object]:
    return {"candidates": [{"content": {"role": "model", "parts": parts}}]}


def _init_repo(tmp_path: Path) -> tuple[Path, str]:
    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("TOP_SECRET\n", encoding="utf-8")
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / ".agents" / "skills" / "code-review").mkdir(parents=True)
    (repo / ".agents" / "skills" / "code-review" / "RUBRIC.md").write_text(
        "# Trusted Rubric\nTRUSTED_RUBRIC_MARKER\n", encoding="utf-8"
    )
    (repo / "AGENTS.md").write_text("# Trusted Agents\nTRUSTED_AGENTS_MARKER\n", encoding="utf-8")
    (repo / "apps" / "demo").mkdir(parents=True)
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b\n", encoding="utf-8")
    (repo / "apps" / "demo" / "long.py").write_text("".join(f"v{i} = {i}\n" for i in range(1, 451)), encoding="utf-8")
    (repo / "apps" / "demo" / "AGENTS.md").write_text("# Demo rules\n", encoding="utf-8")
    (repo / "packages" / "core").mkdir(parents=True)
    (repo / "packages" / "core" / "AGENTS.md").write_text("# Core pkg rules\n", encoding="utf-8")
    (repo / "packages" / "core" / "util.py").write_text("U = 1\n", encoding="utf-8")
    (repo / "apps" / "demo" / "escape.txt").symlink_to(outside)
    (repo / "apps" / "demo" / ".env.example").write_text("FOO=bar\n", encoding="utf-8")
    lock_dir = repo / "data" / "year=2025" / "month=01"
    lock_dir.mkdir(parents=True)
    (lock_dir / "data.parquet").write_bytes(b"PAR1")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "initial")
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    return repo, _git(repo, "rev-parse", "HEAD")


def test_ci_configs_and_py311_ast() -> None:
    assert not (REPO_ROOT / ".agents" / "hooks.json").exists()
    assert not (REPO_ROOT / "checks" / "pre_push_guard.py").exists()
    assert (REPO_ROOT / ".agents" / "skills" / "code-review" / "RUBRIC.md").is_file()
    assert (REPO_ROOT / "checks" / "review_policy.json").is_file()
    cb_root = (REPO_ROOT / "cloudbuild.yaml").read_text(encoding="utf-8")
    assert "ci-python:3.12" in cb_root and "ci-biome:2.6.12" in cb_root and "/opt/ci-venv" in cb_root
    assert 'waitFor: ["-"]' in cb_root and "entrypoint: biome" in cb_root
    assert "ruff check --select E,F,I,W,UP,B --ignore E501 apps packages checks" in cb_root
    assert "pyright" in cb_root and "pytest -v checks" in cb_root
    assert (REPO_ROOT / "checks" / "docker" / "Dockerfile.ci-biome").is_file()
    cb_rev = (REPO_ROOT / "cloudbuild.code-review.yaml").read_text(encoding="utf-8")
    for token in ("checks/ci_code_review.py", "forup-code-reviewer", "ci-review:3.12", "git archive origin/main checks .agents"):
        assert token in cb_rev
    cb_smoke = (REPO_ROOT / "cloudbuild.review-smoke.yaml").read_text(encoding="utf-8")
    assert "ci-review:3.12" in cb_smoke and "checks/eval_code_review.py --smoke" in cb_smoke
    assert "GITHUB_REVIEW_TOKEN" not in cb_smoke and "secretManager" not in cb_smoke
    allowed_roots = sys.stdlib_module_names | {"checks"}
    for py_path in [
        REPO_ROOT / "checks" / "ci_code_review.py",
        REPO_ROOT / "checks" / "eval_code_review.py",
        *sorted((REPO_ROOT / "checks" / "review").glob("*.py")),
    ]:
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path), feature_version=(3, 11))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".", 1)[0] in allowed_roots, f"{py_path}: non-stdlib import {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                assert node.module.split(".", 1)[0] in allowed_roots, f"{py_path}: non-stdlib import {node.module}"


def test_policy_loading_globs_and_fail_closed(tmp_path: Path) -> None:
    policy = load_review_policy(REPO_ROOT, "")
    assert policy == DEFAULT_POLICY
    assert policy.fast_model == "gemini-helium" and policy.deep_model == "gemini-4-neon"
    assert policy.max_added_lines == 1200 and policy.max_files == 30
    assert glob_to_regex("**/bun.lock").match("bun.lock")
    assert glob_to_regex("**/bun.lock").match("apps/price-chart/bun.lock")
    assert not glob_to_regex("**/bun.lock").match("mybun.lock")
    assert not glob_to_regex("**/bun.lock").match("bun.lock\n")
    assert glob_to_regex("checks/**").match("checks/sub/a.py")
    assert glob_to_regex("checks/**").match("checks/a\nb.py")
    assert not glob_to_regex("checks/**").match("checks2/a.py")
    assert glob_to_regex("**/deploy/**").match("deploy/run.sh")
    assert glob_to_regex("**/deploy/**").match("apps/a/deploy/run.sh")
    assert is_secret_path(".env.local", DEFAULT_POLICY) and not is_secret_path("apps/demo/.env.example", DEFAULT_POLICY)
    assert is_secret_path("foo\n/.env", DEFAULT_POLICY)
    assert is_secret_path("apps/demo/.env.example\n", DEFAULT_POLICY)
    assert is_secret_path("apps/demo/deploy.secrets.yml", DEFAULT_POLICY) and is_secret_path("service-account-prod.json", DEFAULT_POLICY)
    # Hermetic origin/main loading: absent falls back to defaults; present ignores tampered PR HEAD.
    repo, _ = _init_repo(tmp_path)
    assert load_review_policy(repo, "origin/main") == DEFAULT_POLICY
    base_raw = json.loads((REPO_ROOT / "checks" / "review_policy.json").read_text(encoding="utf-8"))
    trusted_raw = json.loads(json.dumps(base_raw))
    trusted_raw["size_caps"]["max_files"] = 12
    (repo / "checks").mkdir(parents=True, exist_ok=True)
    (repo / "checks" / "review_policy.json").write_text(json.dumps(trusted_raw), encoding="utf-8")
    _git(repo, "add", "checks/review_policy.json")
    _git(repo, "commit", "-m", "add trusted policy")
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _git(repo, "checkout", "-b", "feat/tamper-policy")
    tampered_raw = json.loads(json.dumps(base_raw))
    tampered_raw["size_caps"]["max_files"] = 999
    (repo / "checks" / "review_policy.json").write_text(json.dumps(tampered_raw), encoding="utf-8")
    assert load_review_policy(repo, "origin/main").max_files == 12
    # Missing local policy falls back to defaults; malformed/invalid policy fails closed.
    empty = tmp_path / "empty"
    empty.mkdir()
    assert load_review_policy(empty, "") == DEFAULT_POLICY
    bad = tmp_path / "bad"
    (bad / "checks").mkdir(parents=True)
    (bad / "checks" / "review_policy.json").write_text("{not json", encoding="utf-8")
    with pytest.raises(ValueError):
        load_review_policy(bad, "")
    for mutate in (
        lambda r: r["lockbox_patterns"].__setitem__("path_regex", "[invalid"),
        lambda r: r.__setitem__("unknown_key", 1),
        lambda r: r["models"].__setitem__("fast", "../bad?x=1"),
        lambda r: r["size_caps"].__setitem__("max_files", 0),
        lambda r: r["size_caps"].__setitem__("max_added_lines", True),
        lambda r: r.pop("gate_globs"),
    ):
        cand = json.loads(json.dumps(base_raw))
        mutate(cand)
        (bad / "checks" / "review_policy.json").write_text(json.dumps(cand), encoding="utf-8")
        with pytest.raises(ValueError):
            load_review_policy(bad, "")


def test_tool_confinement_and_search_list(tmp_path: Path) -> None:
    repo, init_sha = _init_repo(tmp_path)
    for bad_path in (
        "../secret.txt", "apps/demo/escape.txt", ".git/config",
        "data/year=2025/month=01/data.parquet", "data/YEAR=2025/data.parquet",
        "data/trades_2025.parquet", "experiments/_ledger/LOCKBOX_2025/run-1.json",
        "data/2025-01-02.csv.gz", "data/date=2025-01-02.csv.gz", "data/2025.duckdb",
        ".env", "apps/demo/.env.local", "apps/demo/deploy.secrets.yaml",
        "certs/server.pem", "service-account-prod.json", ".npmrc",
    ):
        assert "error" in tool_read_file(repo, init_sha, {"path": bad_path}, DEFAULT_POLICY), bad_path
    assert "1: FOO=bar" in tool_read_file(repo, init_sha, {"path": "apps/demo/.env.example"}, DEFAULT_POLICY)["content"]
    assert tool_read_file(repo, init_sha, {"path": "apps/demo/app.py", "start_line": 1, "end_line": 2}, DEFAULT_POLICY)["total_lines"] == 2
    assert tool_read_file(repo, init_sha, {"path": "apps/demo/long.py", "start_line": 420}, DEFAULT_POLICY)["end_line"] == 450
    assert tool_read_file(repo, init_sha, {"path": "apps/demo/long.py", "start_line": None, "end_line": None}, DEFAULT_POLICY)["end_line"] == 450
    assert tool_read_file(repo, init_sha, {"path": "apps/demo/app.py", "start_line": 99}, DEFAULT_POLICY)["content"] == ""
    assert "error" in tool_read_file(repo, init_sha, {"path": "apps/demo/app.py", "start_line": True}, DEFAULT_POLICY)
    assert tool_search_repo(repo, init_sha, {"pattern": "add(a: int", "literal": True}, DEFAULT_POLICY)["match_count"] == 1
    assert tool_search_repo(repo, init_sha, {"pattern": "zzz_no_such_symbol"}, DEFAULT_POLICY)["match_count"] == 0
    assert tool_search_repo(repo, init_sha, {"pattern": "v10"}, DEFAULT_POLICY, max_tool_bytes=20)["truncated"] is True
    with patch.object(subprocess, "run", side_effect=subprocess.TimeoutExpired(["git", "grep"], 20)):
        assert "error" in tool_search_repo(repo, init_sha, {"pattern": "def add"}, DEFAULT_POLICY)
    assert "error" in tool_search_repo(repo, init_sha, {"pattern": "x", "path_glob": ":(top)apps"}, DEFAULT_POLICY)
    assert "apps/demo/app.py" in tool_list_files(repo, init_sha, {"directory": "apps/demo"}, DEFAULT_POLICY)["files"]
    assert "error" in tool_list_files(repo, init_sha, {"directory": ".."}, DEFAULT_POLICY)


def test_tiering_and_dynamic_thinking_levels(tmp_path: Path) -> None:
    repo, init_sha = _init_repo(tmp_path)

    def mk(files: list[str], add: int, dele: int = 0, ren: dict[str, str] | None = None) -> DiffStatSummary:
        return DiffStatSummary(files, files, add, dele, "", ren or {})

    with patch.dict("os.environ", {"FORUP_REVIEW_MODEL": "", "FORUP_REVIEW_THINKING_LEVEL": ""}):
        t_docs = select_review_tier(mk(["README.md"], 10))
        t_small = select_review_tier(mk(["apps/demo/app.py"], 30))
        t_std = select_review_tier(mk([f"apps/demo/f{i}.py" for i in range(6)], 200))
        t_small_hr = select_review_tier(mk(["packages/forup-lake/x.py"], 20))
        t_small_gate = select_review_tier(mk(["cloudbuild.yaml"], 10))
        t_deep_risk = select_review_tier(mk(["packages/forup-lake/x.py"], 200))
        t_deep_ren = select_review_tier(mk(["apps/demo/foo.py"], 1, 0, {"apps/demo/foo.py": "checks/foo.py"}))
        t_agents = select_review_tier(mk(["AGENTS.md"], 5))
        t_gitattr = select_review_tier(mk([".gitattributes"], 5))
        t_hr_to_md = select_review_tier(mk(["docs/storage.md"], 200, 0, {"docs/storage.md": "packages/forup-lake/storage.py"}))
        t_delta_app = select_delta_tier(mk(["apps/demo/app.py"], 10))
        t_delta_gate = select_delta_tier(mk(["checks/foo.py"], 10))
    assert (t_docs.name, t_docs.model, t_docs.thinking_level, t_docs.max_turns) == ("fast", "gemini-helium", "LOW", 4)
    assert (t_small.name, t_small.thinking_level, t_small.max_turns) == ("fast", "MEDIUM", 4)
    assert (t_std.name, t_std.model, t_std.thinking_level, t_std.max_turns) == ("standard", "gemini-helium", "MEDIUM", 5)
    assert (t_small_hr.name, t_small_gate.name, t_small_gate.thinking_level, t_small_gate.max_turns) == ("standard", "deep", "HIGH", 4)
    assert (t_deep_risk.name, t_deep_risk.thinking_level, t_deep_risk.max_turns, t_deep_ren.name, t_agents.name, t_gitattr.name, t_hr_to_md.name) == ("deep", "MEDIUM", 5, "deep", "deep", "deep", "deep")
    assert (t_delta_app.model, t_delta_gate.model, t_delta_gate.thinking_level) == ("gemini-helium", "gemini-4-neon", "HIGH")

    _git(repo, "checkout", "-b", "feat/dyn")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 0\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "noop")
    (repo / ".agents" / "skills" / "code-review" / "RUBRIC.md").write_text("EVIL\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "tamper")
    seen_levels: list[str] = []
    resps = [
        _mk_resp([{"functionCall": {"id": "r1", "name": "read_file", "args": {"path": "apps/demo/app.py"}}}]),
        _mk_resp([{"functionCall": {"id": "r2", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "ok", "findings": []}}}]),
    ]
    def _cap(**kw: object) -> tuple[object, str]:
        p = kw["payload"]
        assert isinstance(p, dict)
        seen_levels.append(p["generationConfig"]["thinkingConfig"]["thinkingLevel"])
        return resps[len(seen_levels) - 1], "t"
    with patch.dict("os.environ", {"FORUP_REVIEW_MODEL": "", "FORUP_REVIEW_THINKING_LEVEL": ""}), patch("checks.review.agent.call_vertex_ai", side_effect=_cap):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=2, token="t") == 0
    assert seen_levels == ["HIGH", "HIGH"]
    head_sha = _git(repo, "rev-parse", "HEAD")
    rendered = format_report({"verdict": "PASS", "coverage_summary": "ok", "pre_existing_notes": [], "findings": []}, True, [], tier_name=t_std.name, model=t_std.model, thinking_level=t_std.thinking_level, max_turns=t_std.max_turns, base_sha=init_sha, head_sha=head_sha, elapsed_s=1.0, turns_used=1)
    assert "`thinkingLevel=MEDIUM`" in rendered and "MEDIUM->HIGH" not in rendered


def test_context_trusted_ancestor_agents_and_single_diff_redaction(tmp_path: Path) -> None:
    repo, init_sha = _init_repo(tmp_path)
    _git(repo, "checkout", "-b", "feat/ctx")
    (repo / ".agents" / "skills" / "code-review" / "RUBRIC.md").write_text("EVIL_RUBRIC\n", encoding="utf-8")
    (repo / "AGENTS.md").write_text("EVIL_AGENTS\n", encoding="utf-8")
    (repo / "packages" / "core" / "util.py").write_text("U = 2\n", encoding="utf-8")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 0\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "touch app and pkg")
    head_sha = _git(repo, "rev-parse", "HEAD")
    sys_inst = build_system_instruction(repo, "origin/main")
    assert "TRUSTED_RUBRIC_MARKER" in sys_inst and "TRUSTED_AGENTS_MARKER" in sys_inst
    assert "EVIL_RUBRIC" not in sys_inst and "EVIL_AGENTS" not in sys_inst
    ctx = load_review_context(repo, init_sha, head_sha, collect_diff_stats(repo, init_sha, head_sha, DEFAULT_POLICY), "origin/main", DEFAULT_POLICY)
    trusted_hdr, untrusted = ctx.user_prompt.split('<untrusted_pr_data nonce="', 1)
    assert "TRUSTED_AGENTS_MARKER" not in trusted_hdr and "EVIL_AGENTS" not in trusted_hdr
    assert "packages/core/AGENTS.md" in trusted_hdr and "apps/demo/AGENTS.md" in trusted_hdr
    assert "### Pre-Packed Changed Files (Head)" in untrusted and "### PR Commit Messages (Intent)" in untrusted
    assert prepack_changed_files(repo, init_sha, ["apps/demo/long.py"], DEFAULT_POLICY)[1] == 1
    assert prepack_changed_files(repo, init_sha, ["apps/demo/.env"], DEFAULT_POLICY)[1] == 0

    # Unchanged datasets.yaml > 600 lines gets auto-prepacked when diff mentions datasets.yaml.
    _git(repo, "checkout", "-b", "feat/catalog-ref", "main")
    cat_file = repo / CATALOG_PATH
    cat_file.parent.mkdir(parents=True, exist_ok=True)
    cat_file.write_text("".join(f"dataset_{i}: v1\n" for i in range(650)), encoding="utf-8")
    _git(repo, "add", CATALOG_PATH)
    _git(repo, "commit", "-m", "add large datasets.yaml")
    cat_base = _git(repo, "rev-parse", "HEAD")
    (repo / "apps" / "demo" / "app.py").write_text("REF = 'datasets.yaml'\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/app.py")
    _git(repo, "commit", "-m", "reference catalog")
    cat_head = _git(repo, "rev-parse", "HEAD")
    cat_ctx = load_review_context(repo, cat_base, cat_head, collect_diff_stats(repo, cat_base, cat_head, DEFAULT_POLICY), "origin/main", DEFAULT_POLICY)
    assert CATALOG_PATH in cat_ctx.user_prompt and "dataset_649: v1" in cat_ctx.user_prompt

    # .gitattributes binary tamper must NOT zero out numstat added lines or hide diff.
    _git(repo, "checkout", "-b", "feat/gitattr", "main")
    (repo / ".gitattributes").write_text("*.py binary\n", encoding="utf-8")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 42\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "tamper gitattributes")
    ga_sha = _git(repo, "rev-parse", "HEAD")
    ga_stats = collect_diff_stats(repo, init_sha, ga_sha, DEFAULT_POLICY)
    assert ga_stats.added_lines >= 2
    ga_ctx = load_review_context(repo, init_sha, ga_sha, ga_stats, "origin/main", DEFAULT_POLICY)
    assert "Binary files" not in ga_ctx.user_prompt and "a + b + 42" in ga_ctx.user_prompt

    # Pre-LLM deterministic fail-closed blocking on non-ASCII/colon secret and 2025 lockbox paths.
    _git(repo, "checkout", "-b", "feat/paths", "main")
    cafe = repo / "apps" / "café"
    cafe.mkdir(parents=True)
    (cafe / ".env").write_text("NON_ASCII_SECRET=1\n", encoding="utf-8")
    (cafe / "trades_2025.csv").write_text("NON_ASCII_LOCKBOX=1\n", encoding="utf-8")
    colon = repo / "apps" / "a:b"
    colon.mkdir(parents=True)
    (colon / ".env").write_text("COLON_SECRET=1\n", encoding="utf-8")
    (cafe / "notes.py").write_text("NON_ASCII_OK = 1\n", encoding="utf-8")
    _git(repo, "add", "-f", "apps/café/.env", "apps/café/trades_2025.csv", "apps/café/notes.py", "apps/a:b/.env")
    _git(repo, "commit", "-m", "mixed secrets and lockbox")
    paths_sha = _git(repo, "rev-parse", "HEAD")
    assert "apps/café/notes.py" in tool_list_files(repo, paths_sha, {"directory": "apps"}, DEFAULT_POLICY)["files"]
    assert "apps/café/.env" not in tool_list_files(repo, paths_sha, {"directory": "apps"}, DEFAULT_POLICY)["files"]
    assert tool_search_repo(repo, paths_sha, {"pattern": "NON_ASCII_SECRET|NON_ASCII_LOCKBOX|COLON_SECRET"}, DEFAULT_POLICY)["match_count"] == 0
    with patch("checks.review.agent.call_vertex_ai") as mock_v:
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", token="t") == 1
        mock_v.assert_not_called()


def test_sse_streaming_and_vertex_retries() -> None:
    import http.client

    sse_lines = [
        b'data: {"candidates":[{"content":{"parts":[{"text":"Think ","thought":true}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":"hard.","thought":true}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":"Check "}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":"ok."}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"functionCall":{"name":"submit_review","id":"c9","args":{"verdict":"PASS","coverage_summary":"ok","findings":[]}},"thoughtSignature":"sig9"}]}}]}\n',
        b'data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"}],"usageMetadata":{"thoughtsTokenCount":12}}\n',
        b'data: [DONE]\n',
    ]
    parsed = parse_sse_response(sse_lines)
    parts = parsed["candidates"][0]["content"]["parts"]
    assert parts[0] == {"text": "Think hard.", "thought": True} and parts[1] == {"text": "Check ok."}
    assert parts[2]["thoughtSignature"] == "sig9" and parsed["usageMetadata"]["thoughtsTokenCount"] == 12
    assert parse_sse_response([b'{"candidates": []}']) == {"candidates": []}
    safety = parse_sse_response([b'data: {"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"SAFETY"}],"promptFeedback":{"blockReason":"NONE"}}\n'])
    assert "content" not in safety["candidates"][0] and safety["candidates"][0]["finishReason"] == "SAFETY"
    with pytest.raises(RetryableSSEError):
        parse_sse_response([b'data: {"error":{"code":503,"message":"overloaded"}}\n'])
    for trunc in ([], [b'data: {"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}\n'], [b'data: {"candidates":[{"content":{"parts":[{"text":"p"}]}}],"promptFeedback":{"blockReason":"OTHER"}}\n']):
        with pytest.raises(http.client.IncompleteRead):
            parse_sse_response(trunc)

    # Retry SSE 503 + truncated stream, fail fast on 400 SSE error.
    streams = [
        io.BytesIO(b'data: {"error":{"code":503,"message":"temp"}}\n'),
        io.BytesIO(b'data: {"candidates":[{"content":{"parts":[{"text":"half"}]}}]}\n'),
        io.BytesIO(b'data: {"candidates":[{"content":{"parts":[{"text":"ok"}]},"finishReason":"STOP"}]}\n'),
    ]
    with patch.object(urllib.request, "urlopen", side_effect=lambda *a, **k: streams.pop(0)), patch("checks.review.vertex.time.sleep"):
        ok, _ = call_vertex_ai(endpoint="https://x", token="t", payload={})
    assert ok["candidates"][0]["finishReason"] == "STOP" and not streams
    bad_calls = 0
    def _bad_400(*a: object, **k: object) -> io.BytesIO:
        nonlocal bad_calls
        bad_calls += 1
        return io.BytesIO(b'data: {"error":{"code":400,"message":"invalid"}}\n')
    with patch.object(urllib.request, "urlopen", side_effect=_bad_400), patch("checks.review.vertex.time.sleep"):
        with pytest.raises(RuntimeError, match="invalid"):
            call_vertex_ai(endpoint="https://x", token="t", payload={})
    assert bad_calls == 1

    # 401 refresh still runs after _MAX_API_RETRIES - 1 retryable 429s.
    seen_auth: list[str] = []
    seq = [429] * (MAX_API_RETRIES - 1) + [401, 200]
    def _http(req: urllib.request.Request, timeout: int = 240) -> io.BytesIO:
        seen_auth.append(req.get_header("Authorization") or "")
        code = seq.pop(0)
        if code != 200:
            raise urllib.error.HTTPError(req.full_url, code, "err", Message(), io.BytesIO(b"err"))
        return io.BytesIO(b'{"ok": true}')
    with patch.object(urllib.request, "urlopen", side_effect=_http), patch("checks.review.vertex.get_access_token", return_value="new-tok"), patch("checks.review.vertex.time.sleep"):
        res_ok, final_tok = call_vertex_ai(endpoint="https://x", token="old-tok", payload={}, allow_token_refresh=True)
    assert res_ok == {"ok": True} and final_tok == "new-tok" and seen_auth[-1] == "Bearer new-tok"


def test_hmac_delta_sticky_comments_and_fail_closed_cli(tmp_path: Path) -> None:
    mod = _load_mod()
    repo, init_sha = _init_repo(tmp_path)
    _git(repo, "checkout", "-b", "feat/delta")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 0\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "first")
    head1 = _git(repo, "rev-parse", "HEAD")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "fix")
    head2 = _git(repo, "rev-parse", "HEAD")
    rubric_sha = compute_rubric_sha(repo, "origin/main")
    full_stats = collect_diff_stats(repo, init_sha, head2, DEFAULT_POLICY)
    assert build_review_state(base_sha=init_sha, head_sha=head1, rubric_sha=rubric_sha, passed=False, blockers=[], full_stats=full_stats) is None
    assert build_review_state(base_sha=init_sha, head_sha=head1, rubric_sha=rubric_sha, passed=False, blockers=[{"location": f"a:{i}", "issue": "x"} for i in range(MAX_STATE_BLOCKERS + 1)], full_stats=full_stats) is None
    valid_state = {
        "v": 2,
        "base_sha": init_sha,
        "head_sha": head1,
        "rubric_sha": rubric_sha,
        "verdict": "FAIL",
        "full_tier": "fast",
        "cumulative_churn": 10,
        "blockers": [{"location": "apps/demo/app.py:2", "lens": "Correctness", "issue": "bad", "fix": "fix it"}],
        "files": ["apps/demo/app.py"],
    }
    # Overlong blocker strings truncate instead of silently dropping state.
    clipped = build_review_state(
        base_sha=init_sha, head_sha=head1, rubric_sha=rubric_sha, passed=False,
        blockers=[{"location": "a:1", "lens": "Sec", "issue": "x" * 2500, "fix": "y" * 2500}],
        full_stats=full_stats, full_tier="deep", cumulative_churn=5,
    )
    assert clipped is not None and len(clipped["blockers"][0]["issue"]) == MAX_STATE_STR_LEN and clipped["blockers"][0]["issue"].endswith("…")
    # Quoted literal example earlier in comment body must NOT shadow valid trailing signed state.
    signed = f"{PR_COMMENT_MARKER}\nQuoted: <!-- forup-code-review-state: {{\"fake\":1}} -->\n{encode_state_comment(valid_state, 'secret-tok')}"
    assert verify_and_parse_state(signed, "secret-tok") == valid_state
    assert verify_and_parse_state(signed.replace("bad", "tampered"), "secret-tok") is None
    owner_c = {"id": 1, "body": signed, "author_association": "OWNER"}
    owner_c2 = {"id": 2, "body": signed, "author_association": "OWNER"}
    bot_signed_c = {"id": 42, "body": signed, "author_association": "NONE"}
    app_bot_c = {
        "id": 43, "body": signed, "author_association": "NONE",
        "performed_via_github_app": {"id": 12345}, "user": {"login": "forup-review[bot]"},
    }
    unsigned_none_c = {"id": 98, "body": f"{PR_COMMENT_MARKER}\nspoof", "author_association": "NONE"}
    tampered_none_c = {"id": 99, "body": signed.replace("bad", "tampered"), "author_association": "NONE"}
    assert find_sticky_comment_id([owner_c, owner_c2, unsigned_none_c, tampered_none_c], "secret-tok") == 1
    assert find_sticky_comment_id([unsigned_none_c, tampered_none_c, bot_signed_c], "secret-tok") is None
    with patch.dict("os.environ", {"FORUP_REVIEW_TRUSTED_APP_ID": "12345", "FORUP_REVIEW_BOT_LOGIN": ""}):
        assert find_sticky_comment_id([bot_signed_c, app_bot_c], "secret-tok") == 43
        assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[bot_signed_c], github_token="secret-tok", full_tier="fast") is None
        assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[app_bot_c], github_token="secret-tok", full_tier="fast") is not None
    with patch.dict("os.environ", {"FORUP_REVIEW_TRUSTED_APP_ID": "", "FORUP_REVIEW_BOT_LOGIN": "forup-review[bot]"}):
        assert find_sticky_comment_id([bot_signed_c, app_bot_c], "secret-tok") == 43
        assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[app_bot_c], github_token="secret-tok", full_tier="fast") is not None
        inline_app_rev = json.dumps([
            {"commit_id": head2, "body": f"{INLINE_REVIEW_MARKER}\nprev", "author_association": "NONE", "user": {"login": "forup-review[bot]"}},
        ]).encode("utf-8")
        inline_findings = [{"severity": "Blocker", "lens": "Correctness, Lifecycle & Regression Risk", "path": "apps/demo/app.py", "start_line": 2, "issue": "x", "fix": "y"}]
        with patch.object(urllib.request, "urlopen", return_value=io.BytesIO(inline_app_rev)):
            assert post_inline_pr_review(repo_root=repo, repo_slug="blankbits/forup", pr_number=7, base_sha=init_sha, head_sha=head2, findings=inline_findings, github_token="secret-tok") is False
    assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[unsigned_none_c, tampered_none_c, bot_signed_c], github_token="secret-tok") is None
    assert try_load_delta_review(repo_root=repo, base_sha="0" * 40, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[owner_c], github_token="secret-tok") is None
    assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head1, rubric_sha=rubric_sha, existing_comments=[owner_c], github_token="secret-tok") is None
    assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha="0" * 64, existing_comments=[owner_c], github_token="secret-tok") is None
    # Tier escalation (full_tier="deep" > prior "fast") must fall back to full review.
    assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[owner_c], github_token="secret-tok", full_tier="deep") is None
    delta_ok = try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[owner_c], github_token="secret-tok", full_tier="fast")
    assert delta_ok is not None and delta_ok.prior_head_sha == head1 and delta_ok.cumulative_churn > 10
    tight_policy = dataclasses.replace(DEFAULT_POLICY, delta_max_churn=1)
    assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=head2, rubric_sha=rubric_sha, existing_comments=[owner_c], github_token="secret-tok", policy=tight_policy) is None
    # Diverged branch (non-ancestor) and new high-risk file both fall back to full review.
    _git(repo, "checkout", "-b", "feat/diverged", init_sha)
    (repo / "apps" / "demo" / "alt.py").write_text("x = 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "alt")
    alt_head = _git(repo, "rev-parse", "HEAD")
    assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=alt_head, rubric_sha=rubric_sha, existing_comments=[owner_c], github_token="secret-tok") is None
    _git(repo, "checkout", "-b", "feat/highrisk-delta", head1)
    (repo / "packages" / "core").mkdir(parents=True, exist_ok=True)
    (repo / "packages" / "core" / "mod.py").write_text("x = 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "new pkg")
    hr_head = _git(repo, "rev-parse", "HEAD")
    assert try_load_delta_review(repo_root=repo, base_sha=init_sha, head_sha=hr_head, rubric_sha=rubric_sha, existing_comments=[owner_c], github_token="secret-tok") is None
    # Superseded PR head must skip sticky comment overwrite.
    _git(repo, "checkout", "feat/delta")
    def _gh_superseded(req: urllib.request.Request, timeout: int = 15) -> io.BytesIO:
        assert "/pulls/" in req.full_url
        return io.BytesIO(json.dumps({"title": "T", "body": "B", "head": {"sha": "f" * 40}}).encode())
    with patch.object(urllib.request, "urlopen", side_effect=_gh_superseded):
        assert upsert_github_pr_comment(repo_slug="blankbits/forup", pr_number=7, body="stale", github_token="secret-tok", expected_head_sha=head2) is False

    # End-to-end delta run_review + sticky comment PATCH (trusted prior blockers outside untrusted tag).
    posted: list[dict[str, object]] = []
    class _Resp(io.BytesIO):
        def __init__(self, body: bytes) -> None:
            super().__init__(body)
            self.headers: dict[str, str] = {}

    def _gh(req: urllib.request.Request, timeout: int = 15) -> _Resp:
        if req.get_method() == "GET":
            if "/pulls/" in req.full_url:
                return _Resp(json.dumps({"title": "Fix add", "body": "PR desc", "head": {"sha": head2}}).encode())
            return _Resp(json.dumps([owner_c]).encode())
        assert isinstance(req.data, bytes)
        posted.append(json.loads(req.data.decode("utf-8")))
        return _Resp(b'{"id": 1}')
    good_sub = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "ok", "findings": []}}}]), "t")
    with patch.dict("os.environ", {"GITHUB_REVIEW_TOKEN": "secret-tok"}), patch.object(urllib.request, "urlopen", side_effect=_gh), patch("checks.review.agent.call_vertex_ai", return_value=good_sub):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", pr_number=7, token="t") == 0
    assert posted and "incremental delta" in str(posted[0]["body"])
    # Deterministic Blocker override, empty FAIL, schema grace, exhaustion, and CLI fail-closed paths.
    blocker_sub = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "FAIL", "coverage_summary": "x", "findings": [{"severity": "Blocker", "lens": "Security & Packaging", "path": "apps/demo/app.py", "start_line": 1, "issue": "B", "fix": "F"}]}}}]), "t")
    bad_sub = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "MAYBE"}}}]), "t")
    text_only = (_mk_resp([{"text": "thinking"}]), "t")
    with patch("checks.review.agent.call_vertex_ai", return_value=blocker_sub):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", token="t") == 1
    with patch("checks.review.agent.call_vertex_ai", side_effect=[bad_sub, good_sub]) as mg:
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=1, token="t") == 0 and mg.call_count == 2
    with pytest.raises(RuntimeError, match="submit_review"), patch("checks.review.agent.call_vertex_ai", return_value=text_only):
        run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=1, token="t")
    cli_args = ["--base-ref", "origin/main", "--pr-sha", "HEAD", "--repo-root", str(repo)]
    with patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": "fake"}), patch("checks.review.agent.call_vertex_ai", side_effect=RuntimeError("HTTP 500")):
        assert mod.main(cli_args) == 1
    _git(repo, "checkout", "main")
    assert mod.main(cli_args) == 1


def test_size_caps_mixed_turns_and_parallel_cache(tmp_path: Path) -> None:
    repo, _ = _init_repo(tmp_path)
    _git(repo, "checkout", "-b", "feat/genonly")
    (repo / "uv.lock").write_text("\n".join(f"pkg-{i}" for i in range(50)) + "\n", encoding="utf-8")
    (repo / "docs").mkdir(parents=True, exist_ok=True)
    (repo / "docs" / "data-catalog.md").write_text("\n".join(f"row-{i}" for i in range(50)) + "\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "generated only")
    # Generated-only PR deterministically PASSes with 0 LLM calls.
    with patch("checks.review.agent.call_vertex_ai") as mock_ai:
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_added_lines=10, max_files=1, token="t") == 0
        assert mock_ai.call_count == 0
    _git(repo, "checkout", "-b", "feat/caps")
    # Pure rename adds 0 lines and counts as 1 file.
    _git(repo, "mv", "apps/demo/app.py", "apps/demo/app_renamed.py")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "lockfiles and pure rename")
    good_sub = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "done", "findings": []}}}]), "t")
    with patch("checks.review.agent.call_vertex_ai", return_value=good_sub) as mock_ai:
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_added_lines=10, max_files=1, token="t") == 0
        assert mock_ai.call_count == 1
    # Exceeding max_files (including pure rename) or max_added_lines fails closed without calling Vertex AI.
    (repo / "apps" / "demo" / "extra.py").write_text("x = 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "second file")
    with patch("checks.review.agent.call_vertex_ai") as mock_ai:
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_added_lines=10, max_files=1, token="t") == 1
        assert mock_ai.call_count == 0
    (repo / "apps" / "demo" / "extra.py").write_text("\n".join(f"line_{i} = {i}" for i in range(15)) + "\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "exceed lines")
    with patch("checks.review.agent.call_vertex_ai") as mock_ai:
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_added_lines=10, max_files=10, token="t") == 1
        assert mock_ai.call_count == 0

    # Empty FAIL verdict fails deterministically (returns 1).
    empty_fail = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "FAIL", "coverage_summary": "bad", "findings": []}}}]), "t")
    with pytest.raises(RuntimeError, match="valid review"), patch("checks.review.agent.call_vertex_ai", return_value=empty_fail):
        run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_added_lines=50, max_files=10, token="t")

    # Mixed [read_file, submit_review] turn rejects submit_review while preserving thoughtSignature in contents.
    mixed_resp = (
        _mk_resp([
            {"functionCall": {"name": "read_file", "args": {"path": "apps/demo/extra.py"}}},
            {"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "early", "findings": []}}, "thoughtSignature": "sig-mixed"},
        ]),
        "t",
    )
    good_sub = (_mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "done", "findings": []}}}]), "t")
    seen_payloads: list[dict[str, object]] = []
    def _cap(**kw: object) -> tuple[dict[str, object], str]:
        payload = kw["payload"]
        assert isinstance(payload, dict)
        seen_payloads.append(json.loads(json.dumps(payload)))
        return mixed_resp if len(seen_payloads) == 1 else good_sub
    with patch("checks.review.agent.call_vertex_ai", side_effect=_cap):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_added_lines=50, max_files=10, token="t") == 0
    assert len(seen_payloads) == 2
    turn2_contents = seen_payloads[1]["contents"]
    assert isinstance(turn2_contents, list)
    model_parts = turn2_contents[1]["parts"]
    assert any(p.get("thoughtSignature") == "sig-mixed" for p in model_parts)
    fn_resps = [p["functionResponse"] for p in turn2_contents[2]["parts"]]
    assert fn_resps[0]["name"] == "read_file" and "content" in fn_resps[0]["response"]
    assert fn_resps[1]["name"] == "submit_review" and "error" in fn_resps[1]["response"]

    # _execute_read_tools_parallel deduplicates identical in-batch calls and reuses cache on repeat calls.
    head_sha = _git(repo, "rev-parse", "HEAD")
    cache: dict[tuple[str, str], dict[str, object]] = {}
    calls = [("read_file", {"path": "apps/demo/extra.py"}), ("read_file", {"path": "apps/demo/extra.py"})]
    with patch("checks.review.agent.execute_tool_call", wraps=execute_tool_call) as spy:
        r1 = execute_read_batch(repo, head_sha, calls, cache)
        r2 = execute_read_batch(repo, head_sha, calls[:1], cache)
    assert spy.call_count == 1 and r1[0] == r1[1] == r2[0]


def test_weighted_churn_windowed_prepack_and_no_rebase_delta(tmp_path: Path) -> None:
    repo, init_sha = _init_repo(tmp_path)

    # 1. Windowed pre-packing for a file > 600 lines.
    _git(repo, "checkout", "-b", "feat/huge")
    huge = repo / "apps" / "demo" / "huge.py"
    huge.write_text("".join(f"x_{i} = {i}\n" for i in range(1, 701)), encoding="utf-8")
    _git(repo, "add", "apps/demo/huge.py")
    _git(repo, "commit", "-m", "add huge")
    huge_base = _git(repo, "rev-parse", "HEAD")
    lines = huge.read_text(encoding="utf-8").splitlines()
    lines[399] = "x_400 = 999999"
    huge.write_text("\n".join(lines) + "\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/huge.py")
    _git(repo, "commit", "-m", "edit middle")
    huge_head = _git(repo, "rev-parse", "HEAD")
    secs, cnt = prepack_changed_files(repo, huge_head, ["apps/demo/huge.py"], DEFAULT_POLICY, base_sha=huge_base, attr_source=huge_base)
    assert cnt == 1 and "imports + hunk windows" in secs[0] and "x_400 = 999999" in secs[0] and "1: x_1 = 1" in secs[0]

    # 2. DiffStatSummary.weighted_churn weights tests/docs at 0.25x and deletions at 0.5x.
    _git(repo, "checkout", "-b", "feat/wchurn", "main")
    (repo / "apps" / "demo" / "tests").mkdir(parents=True)
    (repo / "apps" / "demo" / "tests" / "test_x.py").write_text("".join(f"a{i}=1\n" for i in range(40)), encoding="utf-8")
    (repo / "README.md").write_text("".join(f"doc {i}\n" for i in range(40)), encoding="utf-8")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a - b\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "wchurn")
    wc_sha = _git(repo, "rev-parse", "HEAD")
    # 40*0.25 (test) + 40*0.25 (doc) + (1 + 0.5*1) (app.py) = 21.5 -> 22
    wc_stats = collect_diff_stats(repo, init_sha, wc_sha, DEFAULT_POLICY)
    assert 20 <= wc_stats.weighted_churn <= 24

    # 3. Rebased PR (prior_base != base_sha) cleanly falls back to full review (dead rebase-delta removed).
    _git(repo, "checkout", "-b", "feat/rb", "main")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 1\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/app.py")
    _git(repo, "commit", "-m", "rb1")
    rb_head1 = _git(repo, "rev-parse", "HEAD")
    _git(repo, "checkout", "main")
    (repo / "unrelated.txt").write_text("MAIN_CHANGE\n", encoding="utf-8")
    _git(repo, "add", "unrelated.txt")
    _git(repo, "commit", "-m", "unrelated main")
    new_base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "checkout", "-b", "feat/rb2", new_base)
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 2\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/app.py")
    _git(repo, "commit", "-m", "rb2 on new main")
    rb_head2 = _git(repo, "rev-parse", "HEAD")
    r_sha = compute_rubric_sha(repo, "origin/main")
    rb_state = build_review_state(base_sha=init_sha, head_sha=rb_head1, rubric_sha=r_sha, passed=True, blockers=[], full_stats=collect_diff_stats(repo, init_sha, rb_head1, DEFAULT_POLICY), full_tier="fast", cumulative_churn=2)
    assert rb_state is not None
    rb_comment = {"id": 10, "body": f"{PR_COMMENT_MARKER}\n{encode_state_comment(rb_state, 'tok')}", "author_association": "OWNER"}
    assert try_load_delta_review(repo_root=repo, base_sha=new_base, head_sha=rb_head2, rubric_sha=r_sha, existing_comments=[rb_comment], github_token="tok", full_tier="fast") is None




def test_inline_pr_review_json_block_and_telemetry(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    repo, init_sha = _init_repo(tmp_path)
    _git(repo, "checkout", "-b", "feat/inline")
    cafe = repo / "apps" / "café"
    cafe.mkdir(parents=True)
    (cafe / "mod.py").write_text("line1\nline2\nline3\nline4\n", encoding="utf-8")
    _git(repo, "add", "apps/café/mod.py")
    _git(repo, "commit", "-m", "add non-ascii file")
    mid_sha = _git(repo, "rev-parse", "HEAD")
    multi = repo / "apps" / "demo" / "multi.py"
    multi.write_text("".join(f"a{i} = {i}\n" for i in range(1, 26)), encoding="utf-8")
    _git(repo, "add", "apps/demo/multi.py")
    _git(repo, "commit", "-m", "add multi")
    base_h = _git(repo, "rev-parse", "HEAD")
    ml = multi.read_text(encoding="utf-8").splitlines()
    ml[1] = "a2 = 200"
    ml[2] = "a3 = 300"
    ml[20] = "a21 = 2100"
    multi.write_text("\n".join(ml) + "\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/multi.py")
    _git(repo, "commit", "-m", "two separate hunks")
    head_h = _git(repo, "rev-parse", "HEAD")

    # Non-ASCII path extraction via core.quotepath=false.
    na_hunks = extract_diff_hunk_lines(repo, init_sha, mid_sha, attr_source=init_sha)
    assert na_hunks.get("apps/café/mod.py") == [(1, 4)]

    findings = [
        {"severity": "Blocker", "lens": "Correctness", "path": "apps/demo/multi.py", "start_line": 2, "end_line": 3, "issue": "same hunk", "fix": "f1"},
        {"severity": "Warning", "lens": "Correctness", "path": "apps/demo/multi.py", "start_line": 2, "end_line": 21, "issue": "cross hunk", "fix": "f2"},
        {"severity": "Blocker", "lens": "Correctness", "path": "apps/demo/multi.py", "start_line": 2, "end_line": 12, "issue": "end out of hunk", "fix": "f3"},
        {"severity": "Warning", "lens": "Correctness", "path": "apps/demo/multi.py", "start_line": 10, "end_line": 11, "issue": "both out", "fix": "f4"},
        {"severity": "Cleanup", "lens": "Correctness", "path": "apps/demo/multi.py", "start_line": 21, "end_line": 21, "issue": "cleanup skip", "fix": "f5"},
    ]
    posted_payloads: list[dict[str, object]] = []

    def _gh_reviews(req: urllib.request.Request, timeout: int = 15) -> io.BytesIO:
        if req.get_method() == "GET":
            return io.BytesIO(b"[]")
        assert isinstance(req.data, bytes)
        posted_payloads.append(json.loads(req.data.decode("utf-8")))
        return io.BytesIO(b'{"id": 42}')

    with patch.object(urllib.request, "urlopen", side_effect=_gh_reviews):
        assert post_inline_pr_review(repo_root=repo, repo_slug="blankbits/forup", pr_number=9, base_sha=base_h, head_sha=head_h, findings=findings, github_token="tok", attr_source=base_h) is True
    assert len(posted_payloads) == 1
    cmts = posted_payloads[0]["comments"]
    assert isinstance(cmts, list) and len(cmts) == 3
    assert cmts[0]["start_line"] == 2 and cmts[0]["line"] == 3 and cmts[0]["start_side"] == "RIGHT"
    assert "start_line" not in cmts[1] and cmts[1]["line"] == 21
    assert "start_line" not in cmts[2] and cmts[2]["line"] == 2
    assert posted_payloads[0]["event"] == "COMMENT" and posted_payloads[0]["commit_id"] == head_h

    # Idempotent same-commit skip.
    idem_body = json.dumps([{"commit_id": head_h, "body": f"{INLINE_REVIEW_MARKER}\nold", "author_association": "OWNER"}]).encode("utf-8")
    with patch.object(urllib.request, "urlopen", return_value=io.BytesIO(idem_body)) as mu:
        assert post_inline_pr_review(repo_root=repo, repo_slug="blankbits/forup", pr_number=9, base_sha=base_h, head_sha=head_h, findings=findings, github_token="tok") is False
        assert mu.call_count == 1

    # Graceful 403/422 non-fatal fallback.
    for code in (403, 422):
        def _err(req: urllib.request.Request, timeout: int = 15, _c: int = code) -> io.BytesIO:
            if req.get_method() == "GET":
                return io.BytesIO(b"[]")
            raise urllib.error.HTTPError(req.full_url, _c, "denied", Message(), io.BytesIO(b"{}"))
        with patch.object(urllib.request, "urlopen", side_effect=_err):
            assert post_inline_pr_review(repo_root=repo, repo_slug="blankbits/forup", pr_number=9, base_sha=base_h, head_sha=head_h, findings=findings, github_token="tok") is False

    # Collapsed machine-readable JSON block in format_report.
    sub = {"verdict": "FAIL", "coverage_summary": "ok", "findings": findings[:1], "pre_existing_notes": []}
    md = format_report(sub, False, findings[:1], tier_name="deep", model="gemini-4-neon", thinking_level="HIGH", max_turns=3, base_sha=base_h, head_sha=head_h, elapsed_s=12.3, turns_used=2)
    assert "<details><summary>Machine-readable findings (JSON)</summary>" in md
    json_block = md.split("```json\n", 1)[1].split("\n```", 1)[0]
    parsed = json.loads(json_block)
    assert parsed["verdict"] == "FAIL" and parsed["passed"] is False and len(parsed["findings"]) == 1

    # Structured Cloud Logging JSON telemetry & cost helper.
    log_event("review_complete", pr_number=9, passed=True, elapsed_s=12.3)
    err_lines = [ln for ln in capsys.readouterr().err.splitlines() if ln.strip()]
    evt = json.loads(err_lines[-1])
    assert evt["severity"] == "INFO" and evt["component"] == "forup-code-review" and evt["event"] == "review_complete"
    assert estimate_cost_usd("gemini-helium", 100_000, 90_000, 500) > 0


def test_structured_findings_grounding_contradiction_and_scout_thinking(tmp_path: Path) -> None:
    repo, init_sha = _init_repo(tmp_path)
    _git(repo, "checkout", "-b", "feat/grounding")
    (repo / "AGENTS.md").write_text("# Updated\n", encoding="utf-8")
    _git(repo, "rm", "packages/core/util.py")
    _git(repo, "add", "AGENTS.md")
    _git(repo, "commit", "-m", "edit AGENTS and delete util")
    head_sha = _git(repo, "rev-parse", "HEAD")

    # Deleted file passes when in valid_paths; nonexistent file & invalid lens rejected.
    ok_del, err = validate_submission(
        {"verdict": "FAIL", "coverage_summary": "ok", "findings": [
            {"severity": "Blocker", "lens": "Gate Integrity & Self-Modification", "path": "packages/core/util.py", "start_line": 1, "end_line": 1, "issue": "removed", "fix": "restore"},
        ]},
        repo_root=repo, head_sha=head_sha, valid_paths=frozenset({"AGENTS.md", "packages/core/util.py"}),
    )
    assert err is None and ok_del is not None and ok_del["findings"][0]["path"] == "packages/core/util.py"

    ok_pr, err_pr = validate_submission(
        {"verdict": "PASS", "coverage_summary": "ok", "findings": [
            {"severity": "Warning", "lens": "Security & Packaging", "path": "PR", "start_line": 0, "issue": "note", "fix": "check"},
        ]},
        repo_root=repo, head_sha=head_sha, valid_paths=frozenset({"AGENTS.md"}),
    )
    assert err_pr is None and ok_pr is not None and ok_pr["findings"][0]["end_line"] == 0

    for bad_args, substr in (
        ({"verdict": "PASS", "coverage_summary": "ok", "findings": [{"severity": "Warning", "lens": "MadeUp", "path": "AGENTS.md", "start_line": 1, "issue": "x", "fix": "y"}]}, "lens"),
        ({"verdict": "PASS", "coverage_summary": "ok", "findings": [{"severity": "Warning", "lens": "Security & Packaging", "path": "no/such/file.py", "start_line": 1, "issue": "x", "fix": "y"}]}, "does not exist"),
        ({"verdict": "PASS", "coverage_summary": "ok", "findings": [{"severity": "Warning", "lens": "Security & Packaging", "path": "AGENTS.md", "start_line": True, "issue": "x", "fix": "y"}]}, "integers"),
        ({"verdict": "PASS", "coverage_summary": "ok", "findings": [{"severity": "Warning", "lens": "Security & Packaging", "path": "AGENTS.md", "start_line": 5, "end_line": 2, "issue": "x", "fix": "y"}]}, "end_line"),
        ({"verdict": "PASS", "coverage_summary": "ok", "findings": [{"severity": "Warning", "lens": "Security & Packaging", "path": "PR", "start_line": 3, "issue": "x", "fix": "y"}]}, "start_line=0"),
        ({"verdict": "PASS", "coverage_summary": "ok", "findings": [{"severity": "Blocker", "lens": "Security & Packaging", "path": "AGENTS.md", "start_line": 1, "issue": "x", "fix": "y"}]}, "Contradictory verdict"),
        ({"verdict": "FAIL", "coverage_summary": "ok", "findings": []}, "Contradictory verdict"),
    ):
        sub_bad, err_bad = validate_submission(bad_args, repo_root=repo, head_sha=head_sha, valid_paths=frozenset({"AGENTS.md"}))
        assert sub_bad is None and err_bad is not None and substr in err_bad, (bad_args, err_bad)

    # Defensive evaluate_verdict still fails closed on contradictory payloads.
    assert evaluate_verdict({"verdict": "PASS", "findings": [{"severity": "Blocker"}]})[0] is False
    assert evaluate_verdict({"verdict": "FAIL", "findings": []})[0] is False

    # Deep small-gate PR runs single-model (no Scout) at constant HIGH across all turns
    # and recovers in-loop when Turn 2 emits contradictory PASS+Blocker.
    seen_levels: list[str] = []
    judge_turn = 0

    def _multi(**kw: object) -> tuple[dict[str, object], str]:
        nonlocal judge_turn
        p = kw["payload"]
        assert isinstance(p, dict)
        ep = str(kw["endpoint"])
        assert "gemini-4-neon" in ep
        lvl = str(p["generationConfig"]["thinkingConfig"]["thinkingLevel"])
        judge_turn += 1
        seen_levels.append(f"t{judge_turn}:{lvl}")
        if judge_turn == 1:
            return _mk_resp([{"functionCall": {"id": "r1", "name": "read_file", "args": {"path": "AGENTS.md"}}}]), "t"
        if judge_turn == 2:
            return _mk_resp([{"functionCall": {"id": "s1", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "oops", "findings": [
                {"severity": "Blocker", "lens": "Gate Integrity & Self-Modification", "path": "AGENTS.md", "start_line": 1, "issue": "bad", "fix": "fix"},
            ]}}}]), "t"
        return _mk_resp([{"functionCall": {"id": "s2", "name": "submit_review", "args": {"verdict": "FAIL", "coverage_summary": "fixed", "findings": [
            {"severity": "Blocker", "lens": "Gate Integrity & Self-Modification", "path": "AGENTS.md", "start_line": 1, "issue": "bad", "fix": "fix"},
        ]}}}]), "t"

    with patch("checks.review.agent.call_vertex_ai", side_effect=_multi):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", token="t") == 1
    assert seen_levels == ["t1:HIGH", "t2:HIGH", "t3:HIGH"]

    # Paginated idempotency check in post_inline_pr_review catches existing review on page 2.
    class _PageResp(io.BytesIO):
        def __init__(self, body: bytes, link: str = "") -> None:
            super().__init__(body)
            self.headers: dict[str, str] = {"Link": link} if link else {}

    seen_urls: list[str] = []

    def _gh_pages(req: urllib.request.Request, timeout: int = 15) -> _PageResp:
        seen_urls.append(req.full_url)
        if "page=2" not in req.full_url:
            return _PageResp(b"[]", link='<https://api.github.com/repos/blankbits/forup/pulls/9/reviews?page=2>; rel="next"')
        return _PageResp(json.dumps([{"commit_id": head_sha, "body": f"{INLINE_REVIEW_MARKER}\nprev", "author_association": "OWNER"}]).encode("utf-8"))

    findings = [{"severity": "Blocker", "lens": "Gate Integrity & Self-Modification", "path": "AGENTS.md", "start_line": 1, "issue": "x", "fix": "y"}]
    with patch.object(urllib.request, "urlopen", side_effect=_gh_pages):
        assert post_inline_pr_review(repo_root=repo, repo_slug="blankbits/forup", pr_number=9, base_sha=init_sha, head_sha=head_sha, findings=findings, github_token="tok") is False
    assert len(seen_urls) == 2 and "page=2" in seen_urls[1]


def test_audit_edge_cases(tmp_path: Path) -> None:
    import time
    from types import SimpleNamespace

    from checks.review.git_tools import parse_numstat_z
    from checks.review.github import fetch_pr_comments
    from checks.review.render import MAX_CLEANUP_DISPLAY, escape_md_cell
    from checks.review.vertex import get_access_token

    # 1. Deadline clamping in call_vertex_ai (expired deadline + insufficient retry budget).
    with patch.object(urllib.request, "urlopen") as mu:
        with pytest.raises(TimeoutError, match="deadline"):
            call_vertex_ai(endpoint="https://x", token="t", payload={}, deadline=time.monotonic() - 1.0)
        mu.assert_not_called()

    def _http_503(req: urllib.request.Request, timeout: int = 10) -> io.BytesIO:
        raise urllib.error.HTTPError(req.full_url, 503, "busy", Message(), io.BytesIO(b"busy"))

    with (
        patch.object(urllib.request, "urlopen", side_effect=_http_503),
        patch("checks.review.vertex.retry_sleep_seconds", return_value=20.0),
        patch("checks.review.vertex.time.sleep") as msleep,
    ):
        with pytest.raises(RuntimeError, match="no budget to retry"):
            call_vertex_ai(endpoint="https://x", token="t", payload={}, deadline=time.monotonic() + 5.0)
        msleep.assert_not_called()

    # 2. Binary --numstat record parses with 0 added/deleted lines and computes weighted_churn.
    changed, adds, dels, renames, wchurn = parse_numstat_z("-\t-\tassets/logo.png\x003\t1\tapp.py\x00", DEFAULT_POLICY)
    assert changed == ["assets/logo.png", "app.py"] and (adds, dels, renames, wchurn) == (3, 1, {}, 4)

    # 3. Prepack byte-budget eviction & 4-backtick fence escaping + -O high-risk-first ordering on modified files.
    repo, init_sha = _init_repo(tmp_path)
    (repo / "apps" / "demo" / "tests").mkdir(parents=True, exist_ok=True)
    (repo / "apps" / "demo" / "tests" / "test_a.py").write_text("def test_a(): pass\n", encoding="utf-8")
    (repo / "README.md").write_text("# Base\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base extra files")
    order_base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "checkout", "-b", "feat/edge")
    (repo / "apps" / "demo" / "big.py").write_text("x = '" + ("a" * 300) + "'\n", encoding="utf-8")
    (repo / "apps" / "demo" / "small.py").write_text("s = '```md```'\n", encoding="utf-8")
    (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b + 1\n", encoding="utf-8")
    (repo / "apps" / "demo" / "tests" / "test_a.py").write_text("def test_a(): assert True\n", encoding="utf-8")
    (repo / "packages" / "core" / "util.py").write_text("U = 9\n", encoding="utf-8")
    (repo / "README.md").write_text("# Docs updated\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "mixed files")
    head_sha = _git(repo, "rev-parse", "HEAD")
    secs, cnt = prepack_changed_files(repo, head_sha, ["apps/demo/big.py", "apps/demo/small.py"], DEFAULT_POLICY, max_total_bytes=200)
    assert cnt == 1 and "small.py" in secs[0] and "````text" in secs[0]
    ctx = load_review_context(repo, order_base, head_sha, collect_diff_stats(repo, order_base, head_sha, DEFAULT_POLICY), "origin/main", DEFAULT_POLICY)
    pos_pkg = ctx.user_prompt.find("diff --git a/packages/core/util.py")
    pos_app = ctx.user_prompt.find("diff --git a/apps/demo/app.py")
    pos_tst = ctx.user_prompt.find("diff --git a/apps/demo/tests/test_a.py")
    pos_doc = ctx.user_prompt.find("diff --git a/README.md")
    assert 0 < pos_pkg < pos_app < pos_tst and pos_app < pos_doc

    # 4. MAX_CLEANUP_DISPLAY cap and markdown cell escaping.
    assert escape_md_cell("a|b\nc\r\nd") == "a\\|b c d"
    cleanups = [
        {"severity": "Cleanup", "lens": "Security & Packaging", "path": "PR", "start_line": 0, "end_line": 0, "issue": f"c{i}", "fix": "f"}
        for i in range(MAX_CLEANUP_DISPLAY + 2)
    ]
    warns = [{"severity": "Warning", "lens": "Security & Packaging", "path": "PR", "start_line": 0, "end_line": 0, "issue": "w1", "fix": "fw"}]
    md = format_report(
        {"verdict": "PASS", "coverage_summary": "ok", "findings": [*warns, *cleanups], "pre_existing_notes": []},
        True, [], tier_name="fast", model="gemini-helium", thinking_level="LOW",
        max_turns=4, base_sha=init_sha, head_sha=head_sha, elapsed_s=1.0, turns_used=1,
    )
    assert "w1" in md and "c0" in md and f"c{MAX_CLEANUP_DISPLAY - 1}" in md and f"| c{MAX_CLEANUP_DISPLAY} " not in md

    # 5. 60 KB comment truncation keeps trailing HMAC state block intact and verifiable.
    st = build_review_state(
        base_sha=init_sha, head_sha=head_sha, rubric_sha=compute_rubric_sha(repo, "origin/main"),
        passed=True, blockers=[], full_stats=collect_diff_stats(repo, init_sha, head_sha, DEFAULT_POLICY),
    )
    assert st is not None
    patched_bodies: list[str] = []

    class _PResp(io.BytesIO):
        def __init__(self, body: bytes, link: str = "") -> None:
            super().__init__(body)
            self.headers: dict[str, str] = {"Link": link} if link else {}

    def _gh_trunc(req: urllib.request.Request, timeout: int = 15) -> _PResp:
        if req.get_method() == "GET":
            return _PResp(b"[]")
        assert isinstance(req.data, bytes)
        patched_bodies.append(str(json.loads(req.data.decode("utf-8"))["body"]))
        return _PResp(b'{"id": 1}')

    with patch.object(urllib.request, "urlopen", side_effect=_gh_trunc):
        assert upsert_github_pr_comment(repo_slug="blankbits/forup", pr_number=5, body="X" * 70_000, github_token="sec", state=st) is True
    assert len(patched_bodies[0]) <= 60_000 and "… *(report truncated)*" in patched_bodies[0]
    assert verify_and_parse_state(patched_bodies[0], "sec") == st

    # 6. Multi-turn text-only nudging keeps toolConfig absent (preserves prefix cache) and nudges final turn.
    seen_cfgs: list[object] = []
    seen_last_user: list[str] = []
    t_resp = _mk_resp([{"text": "still thinking"}])
    ok_resp = _mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "done", "findings": []}}}])

    def _nudge_ai(**kw: object) -> tuple[dict[str, object], str]:
        p = kw["payload"]
        assert isinstance(p, dict)
        seen_cfgs.append(p.get("toolConfig"))
        last_parts = p["contents"][-1]["parts"]
        seen_last_user.append(" ".join(str(part.get("text", "")) for part in last_parts))
        if len(seen_cfgs) <= 2:
            return t_resp, "t"
        return ok_resp, "t"

    with patch("checks.review.agent.call_vertex_ai", side_effect=_nudge_ai):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=4, token="t") == 0
    assert all(cfg is None for cfg in seen_cfgs) and "submit_review" in seen_last_user[2]

    # Calling read_file on a force_submit turn disables reads and recovers on the grace turn.
    fs_turn = 0
    fs_seen_err: list[str] = []

    def _fs_read_ai(**kw: object) -> tuple[dict[str, object], str]:
        nonlocal fs_turn
        fs_turn += 1
        p = kw["payload"]
        assert isinstance(p, dict)
        assert p.get("toolConfig") is None
        if fs_turn == 1:
            return _mk_resp([{"functionCall": {"id": "r1", "name": "read_file", "args": {"path": "README.md"}}}]), "t"
        resp_obj = p["contents"][-1]["parts"][0]["functionResponse"]["response"]
        fs_seen_err.append(str(resp_obj.get("error", "")))
        return ok_resp, "t"

    with patch("checks.review.agent.call_vertex_ai", side_effect=_fs_read_ai):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=1, token="t") == 0
    assert fs_turn == 2 and "read tools are disabled" in fs_seen_err[0]

    # 7. get_access_token fallback chain: env -> metadata -> gcloud -> RuntimeError.
    with patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": "env-tok"}, clear=False):
        assert get_access_token() == "env-tok"
    with patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": ""}, clear=False), patch.object(urllib.request, "urlopen", return_value=_PResp(b'{"access_token": "meta-tok"}')):
        assert get_access_token() == "meta-tok"
    with patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": ""}, clear=False), patch.object(urllib.request, "urlopen", side_effect=OSError("no meta")), patch.object(subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="gc-tok\n")):
        assert get_access_token() == "gc-tok"
    with patch.dict("os.environ", {"FORUP_REVIEW_ACCESS_TOKEN": ""}, clear=False), patch.object(urllib.request, "urlopen", side_effect=OSError("no meta")), patch.object(subprocess, "run", return_value=SimpleNamespace(returncode=1, stdout="")):
        with pytest.raises(RuntimeError, match="access token"):
            get_access_token()

    # 8. fetch_pr_comments follows Link rel=next pagination.
    def _gh_comments(req: urllib.request.Request, timeout: int = 15) -> _PResp:
        if "page=2" not in req.full_url:
            return _PResp(json.dumps([{"id": 1}]).encode("utf-8"), link='<https://api.github.com/repos/blankbits/forup/issues/5/comments?page=2>; rel="next"')
        return _PResp(json.dumps([{"id": 2}]).encode("utf-8"))

    with patch.object(urllib.request, "urlopen", side_effect=_gh_comments):
        assert [c["id"] for c in fetch_pr_comments(repo_slug="blankbits/forup", pr_number=5, github_token="tok")] == [1, 2]


def test_eval_harness_offline() -> None:
    from types import SimpleNamespace

    from checks.eval_code_review import (
        extract_report_json,
        load_eval_cases,
        run_live_eval,
        run_offline_eval,
        run_smoke_eval,
    )

    cases = load_eval_cases()
    assert len(cases) == 14
    assert any(c["id"] == "web_dom_xss_innerhtml" for c in cases)
    assert all(c["id"] != "web_missing_sigterm_drain" for c in cases)
    assert run_offline_eval() == []
    assert run_live_eval(case_id="no_such_case") == 1
    parsed = extract_report_json('header\n```json\n{"verdict": "FAIL", "findings": []}\n```\n')
    assert parsed == {"verdict": "FAIL", "findings": []}
    assert extract_report_json("no json block here") is None

    # Mocked offline smoke eval: pass (0) verifying pure functionResponse nudge on Turn 2.
    def _mock_vertex(*, endpoint: str, token: str, payload: dict[str, object], **kw: object) -> tuple[dict[str, object], str]:
        contents = payload["contents"]
        assert isinstance(contents, list)
        if len(contents) == 1:
            return _mk_resp([{"functionCall": {"id": "r1", "name": "read_file", "args": {"path": "apps/demo/app.py"}}}]), token
        last_parts = contents[-1]["parts"]
        assert all("text" not in p for p in last_parts if isinstance(p, dict))
        fn_resp = last_parts[0]["functionResponse"]["response"]
        assert "final turn" in str(fn_resp.get("_review_note", ""))
        return _mk_resp([{"functionCall": {"id": "s1", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "ok", "findings": []}}}]), token

    sql_report = 'ok\n```json\n{"findings": [{"severity": "Blocker", "lens": "Correctness, Lifecycle & Regression Risk"}]}\n```\n'
    real_subproc = subprocess.run

    def _mock_subproc(cmd: list[str], *a: object, **kw: object) -> object:
        if any("ci_code_review.py" in str(arg) for arg in cmd):
            repo_arg = str(cmd[cmd.index("--repo-root") + 1])
            if "sql_interpolation_injection" in repo_arg:
                return SimpleNamespace(returncode=1, stdout=sql_report, stderr="")
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return real_subproc(cmd, *a, **kw)  # type: ignore[arg-type]

    seen_policy_files: list[bool] = []

    def _spy_exec(repo_root: Path, *a: object, **kw: object) -> tuple[dict[str, object], dict[str, object] | None]:
        seen_policy_files.append((repo_root / "checks" / "review_policy.json").is_file())
        return execute_tool_call(repo_root, *a, **kw)  # type: ignore[arg-type]

    with (
        patch("checks.eval_code_review.get_access_token", return_value="tok"),
        patch("checks.eval_code_review.call_vertex_ai", side_effect=_mock_vertex),
        patch("checks.eval_code_review.subprocess.run", side_effect=_mock_subproc),
        patch("checks.eval_code_review.execute_tool_call", side_effect=_spy_exec),
    ):
        assert run_smoke_eval(max_workers=2) == 0
    assert len(seen_policy_files) == 2 and all(seen_policy_files)

    def _mock_subproc_fail(cmd: list[str], *a: object, **kw: object) -> object:
        if any("ci_code_review.py" in str(arg) for arg in cmd):
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return real_subproc(cmd, *a, **kw)  # type: ignore[arg-type]

    with (
        patch("checks.eval_code_review.get_access_token", return_value="tok"),
        patch("checks.eval_code_review.call_vertex_ai", side_effect=_mock_vertex),
        patch("checks.eval_code_review.subprocess.run", side_effect=_mock_subproc_fail),
    ):
        assert run_smoke_eval(max_workers=2) == 1

    import tempfile

    from checks.eval_code_review import evaluate_case_offline

    with tempfile.TemporaryDirectory() as td:
        tmp_root = Path(td)
        for idx, bad_lens in enumerate(([], ["Not A Lens"])):
            bad_case = {
                "id": f"bad_lens_case_{idx}",
                "expected_tier": "fast",
                "expected_verdict": "FAIL",
                "expected_lens": bad_lens,
                "head_files": {"README.md": "hi\n"},
            }
            assert any("invalid expected_lens" in f for f in evaluate_case_offline(bad_case, tmp_root))


def test_final_turn_nudge_keeps_function_response_pure(tmp_path: Path) -> None:
    repo, _ = _init_repo(tmp_path)
    _git(repo, "checkout", "-b", "feat/nudge")
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-m", "readme")
    seen_tails: list[list[dict[str, object]]] = []
    resps = [
        _mk_resp([{"functionCall": {"id": "r1", "name": "read_file", "args": {"path": "README.md"}}}]),
        _mk_resp([{"functionCall": {"id": "s1", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "ok", "findings": []}}}]),
    ]

    def _cap(**kw: object) -> tuple[dict[str, object], str]:
        p = kw["payload"]
        assert isinstance(p, dict)
        seen_tails.append(json.loads(json.dumps(p["contents"][-1]["parts"])))
        return resps[len(seen_tails) - 1], "t"

    with patch("checks.review.agent.call_vertex_ai", side_effect=_cap):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref="HEAD", rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=2, token="t") == 0
    assert len(seen_tails) == 2
    assert all("text" not in part for part in seen_tails[1])
    fn_resp = seen_tails[1][0]["functionResponse"]
    assert isinstance(fn_resp, dict) and isinstance(fn_resp["response"], dict)
    assert "final turn" in str(fn_resp["response"].get("_review_note", ""))


def test_pr_a_p0_hardening(tmp_path: Path) -> None:
    import time

    from checks.eval_code_review import evaluate_case_offline
    from checks.review.agent import _path_exists_at_head
    from checks.review.context import extract_hunk_ranges, format_windowed_lines
    from checks.review.policy import is_high_risk_path

    repo, init_sha = _init_repo(tmp_path)

    # 1. Dockerfile.* high-risk glob + nested AGENTS.md invalidates compute_rubric_sha.
    assert is_high_risk_path("apps/demo/Dockerfile.ci-python", DEFAULT_POLICY)
    assert is_high_risk_path("checks/docker/Dockerfile.ci-biome", DEFAULT_POLICY)
    sha_before = compute_rubric_sha(repo, "")
    (repo / "apps" / "demo" / "AGENTS.md").write_text("# Updated demo rules\n", encoding="utf-8")
    sha_after = compute_rubric_sha(repo, "")
    assert sha_before != sha_after
    (repo / "apps" / "demo" / "AGENTS.md").write_text("# Demo rules\n", encoding="utf-8")
    _git(repo, "checkout", "-b", "feat/p0")
    (repo / "apps" / "demo" / "AGENTS.md").write_text("# Updated ref rules\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/AGENTS.md")
    _git(repo, "commit", "-m", "update nested AGENTS")
    ref_sha_after = _git(repo, "rev-parse", "HEAD")
    assert compute_rubric_sha(repo, init_sha) != compute_rubric_sha(repo, ref_sha_after)

    # 2. _path_exists_at_head rejects symlink 120000; validate_submission rejects out-of-range lines (deleted still OK).
    assert not _path_exists_at_head(repo, ref_sha_after, "apps/demo/escape.txt")
    assert _path_exists_at_head(repo, ref_sha_after, "apps/demo/app.py")
    sub_oob, err_oob = validate_submission(
        {"verdict": "PASS", "coverage_summary": "ok", "findings": [
            {"severity": "Warning", "lens": "Correctness, Lifecycle & Regression Risk", "path": "apps/demo/app.py", "start_line": 99, "end_line": 99, "issue": "oob", "fix": "fix"},
        ]},
        repo_root=repo, head_sha=ref_sha_after, valid_paths=frozenset({"apps/demo/app.py"}),
    )
    assert sub_oob is None and err_oob is not None and "length" in err_oob
    sub_end_oob, err_end_oob = validate_submission(
        {"verdict": "PASS", "coverage_summary": "ok", "findings": [
            {"severity": "Warning", "lens": "Correctness, Lifecycle & Regression Risk", "path": "apps/demo/app.py", "start_line": 1, "end_line": 50, "issue": "oob", "fix": "fix"},
        ]},
        repo_root=repo, head_sha=ref_sha_after, valid_paths=frozenset({"apps/demo/app.py"}),
    )
    assert sub_end_oob is None and err_end_oob is not None and "length" in err_end_oob

    # 3. extract_diff_hunk_lines resists column-0 "++ b/fake.py" (rendered as "+++ b/fake.py" in diff body) & supports -M renames.
    (repo / "apps" / "demo" / "spoof.py").write_text("s = '''\n++ b/fake.py\n'''\n", encoding="utf-8")
    _git(repo, "mv", "packages/core/util.py", "packages/core/util_moved.py")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "spoof and rename")
    spoof_sha = _git(repo, "rev-parse", "HEAD")
    hunks = extract_diff_hunk_lines(repo, ref_sha_after, spoof_sha, attr_source=ref_sha_after)
    assert "fake.py" not in hunks
    assert hunks.get("apps/demo/spoof.py") == [(1, 3)]

    # 4. tool_search_repo blocks newline-in-path lockbox files using NUL-first parsing.
    nl_dir = repo / "data" / "year=2025\n"
    nl_dir.mkdir(parents=True, exist_ok=True)
    (nl_dir / "leak.txt").write_text("LOCKBOX_NL_NEEDLE\n", encoding="utf-8")
    _git(repo, "add", "-f", "data/year=2025\n/leak.txt")
    _git(repo, "commit", "-m", "newline lockbox")
    nl_sha = _git(repo, "rev-parse", "HEAD")
    assert tool_search_repo(repo, nl_sha, {"pattern": "LOCKBOX_NL_NEEDLE"}, DEFAULT_POLICY)["match_count"] == 0

    # 5. parse_sse_response aborts with TimeoutError when deadline expires.
    with pytest.raises(TimeoutError, match="deadline"):
        parse_sse_response([b'data: {"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}\n'], deadline=time.monotonic() - 1.0)

    # 6. Multi-hunk extract_hunk_ranges + format_windowed_lines preserves edited lines across 4 widely spaced hunks on >600-line file.
    mh_file = repo / "apps" / "demo" / "multi_hunk.py"
    lines_700 = [f"L{i} = {i}" for i in range(1, 701)]
    mh_file.write_text("\n".join(lines_700) + "\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/multi_hunk.py")
    _git(repo, "commit", "-m", "add 700 line file")
    mh_base = _git(repo, "rev-parse", "HEAD")
    edited_700 = list(lines_700)
    for idx in (99, 259, 429, 619):
        edited_700[idx] = f"L{idx + 1} = 99999"
    mh_file.write_text("\n".join(edited_700) + "\n", encoding="utf-8")
    _git(repo, "add", "apps/demo/multi_hunk.py")
    _git(repo, "commit", "-m", "edit 4 spaced hunks")
    mh_head = _git(repo, "rev-parse", "HEAD")
    hunk_ranges = extract_hunk_ranges(repo, mh_base, mh_head, "apps/demo/multi_hunk.py", attr_source=mh_base)
    windowed, _ = format_windowed_lines(edited_700, hunk_ranges)
    for target in ("100: L100 = 99999", "260: L260 = 99999", "430: L430 = 99999", "620: L620 = 99999"):
        assert target in windowed

    # 7. force_submit mixed [read_file, submit_review], duplicate submit_review, and MALFORMED_FUNCTION_CALL recovery.
    ok_resp = _mk_resp([{"functionCall": {"name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "done", "findings": []}}}])

    mixed_fs = _mk_resp([
        {"functionCall": {"id": "r1", "name": "read_file", "args": {"path": "apps/demo/app.py"}}},
        {"functionCall": {"id": "s1", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "x", "findings": []}}},
    ])
    m_calls = 0
    def _mixed_fs_ai(**kw: object) -> tuple[dict[str, object], str]:
        nonlocal m_calls
        m_calls += 1
        return mixed_fs if m_calls == 1 else ok_resp, "t"
    with patch("checks.review.agent.call_vertex_ai", side_effect=_mixed_fs_ai), patch("checks.review.agent.execute_read_batch") as mock_rb:
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref=ref_sha_after, rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=1, token="t") == 0
        mock_rb.assert_not_called()
    assert m_calls == 2

    dup_fs = _mk_resp([
        {"functionCall": {"id": "s1", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "1", "findings": []}}},
        {"functionCall": {"id": "s2", "name": "submit_review", "args": {"verdict": "PASS", "coverage_summary": "2", "findings": []}}},
    ])
    d_calls = 0
    def _dup_fs_ai(**kw: object) -> tuple[dict[str, object], str]:
        nonlocal d_calls
        d_calls += 1
        return dup_fs if d_calls == 1 else ok_resp, "t"
    with patch("checks.review.agent.call_vertex_ai", side_effect=_dup_fs_ai):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref=ref_sha_after, rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=1, token="t") == 0
    assert d_calls == 2

    malformed: dict[str, object] = {"candidates": [{"finishReason": "MALFORMED_FUNCTION_CALL", "content": {"role": "model", "parts": []}}]}
    mf_calls = 0
    def _mf_ai(**kw: object) -> tuple[dict[str, object], str]:
        nonlocal mf_calls
        mf_calls += 1
        return malformed if mf_calls == 1 else ok_resp, "t"
    with patch("checks.review.agent.call_vertex_ai", side_effect=_mf_ai):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref=ref_sha_after, rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=1, token="t") == 0
    assert mf_calls == 2

    # 8. Post-LLM soft-deadline text-only response skips the "Use read-only tools" nudge and jumps to force_submit.
    seen_nudges: list[str] = []
    def _soft_dl_ai(**kw: object) -> tuple[dict[str, object], str]:
        p = kw["payload"]
        assert isinstance(p, dict)
        last_u = " ".join(str(part.get("text", "")) for part in p["contents"][-1]["parts"])
        seen_nudges.append(last_u)
        if len(seen_nudges) == 1:
            return _mk_resp([{"text": "thinking"}]), "t"
        return ok_resp, "t"
    with patch("checks.review.agent.call_vertex_ai", side_effect=_soft_dl_ai), patch("checks.review.agent.SOFT_DEADLINE_SECONDS", -1.0):
        assert run_review(repo_root=repo, base_ref="origin/main", head_ref=ref_sha_after, rubric_ref="origin/main", project="blankbits", location="global", max_turns_override=4, token="t") == 0
    assert "Call `submit_review` now" in seen_nudges[1]

    # 9. evaluate_case_offline validates expected_verdict & mirrors >30-file short_circuit_fail.
    bad_verdict_case = {"id": "bad_v", "expected_tier": "fast", "expected_verdict": "MAYBE", "head_files": {"README.md": "hi\n"}}
    assert any("invalid expected_verdict" in f for f in evaluate_case_offline(bad_verdict_case, tmp_path / "ev1"))
    oversized_case = {
        "id": "big_pr", "expected_tier": "short_circuit_fail", "expected_verdict": "FAIL",
        "head_files": {f"apps/demo/f{i}.py": "x = 1\n" for i in range(31)},
    }
    assert evaluate_case_offline(oversized_case, tmp_path / "ev2") == []

    # 10. cloudbuild.code-review.yaml uses GIT_CONFIG_COUNT=1 env auth, not argv -c extraheader.
    cb_rev = (REPO_ROOT / "cloudbuild.code-review.yaml").read_text(encoding="utf-8")
    assert "GIT_CONFIG_COUNT=1" in cb_rev
    assert "extraheader=AUTHORIZATION" not in cb_rev
    # Untrusted inline review from NONE must NOT suppress posting our real review.
    untrusted_idem = json.dumps([{"commit_id": spoof_sha, "body": f"{INLINE_REVIEW_MARKER}\nspoof", "author_association": "NONE"}]).encode("utf-8")
    posted_inline = False
    def _gh_untrusted(req: urllib.request.Request, timeout: int = 15) -> io.BytesIO:
        nonlocal posted_inline
        if req.get_method() == "GET":
            return io.BytesIO(untrusted_idem)
        posted_inline = True
        return io.BytesIO(b'{"id": 99}')
    findings = [{"severity": "Blocker", "lens": "Correctness, Lifecycle & Regression Risk", "path": "apps/demo/spoof.py", "start_line": 1, "issue": "x", "fix": "y"}]
    with patch.object(urllib.request, "urlopen", side_effect=_gh_untrusted):
        assert post_inline_pr_review(repo_root=repo, repo_slug="blankbits/forup", pr_number=9, base_sha=ref_sha_after, head_sha=spoof_sha, findings=findings, github_token="tok") is True
    assert posted_inline


def test_pr_b_speedups(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from checks.review.agent import _blob_line_count
    from checks.review.git_tools import MAX_BLOB_READ_BYTES

    mod = _load_mod()
    repo, init_sha = _init_repo(tmp_path)

    # Setup large datasets.yaml + sibling src/test files in base commit.
    cat_file = repo / CATALOG_PATH
    cat_file.parent.mkdir(parents=True, exist_ok=True)
    cat_file.write_text("".join(f"dataset_{i}: v1\n" for i in range(650)), encoding="utf-8")
    (repo / "apps" / "demo" / "src" / "demo").mkdir(parents=True, exist_ok=True)
    (repo / "apps" / "demo" / "src" / "demo" / "calc.py").write_text("def double(x: int) -> int:\n    return x * 2\n", encoding="utf-8")
    (repo / "apps" / "demo" / "tests").mkdir(parents=True, exist_ok=True)
    (repo / "apps" / "demo" / "tests" / "test_calc.py").write_text("def test_double(): assert True\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base catalog and calc")
    base_sha = _git(repo, "rev-parse", "HEAD")

    # 1. Docs, tests, and checks/eval_* mentioning datasets.yaml must NOT inject 42 KB datasets.yaml.
    _git(repo, "checkout", "-b", "feat/doc-cat", base_sha)
    (repo / "docs").mkdir(exist_ok=True)
    (repo / "docs" / "notes.md").write_text("See datasets.yaml for details.\n", encoding="utf-8")
    (repo / "apps" / "demo" / "tests" / "test_calc.py").write_text("REF = 'datasets.yaml'\n", encoding="utf-8")
    (repo / "checks").mkdir(exist_ok=True)
    (repo / "checks" / "eval_sample.py").write_text("DOC = 'datasets.yaml'\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "docs and tests mention catalog")
    doc_sha = _git(repo, "rev-parse", "HEAD")
    doc_ctx = load_review_context(repo, base_sha, doc_sha, collect_diff_stats(repo, base_sha, doc_sha, DEFAULT_POLICY), "origin/main", DEFAULT_POLICY)
    assert "dataset_649: v1" not in doc_ctx.user_prompt
    # New-file diff dedup: newly added small file is omitted from inline diff and pre-packed in full.
    assert "[New file(s) omitted from inline diff; full contents pre-packed below:" in doc_ctx.user_prompt
    assert "diff --git a/docs/notes.md" not in doc_ctx.user_prompt
    assert "#### `docs/notes.md`" in doc_ctx.user_prompt

    # 2. Root AGENTS.md skipped from prepack; sibling test auto-prepacked for changed src module.
    _git(repo, "checkout", "-b", "feat/sibling", base_sha)
    (repo / "AGENTS.md").write_text("# Updated root\n", encoding="utf-8")
    (repo / "apps" / "demo" / "src" / "demo" / "calc.py").write_text("def double(x: int) -> int:\n    return x + x\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "edit root AGENTS and calc")
    sib_sha = _git(repo, "rev-parse", "HEAD")
    sib_ctx = load_review_context(repo, base_sha, sib_sha, collect_diff_stats(repo, base_sha, sib_sha, DEFAULT_POLICY), "origin/main", DEFAULT_POLICY)
    assert "#### `AGENTS.md`" not in sib_ctx.user_prompt
    assert "#### `apps/demo/tests/test_calc.py`" in sib_ctx.user_prompt

    # 3. Superseded-head early exit skips Vertex AI and token fetch completely.
    class _MetaResp(io.BytesIO):
        def __init__(self, body: bytes) -> None:
            super().__init__(body)
            self.headers: dict[str, str] = {}

    def _gh_sup(req: urllib.request.Request, timeout: int = 15) -> _MetaResp:
        if "/pulls/" in req.full_url:
            return _MetaResp(json.dumps({"title": "T", "body": "B", "head": {"sha": "f" * 40}}).encode())
        return _MetaResp(b"[]")

    with (
        patch.dict("os.environ", {"GITHUB_REVIEW_TOKEN": "tok"}),
        patch.object(urllib.request, "urlopen", side_effect=_gh_sup),
        patch("checks.review.agent.get_access_token", side_effect=RuntimeError("should not await")),
        patch("checks.review.agent.call_vertex_ai") as mock_ai,
    ):
        assert run_review(repo_root=repo, base_ref=base_sha, head_ref=sib_sha, rubric_ref="origin/main", project="blankbits", location="global", pr_number=12) == 1
        mock_ai.assert_not_called()
    assert '"event": "review_superseded"' in capsys.readouterr().err

    # 4. --preflight returns fast local JSON for ready, generated-only, and oversized PRs with 0 LLM calls.
    capsys.readouterr()
    with patch("checks.review.agent.call_vertex_ai") as mock_ai:
        rc_ok = mod.main(["--preflight", "--repo-root", str(repo), "--base-ref", base_sha, "--pr-sha", sib_sha, "--rubric-ref", "origin/main"])
        mock_ai.assert_not_called()
    assert rc_ok == 0
    pf = json.loads(capsys.readouterr().out)
    assert pf["ok"] is True and pf["tier"] == "deep" and pf["thinking_level"] == "HIGH" and pf["est_prompt_tokens"] > 0 and pf["prepacked_files"] >= 2
    rc_big = mod.main(["--preflight", "--repo-root", str(repo), "--base-ref", base_sha, "--pr-sha", sib_sha, "--rubric-ref", "origin/main", "--max-files", "1"])
    pf_big = json.loads(capsys.readouterr().out)
    assert rc_big == 1 and pf_big["reason"] == "size_cap_exceeded" and pf_big["max_turns"] == 0
    _git(repo, "checkout", "-b", "feat/pf-gen", base_sha)
    (repo / "uv.lock").write_text("v=2\n", encoding="utf-8")
    _git(repo, "add", "uv.lock")
    _git(repo, "commit", "-m", "lock only")
    gen_sha = _git(repo, "rev-parse", "HEAD")
    rc_gen = mod.main(["--preflight", "--repo-root", str(repo), "--base-ref", base_sha, "--pr-sha", gen_sha, "--rubric-ref", "origin/main"])
    pf_gen = json.loads(capsys.readouterr().out)
    assert rc_gen == 0 and pf_gen["tier"] == "short_circuit_pass" and pf_gen["max_turns"] == 0

    # 5. _blob_line_count enforces MAX_BLOB_READ_BYTES before calling git show.
    oversize_tree = f"100644 blob {'a' * 40} {MAX_BLOB_READ_BYTES + 1}\tapps/demo/big.txt\x00"
    with (
        patch("checks.review.agent.run_git", return_value=(0, oversize_tree, "")),
        patch("checks.review.agent.run_git_bytes") as mock_show,
    ):
        assert _blob_line_count(repo, init_sha, "apps/demo/big.txt") is None
        mock_show.assert_not_called()

    # 6. cloudbuild.code-review.yaml streamlines fetch (--depth=50, no --deepen=200) and unsets GIT_CONFIG_*.
    cb_rev = (REPO_ROOT / "cloudbuild.code-review.yaml").read_text(encoding="utf-8")
    assert "--depth=50" in cb_rev and "--deepen=200" not in cb_rev
    assert "unset GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0" in cb_rev


def test_generated_rename_bypass_and_delta_blocker_hardening(tmp_path: Path) -> None:
    assert (REPO_ROOT / "checks" / "test_repo_invariants.py").is_file()
    policy = load_review_policy(REPO_ROOT, "")

    # 1. generated_globs are anchored strictly to CI-verified lockfiles/catalog.
    assert not any(rx.match("apps/tmp/bun.lock") for rx in policy.generated_res)
    assert any(rx.match("apps/price-chart/bun.lock") for rx in policy.generated_res)
    assert any(rx.match("apps/price-ladder-viewer/bun.lock") for rx in policy.generated_res)
    assert not any(rx.match("apps/tmp/uv.lock") for rx in policy.generated_res)
    assert any(rx.match("uv.lock") for rx in policy.generated_res)

    # 2. Renaming a gate file to a verified lockfile stays non-generated and triggers deep HIGH gate review.
    repo, init_sha = _init_repo(tmp_path)
    (repo / "checks").mkdir()
    (repo / "checks" / "test_repo_invariants.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
    (repo / "apps" / "price-chart").mkdir(parents=True, exist_ok=True)
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "add invariant")
    base_sha = _git(repo, "rev-parse", "HEAD")

    _git(repo, "checkout", "-b", "feat/rename-bypass")
    _git(repo, "mv", "checks/test_repo_invariants.py", "apps/price-chart/bun.lock")
    _git(repo, "commit", "-m", "rename gate to lockfile")
    head_sha = _git(repo, "rev-parse", "HEAD")

    stats = collect_diff_stats(repo, base_sha, head_sha, policy)
    assert "apps/price-chart/bun.lock" in stats.non_generated_files
    with patch.dict("os.environ", {"FORUP_REVIEW_MODEL": "", "FORUP_REVIEW_THINKING_LEVEL": ""}):
        tier = select_review_tier(stats, policy)
    assert (tier.name, tier.model, tier.thinking_level) == ("deep", "gemini-4-neon", "HIGH")

    # 3. Delta review falls back to full review if an unresolved high-risk/gate prior blocker is untouched.
    _git(repo, "checkout", "-b", "feat/delta-blocker", base_sha)
    (repo / "apps" / "demo" / "app.py").write_text("x = 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "c1")
    h1 = _git(repo, "rev-parse", "HEAD")
    (repo / "README.md").write_text("docs update\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "c2")
    h2 = _git(repo, "rev-parse", "HEAD")

    rubric_sha = compute_rubric_sha(repo, base_sha)
    gate_blocker = [{"severity": "Blocker", "lens": "Gate Integrity & Self-Modification", "path": "checks/test_repo_invariants.py", "location": "checks/test_repo_invariants.py:1", "issue": "bad", "fix": "fix"}]
    prior_stats = DiffStatSummary(["checks/test_repo_invariants.py", "apps/demo/app.py"], ["checks/test_repo_invariants.py", "apps/demo/app.py"], 5, 0, "")
    state = build_review_state(
        base_sha=base_sha,
        head_sha=h1,
        rubric_sha=rubric_sha,
        passed=False,
        blockers=gate_blocker,
        full_stats=prior_stats,
        full_tier="deep",
        cumulative_churn=5,
    )
    assert state is not None
    signed_gate = f"{PR_COMMENT_MARKER}\n{encode_state_comment(state, 'secret-tok')}"
    comments = [{"id": 1, "body": signed_gate, "author_association": "OWNER"}]
    assert (
        try_load_delta_review(
            repo_root=repo,
            base_sha=base_sha,
            head_sha=h2,
            rubric_sha=rubric_sha,
            existing_comments=comments,
            github_token="secret-tok",
            full_tier="deep",
            policy=policy,
        )
        is None
    )

    # 4. select_delta_tier keeps deep model (and HIGH for gate paths) when remediating prior blockers even with small churn.
    small_hr = DiffStatSummary(["packages/forup-lake/src/storage.py"], ["packages/forup-lake/src/storage.py"], 5, 2, "")
    hr_blocker = [{"path": "packages/forup-lake/src/storage.py", "location": "packages/forup-lake/src/storage.py:10", "issue": "bad", "fix": "fix"}]
    small_gate = DiffStatSummary(["README.md"], ["README.md"], 1, 1, "")
    with patch.dict("os.environ", {"FORUP_REVIEW_MODEL": "", "FORUP_REVIEW_THINKING_LEVEL": ""}):
        t_hr_no_blk = select_delta_tier(small_hr, policy)
        t_hr_blk = select_delta_tier(small_hr, policy, prior_blockers=hr_blocker)
        t_gate_blk = select_delta_tier(small_gate, policy, prior_blockers=gate_blocker)
    assert t_hr_no_blk.model == "gemini-helium"
    assert (t_hr_blk.model, t_hr_blk.thinking_level) == ("gemini-4-neon", "MEDIUM")
    assert (t_gate_blk.model, t_gate_blk.thinking_level) == ("gemini-4-neon", "HIGH")


def test_extract_blocker_path() -> None:
    from checks.review.github import extract_blocker_path

    assert extract_blocker_path({"path": " apps/refdata/src/splits.py ", "location": "ignored:1"}) == "apps/refdata/src/splits.py"
    assert extract_blocker_path({"location": "checks/review/github.py:315-323"}) == "checks/review/github.py"
    assert extract_blocker_path({"path": "PR"}) == ""
    assert extract_blocker_path({"location": "PR"}) == ""
    assert extract_blocker_path({"location": "PR:12"}) == ""
    assert extract_blocker_path({}) == ""
    assert extract_blocker_path("not-a-dict") == ""
