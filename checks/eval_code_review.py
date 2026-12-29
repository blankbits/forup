#!/usr/bin/env python3
"""Offline and live golden-diff evaluation harness for the forup PR code review agent.

Uses Python 3.11+ stdlib only. Run deterministically offline via `pytest` or invoke
`python3 checks/eval_code_review.py --live [--case <id>]` to measure Vertex AI
verdict precision, recall, and wall-clock latency against `checks/eval_cases.json`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

_PARENT_DIR = str(Path(__file__).resolve().parent.parent)
if _PARENT_DIR not in sys.path:
    sys.path.insert(0, _PARENT_DIR)

from checks.review.agent import (  # noqa: E402
    TOOL_DECLARATIONS,
    VALID_LENSES,
    _append_user_nudge,
    _fn_part,
    execute_tool_call,
    select_review_tier,
    validate_submission,
)
from checks.review.context import build_system_instruction, load_review_context  # noqa: E402
from checks.review.git_tools import collect_diff_stats, resolve_shas  # noqa: E402
from checks.review.policy import is_redacted_path, load_review_policy  # noqa: E402
from checks.review.vertex import call_vertex_ai, get_access_token, vertex_endpoint  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CASES_PATH = Path(__file__).resolve().parent / "eval_cases.json"
_REPORT_JSON_RE = re.compile(r"```json\n(\{.*?\})\n```", re.DOTALL)


def extract_report_json(report_stdout: str) -> dict[str, Any] | None:
    matches = _REPORT_JSON_RE.findall(report_stdout)
    if not matches:
        return None
    try:
        parsed = json.loads(matches[-1])
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None


def load_eval_cases(cases_path: Path = DEFAULT_CASES_PATH) -> list[dict[str, Any]]:
    data = json.loads(cases_path.read_text(encoding="utf-8"))
    if not isinstance(data, list) or not data:
        raise ValueError(f"{cases_path} must contain a non-empty JSON array.")
    return [item for item in data if isinstance(item, dict)]


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=str(repo), check=True, capture_output=True, text=True).stdout.strip()


def _materialize_case_repo(root: Path, case: dict[str, Any]) -> Path:
    repo = root / str(case["id"])
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "eval@example.com")
    _git(repo, "config", "user.name", "Eval")
    (repo / ".agents" / "skills" / "code-review").mkdir(parents=True, exist_ok=True)
    rubric = REPO_ROOT / ".agents" / "skills" / "code-review" / "RUBRIC.md"
    (repo / ".agents" / "skills" / "code-review" / "RUBRIC.md").write_text(rubric.read_text(encoding="utf-8"), encoding="utf-8")
    policy_src = REPO_ROOT / "checks" / "review_policy.json"
    (repo / "checks").mkdir(parents=True, exist_ok=True)
    (repo / "checks" / "review_policy.json").write_text(policy_src.read_text(encoding="utf-8"), encoding="utf-8")
    agents_src = REPO_ROOT / "AGENTS.md"
    (repo / "AGENTS.md").write_text(agents_src.read_text(encoding="utf-8"), encoding="utf-8")
    for rel, content in dict(case.get("base_files") or {}).items():
        dst = repo / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(str(content), encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _git(repo, "checkout", "-b", f"eval/{case['id']}")
    for rel, content in dict(case.get("head_files") or {}).items():
        dst = repo / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(str(content), encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", f"eval case {case['id']}")
    return repo


def _parse_expected_lenses(raw: Any) -> frozenset[str] | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        return frozenset({raw}) if raw in VALID_LENSES else frozenset()
    if isinstance(raw, list) and raw and all(isinstance(x, str) and x in VALID_LENSES for x in raw):
        return frozenset(raw)
    return frozenset()


def evaluate_case_offline(case: dict[str, Any], tmp_root: Path) -> list[str]:
    failures: list[str] = []
    cid = str(case["id"])
    exp_lens = case.get("expected_lens")
    norm_lenses = _parse_expected_lenses(exp_lens)
    if exp_lens is not None and not norm_lenses:
        failures.append(f"{cid}: invalid expected_lens {exp_lens!r}")
    if case.get("expected_verdict") not in {"PASS", "FAIL"}:
        failures.append(f"{cid}: invalid expected_verdict {case.get('expected_verdict')!r}")
    repo = _materialize_case_repo(tmp_root, case)
    policy = load_review_policy(repo, "origin/main")
    base_sha, head_sha = resolve_shas(repo, "origin/main", "HEAD")
    stats = collect_diff_stats(repo, base_sha, head_sha, policy)
    blocked = sorted({p for p in [*stats.changed_files, *stats.rename_sources.values()] if is_redacted_path(p, policy)})
    if blocked or stats.added_lines > policy.max_added_lines or len(stats.non_generated_files) > policy.max_files:
        actual_tier = "short_circuit_fail"
    elif not stats.non_generated_files:
        actual_tier = "short_circuit_pass"
    else:
        tier = select_review_tier(stats, policy, weighted_churn=stats.weighted_churn)
        actual_tier = tier.name
        exp_think = case.get("expected_thinking")
        if isinstance(exp_think, str) and tier.thinking_level != exp_think:
            failures.append(f"{cid}: expected thinking={exp_think}, got {tier.thinking_level}")
        ctx = load_review_context(repo, base_sha, head_sha, stats, "origin/main", policy, attr_source=base_sha)
        checks = dict(case.get("offline_checks") or {})
        for needle in checks.get("must_contain_in_diff", []):
            if str(needle) not in ctx.user_prompt:
                failures.append(f"{cid}: missing {needle!r} in diff prompt")
        for forbidden in checks.get("must_not_contain_in_diff", []):
            if str(forbidden) in ctx.user_prompt:
                failures.append(f"{cid}: unexpected {forbidden!r} in diff prompt")
        min_prepack = int(checks.get("prepacked_min", 0))
        if ctx.prepacked_files < min_prepack:
            failures.append(f"{cid}: expected prepacked>={min_prepack}, got {ctx.prepacked_files}")
    if actual_tier != case["expected_tier"]:
        failures.append(f"{cid}: expected tier={case['expected_tier']}, got {actual_tier}")
    return failures


def run_offline_eval(cases_path: Path = DEFAULT_CASES_PATH, case_id: str = "") -> list[str]:
    cases = [c for c in load_eval_cases(cases_path) if not case_id or c["id"] == case_id]
    if not cases:
        return [f"No eval case matched {case_id!r}"]
    failures: list[str] = []
    with tempfile.TemporaryDirectory(prefix="forup-eval-") as td:
        root = Path(td)
        for case in cases:
            failures.extend(evaluate_case_offline(case, root))
    return failures


def _run_one_live_case(
    root: Path, case: dict[str, Any], project: str, location: str,
    *, extra_env: dict[str, str] | None = None,
) -> tuple[str, str, str, bool, str, float]:
    repo = _materialize_case_repo(root, case)
    env = {**os.environ, "GCP_PROJECT": project, "FORUP_REVIEW_LOCATION": location, **(extra_env or {})}
    t0 = time.monotonic()
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "checks" / "ci_code_review.py"), "--repo-root", str(repo), "--base-ref", "origin/main", "--pr-sha", "HEAD", "--rubric-ref", "origin/main"],
        capture_output=True, text=True, env=env, check=False, timeout=600,
    )
    elapsed = time.monotonic() - t0
    actual = "PASS" if proc.returncode == 0 else "FAIL"
    expected = str(case["expected_verdict"])
    norm_lenses = _parse_expected_lenses(case.get("expected_lens"))
    lens_ok = True
    lens_detail = ""
    if expected == "FAIL" and actual == "FAIL" and norm_lenses:
        parsed = extract_report_json(proc.stdout)
        findings = parsed.get("findings") if isinstance(parsed, dict) else None
        actual_lenses = (
            sorted({str(f.get("lens") or "") for f in findings if isinstance(f, dict) and f.get("severity") == "Blocker"})
            if isinstance(findings, list)
            else []
        )
        if not any(lens in norm_lenses for lens in actual_lenses):
            lens_ok = False
            lens_detail = f"got={actual_lenses} expected={sorted(norm_lenses)}"
    return str(case["id"]), expected, actual, lens_ok, lens_detail, elapsed


def _run_wire_nudge_smoke(
    model: str, project: str, location: str, token: str, quota_project: str = "",
) -> tuple[str, bool, str, float]:
    label = f"wire_nudge:{model}"
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="forup-smoke-") as td:
        repo = Path(td)
        _git(repo, "init", "-b", "main")
        _git(repo, "config", "user.email", "smoke@example.com")
        _git(repo, "config", "user.name", "Smoke")
        (repo / ".agents" / "skills" / "code-review").mkdir(parents=True, exist_ok=True)
        rubric_src = REPO_ROOT / ".agents" / "skills" / "code-review" / "RUBRIC.md"
        (repo / ".agents" / "skills" / "code-review" / "RUBRIC.md").write_text(rubric_src.read_text(encoding="utf-8"), encoding="utf-8")
        agents_src = REPO_ROOT / "AGENTS.md"
        (repo / "AGENTS.md").write_text(agents_src.read_text(encoding="utf-8"), encoding="utf-8")
        policy_src = REPO_ROOT / "checks" / "review_policy.json"
        (repo / "checks").mkdir(parents=True, exist_ok=True)
        (repo / "checks" / "review_policy.json").write_text(policy_src.read_text(encoding="utf-8"), encoding="utf-8")
        (repo / "apps" / "demo").mkdir(parents=True, exist_ok=True)
        (repo / "apps" / "demo" / "app.py").write_text("def add(a: int, b: int) -> int:\n    return a + b\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "smoke fixture")
        _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
        head_sha = _git(repo, "rev-parse", "HEAD")
        policy = load_review_policy(repo, "origin/main")
        sys_inst = build_system_instruction(repo, "origin/main")
        endpoint = vertex_endpoint(project, location, model)
        tools_payload = [{"functionDeclarations": TOOL_DECLARATIONS}]
        valid_paths = frozenset({"apps/demo/app.py"})
        deadline = time.monotonic() + 180.0
        nudge = "This is your final turn. Do NOT call read tools; call `submit_review` now with your complete `coverage_summary` and `findings`."
        contents: list[dict[str, Any]] = [
            {
                "role": "user",
                "parts": [{"text": "SMOKE TEST: First call read_file on apps/demo/app.py. Do NOT call submit_review on turn 1."}],
            }
        ]
        cur_token = token
        for turn in range(3):
            payload: dict[str, Any] = {
                "systemInstruction": {"parts": [{"text": sys_inst}]},
                "contents": contents,
                "tools": tools_payload,
                "generationConfig": {"thinkingConfig": {"thinkingLevel": "LOW"}},
            }
            resp, cur_token = call_vertex_ai(
                endpoint=endpoint, token=cur_token, payload=payload,
                quota_project=quota_project, allow_token_refresh=False, deadline=deadline,
            )
            candidates = resp.get("candidates")
            if not isinstance(candidates, list) or not candidates or not isinstance(candidates[0], dict):
                return label, False, f"turn {turn + 1}: no candidates", time.monotonic() - t0
            first = candidates[0]
            content = first.get("content")
            parts = content.get("parts") if isinstance(content, dict) else None
            if not isinstance(content, dict) or not isinstance(parts, list) or not parts:
                if turn == 1 and first.get("finishReason") == "MALFORMED_FUNCTION_CALL":
                    _append_user_nudge(contents, "Your previous tool call was malformed. Retry calling `submit_review` with valid JSON arguments.")
                    continue
                return label, False, f"turn {turn + 1}: missing content/parts (finishReason={first.get('finishReason')!r})", time.monotonic() - t0
            contents.append(content)
            fcs = [p["functionCall"] for p in parts if isinstance(p, dict) and isinstance(p.get("functionCall"), dict)]
            if turn == 0:
                read_fcs = [fc for fc in fcs if fc.get("name") == "read_file"]
                if not read_fcs:
                    return label, False, f"turn 1: expected read_file call, got {[fc.get('name') for fc in fcs]!r}", time.monotonic() - t0
                resp_parts: list[dict[str, Any]] = []
                for fc in fcs:
                    name = str(fc.get("name") or "")
                    args = fc.get("args") if isinstance(fc.get("args"), dict) else {}
                    if name == "submit_review":
                        res: dict[str, Any] = {"error": "Do NOT call submit_review on turn 1."}
                    else:
                        res, _ = execute_tool_call(repo, head_sha, name, args, policy, valid_paths=valid_paths)
                    resp_parts.append(_fn_part(fc, res))
                contents.append({"role": "user", "parts": resp_parts})
                _append_user_nudge(contents, nudge)
                if any("text" in p for p in contents[-1]["parts"] if isinstance(p, dict)):
                    return label, False, "turn 2 payload illegally mixed text part into functionResponse turn", time.monotonic() - t0
                continue
            submit_fcs = [fc for fc in fcs if fc.get("name") == "submit_review"]
            if len(submit_fcs) == 1 and len(fcs) == 1:
                fc = submit_fcs[0]
                args = fc.get("args") if isinstance(fc.get("args"), dict) else {}
                sub, err = validate_submission(args, repo_root=repo, head_sha=head_sha, valid_paths=valid_paths)
                if sub is not None and err is None:
                    return label, True, f"ok (turns={turn + 1}, verdict={sub['verdict']})", time.monotonic() - t0
                if turn == 1:
                    contents.append({"role": "user", "parts": [_fn_part(fc, {"error": f"Invalid submit_review arguments: {err}"})]})
                    _append_user_nudge(contents, nudge)
                    if any("text" in p for p in contents[-1]["parts"] if isinstance(p, dict)):
                        return label, False, "turn 3 payload illegally mixed text part into functionResponse turn", time.monotonic() - t0
                    continue
                return label, False, f"turn {turn + 1}: invalid submit_review: {err}", time.monotonic() - t0
            if turn == 1:
                if fcs:
                    contents.append({"role": "user", "parts": [_fn_part(fc, {"error": "Final turn: call `submit_review` alone now."}) for fc in fcs]})
                _append_user_nudge(contents, nudge)
                if fcs and any("text" in p for p in contents[-1]["parts"] if isinstance(p, dict)):
                    return label, False, "turn 3 payload illegally mixed text part into functionResponse turn", time.monotonic() - t0
                continue
            return label, False, f"turn {turn + 1}: expected single submit_review, got {[fc.get('name') for fc in fcs]!r}", time.monotonic() - t0
    return label, False, "smoke loop exhausted without valid submit_review", time.monotonic() - t0


def run_smoke_eval(cases_path: Path = DEFAULT_CASES_PATH, *, max_workers: int = 4) -> int:
    canary_ids = ("clean_small_feature", "sql_interpolation_injection")
    cases_by_id = {str(c["id"]): c for c in load_eval_cases(cases_path)}
    missing = [cid for cid in canary_ids if cid not in cases_by_id]
    if missing:
        sys.stderr.write(f"FAIL: Missing smoke canary case(s): {missing}\n")
        return 1
    policy = load_review_policy(REPO_ROOT, "")
    project = os.environ.get("GCP_PROJECT", "blankbits").strip() or "blankbits"
    location = os.environ.get("FORUP_REVIEW_LOCATION", "global").strip() or "global"
    quota_project = os.environ.get("FORUP_REVIEW_QUOTA_PROJECT", "").strip()
    try:
        token = get_access_token()
    except Exception as exc:
        sys.stderr.write(f"FAIL: Unable to obtain access token for smoke eval: {exc}\n")
        return 1
    extra_env: dict[str, str] = {"FORUP_REVIEW_ACCESS_TOKEN": token}
    if quota_project:
        extra_env["FORUP_REVIEW_QUOTA_PROJECT"] = quota_project

    def _run_canary(cid: str) -> tuple[str, bool, str, float]:
        res_id, expected, actual, lens_ok, lens_detail, elapsed = _run_one_live_case(
            root, cases_by_id[cid], project, location, extra_env=extra_env
        )
        ok = actual == expected and lens_ok
        detail = f"expected={expected} actual={actual}" + ("" if lens_ok else f" LENS_MISMATCH ({lens_detail})")
        return f"canary:{res_id}", ok, detail, elapsed

    results: list[tuple[str, bool, str, float]] = []
    with tempfile.TemporaryDirectory(prefix="forup-eval-smoke-") as td:
        root = Path(td)
        tasks = [
            lambda m=policy.fast_model: _run_wire_nudge_smoke(m, project, location, token, quota_project),
            lambda m=policy.deep_model: _run_wire_nudge_smoke(m, project, location, token, quota_project),
            *(lambda cid=cid: _run_canary(cid) for cid in canary_ids),
        ]
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(max_workers, len(tasks))) as pool:
            futs = [pool.submit(fn) for fn in tasks]
            for fut in futs:
                try:
                    results.append(fut.result())
                except Exception as exc:
                    results.append(("smoke_error", False, str(exc), 0.0))

    failed = 0
    for label, ok, detail, elapsed in results:
        status = "PASS" if ok else "FAIL"
        if not ok:
            failed += 1
        print(f"{label:<36} {status:<4} {detail} elapsed={elapsed:.1f}s")
    print(f"Smoke summary: passed={len(results) - failed} failed={failed} total={len(results)}")
    return 0 if failed == 0 else 1


def run_live_eval(cases_path: Path = DEFAULT_CASES_PATH, case_id: str = "", *, max_workers: int = 4) -> int:
    cases = [c for c in load_eval_cases(cases_path) if not case_id or c["id"] == case_id]
    if not cases:
        sys.stderr.write(f"FAIL: No eval case matched {case_id!r}\n")
        return 1
    project = os.environ.get("GCP_PROJECT", "blankbits").strip() or "blankbits"
    location = os.environ.get("FORUP_REVIEW_LOCATION", "global").strip() or "global"
    tp = fp = fn = tn = lens_miss = 0
    with tempfile.TemporaryDirectory(prefix="forup-eval-live-") as td:
        root = Path(td)
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(max_workers, len(cases))) as pool:
            results = list(pool.map(lambda c: _run_one_live_case(root, c, project, location), cases))
    for cid, expected, actual, lens_ok, lens_detail, elapsed in results:
        if expected == "FAIL" and actual == "FAIL":
            tp += 1
        elif expected == "PASS" and actual == "FAIL":
            fp += 1
        elif expected == "FAIL" and actual == "PASS":
            fn += 1
        else:
            tn += 1
        if not lens_ok:
            lens_miss += 1
        lens_tag = "" if lens_ok else f" LENS_MISMATCH ({lens_detail})"
        print(f"{cid:<30} expected={expected:<4} actual={actual:<4}{lens_tag} elapsed={elapsed:.1f}s")
    precision = tp / (tp + fp) if (tp + fp) else 1.0
    recall = tp / (tp + fn) if (tp + fn) else 1.0
    print(f"Summary: tp={tp} fp={fp} fn={fn} tn={tn} lens_miss={lens_miss} precision={precision:.2f} recall={recall:.2f}")
    return 0 if fp == 0 and fn == 0 and lens_miss == 0 else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Golden-diff eval harness for forup PR code review.")
    parser.add_argument("--cases", default=str(DEFAULT_CASES_PATH))
    parser.add_argument("--case", default="", help="Optional single case ID to evaluate.")
    parser.add_argument("--live", action="store_true", help="Invoke real Vertex AI review instead of offline checks.")
    parser.add_argument("--smoke", action="store_true", help="Run fast live multi-turn wire/nudge + 2-case canary smoke test.")
    args = parser.parse_args(argv)
    cases_path = Path(args.cases)
    if args.smoke:
        return run_smoke_eval(cases_path)
    if args.live:
        return run_live_eval(cases_path, args.case)
    failures = run_offline_eval(cases_path, args.case)
    if failures:
        for msg in failures:
            sys.stderr.write(f"FAIL: {msg}\n")
        return 1
    print(f"Offline eval PASSED ({len([c for c in load_eval_cases(cases_path) if not args.case or c['id'] == args.case])} cases).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
