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

from checks.review.agent import VALID_LENSES, select_review_tier  # noqa: E402
from checks.review.context import load_review_context  # noqa: E402
from checks.review.git_tools import collect_diff_stats, resolve_shas  # noqa: E402
from checks.review.policy import is_redacted_path, load_review_policy  # noqa: E402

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


def evaluate_case_offline(case: dict[str, Any], tmp_root: Path) -> list[str]:
    failures: list[str] = []
    cid = str(case["id"])
    exp_lens = case.get("expected_lens")
    if exp_lens is not None and (not isinstance(exp_lens, str) or exp_lens not in VALID_LENSES):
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


def _run_one_live_case(root: Path, case: dict[str, Any], project: str, location: str) -> tuple[str, str, str, bool, float]:
    repo = _materialize_case_repo(root, case)
    env = {**os.environ, "GCP_PROJECT": project, "FORUP_REVIEW_LOCATION": location}
    t0 = time.monotonic()
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "checks" / "ci_code_review.py"), "--repo-root", str(repo), "--base-ref", "origin/main", "--pr-sha", "HEAD", "--rubric-ref", "origin/main"],
        capture_output=True, text=True, env=env, check=False, timeout=600,
    )
    elapsed = time.monotonic() - t0
    actual = "PASS" if proc.returncode == 0 else "FAIL"
    expected = str(case["expected_verdict"])
    exp_lens = case.get("expected_lens")
    lens_ok = True
    if expected == "FAIL" and actual == "FAIL" and isinstance(exp_lens, str):
        parsed = extract_report_json(proc.stdout)
        findings = parsed.get("findings") if isinstance(parsed, dict) else None
        if not isinstance(findings, list) or not any(
            isinstance(f, dict) and f.get("severity") == "Blocker" and f.get("lens") == exp_lens
            for f in findings
        ):
            lens_ok = False
    return str(case["id"]), expected, actual, lens_ok, elapsed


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
    for cid, expected, actual, lens_ok, elapsed in results:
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
        lens_tag = "" if lens_ok else " LENS_MISMATCH"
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
    args = parser.parse_args(argv)
    cases_path = Path(args.cases)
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
