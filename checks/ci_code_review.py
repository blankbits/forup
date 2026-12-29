#!/usr/bin/env python3
"""Server-side mandatory PR code review agent powered by Vertex AI Gemini.

Executed by Cloud Build (`forup-pr-code-review`) on every PR targeting `main`
and enforced as a required status check by the GitHub Ruleset on `main`.

Uses Python 3.11+ stdlib only (zero extra PyPI dependencies) and fails closed
(non-zero exit code) on any `[Blocker]` finding, oversized PR, missing diff,
API error, or unsubmitted verdict.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import http.client
import json
import os
import random
import re
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_PARENT_DIR = str(Path(__file__).resolve().parent.parent)
if _PARENT_DIR not in sys.path:
    sys.path.insert(0, _PARENT_DIR)

from checks.review.context import (  # noqa: E402
    build_system_instruction,
    fence_for_content,
    load_review_context,
)
from checks.review.git_tools import (  # noqa: E402
    DiffStatSummary,
    collect_diff_stats,
    execute_read_tools_parallel,
    resolve_shas,
    run_git,
    tool_list_files,
    tool_read_file,
    tool_search_repo,
    weighted_routing_churn,
)
from checks.review.policy import (  # noqa: E402
    DEFAULT_POLICY,
    ReviewPolicy,
    compute_rubric_sha,
    is_gate_path,
    is_high_risk_path,
    is_redacted_path,
    load_review_policy,
)

_DEFAULT_PROJECT = "blankbits"
_DEFAULT_LOCATION = "global"
_DEFAULT_REPO_SLUG = "blankbits/forup"
_MAX_CLEANUP_DISPLAY = 3
_MAX_COMMENT_PAGES = 5
_MAX_STATE_BLOCKERS = 10
_MAX_STATE_STR_LEN = 2_000
_MAX_STATE_FILES = 60
_SOFT_DEADLINE_SECONDS = 450.0
_HARD_WALL_BUDGET_SECONDS = 540.0
_API_TIMEOUT_SECONDS = 240
_MAX_API_RETRIES = 5
_RETRYABLE_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})
_VALID_SEVERITIES = frozenset({"Blocker", "Warning", "Cleanup"})
_VALID_THINKING_LEVELS = frozenset({"MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"})
_TRUSTED_COMMENT_ASSOC = frozenset({"OWNER", "MEMBER", "COLLABORATOR"})
_TIER_RANK = {"fast": 0, "standard": 1, "deep": 2}
_PR_COMMENT_MARKER = "<!-- forup-code-review-report -->"
_PR_STATE_RE = re.compile(r"<!--\s*forup-code-review-state:\s*(\{.*?\})\s*-->")
_HEX_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
)

_TOOL_DECLARATIONS: list[dict[str, Any]] = [
    {
        "name": "read_file",
        "description": "Read a UTF-8 text file from PR head with 1-indexed lines (max 800 lines).",
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "path": {"type": "STRING", "description": "Repository-relative POSIX file path."},
                "start_line": {"type": "INTEGER", "description": "1-indexed start line."},
                "end_line": {"type": "INTEGER", "description": "1-indexed end line."},
            },
            "required": ["path"],
        },
    },
    {
        "name": "search_repo",
        "description": "Search tracked text files at PR head via `git grep` (literal=true for -F).",
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "pattern": {"type": "STRING", "description": "Pattern or literal text."},
                "path_glob": {"type": "STRING", "description": "Optional path/glob filter."},
                "literal": {"type": "BOOLEAN", "description": "Use -F fixed-string matching."},
            },
            "required": ["pattern"],
        },
    },
    {
        "name": "list_files",
        "description": "List tracked repository files at the PR head commit.",
        "parameters": {
            "type": "OBJECT",
            "properties": {"directory": {"type": "STRING", "description": "Optional directory."}},
        },
    },
    {
        "name": "submit_review",
        "description": (
            "Submit final review verdict and terminate. Set verdict='FAIL' when ANY Blocker "
            "exists; Warning and Cleanup are advisory and non-blocking."
        ),
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "verdict": {"type": "STRING", "enum": ["PASS", "FAIL"]},
                "coverage_summary": {"type": "STRING", "description": "3-5 line inspection summary."},
                "findings": {
                    "type": "ARRAY",
                    "description": "Verified diff-introduced findings (plus any unresolved prior Blockers during delta re-reviews).",
                    "items": {
                        "type": "OBJECT",
                        "properties": {
                            "severity": {"type": "STRING", "enum": ["Blocker", "Warning", "Cleanup"]},
                            "lens": {"type": "STRING"},
                            "location": {"type": "STRING"},
                            "issue": {"type": "STRING"},
                            "fix": {"type": "STRING"},
                        },
                        "required": ["severity", "lens", "location", "issue", "fix"],
                    },
                },
                "pre_existing_notes": {
                    "type": "ARRAY",
                    "description": "Optional non-blocking notes (max 3).",
                    "items": {"type": "STRING"},
                },
            },
            "required": ["verdict", "coverage_summary", "findings"],
        },
    },
]

_SCOUT_TOOL_DECLARATIONS: list[dict[str, Any]] = [
    *_TOOL_DECLARATIONS[:3],
    {
        "name": "finish_scout",
        "description": "Finish gathering context (callers, schemas, tests) so the Judge can review the PR.",
        "parameters": {
            "type": "OBJECT",
            "properties": {"summary": {"type": "STRING", "description": "Brief summary of gathered context and any risk hotspots."}},
            "required": ["summary"],
        },
    },
]


@dataclass(frozen=True)
class ReviewTier:
    name: str
    model: str
    explore_thinking_level: str
    verdict_thinking_level: str
    max_turns: int


@dataclass(frozen=True)
class DeltaReview:
    prior_head_sha: str
    prior_blockers: list[dict[str, str]]
    delta_stats: DiffStatSummary
    cumulative_churn: int = 0
    rebased: bool = False
    diff_pathspecs: tuple[str, ...] = ()


def _apply_tier_env_overrides(tier: ReviewTier) -> ReviewTier:
    env_model = os.environ.get("FORUP_REVIEW_MODEL", "").strip()
    env_thinking = os.environ.get("FORUP_REVIEW_THINKING_LEVEL", "").strip().upper()
    model = env_model or tier.model
    if env_thinking in _VALID_THINKING_LEVELS:
        return ReviewTier(tier.name, model, env_thinking, env_thinking, tier.max_turns)
    return ReviewTier(tier.name, model, tier.explore_thinking_level, tier.verdict_thinking_level, tier.max_turns)


def _select_review_tier(
    stats: DiffStatSummary, policy: ReviewPolicy = DEFAULT_POLICY, *, weighted_churn: int | None = None,
) -> ReviewTier:
    non_gen = stats.non_generated_files
    file_count = len(non_gen)
    total_churn = stats.added_lines + stats.deleted_lines if weighted_churn is None else weighted_churn
    risk_paths = [*non_gen, *(stats.rename_sources[p] for p in non_gen if p in stats.rename_sources)]
    has_gate_change = any(is_gate_path(p, policy) for p in risk_paths)
    has_high_risk = any(is_high_risk_path(p, policy) for p in risk_paths)
    docs_only = bool(non_gen) and not has_high_risk and all(p.lower().endswith(".md") for p in risk_paths)

    if docs_only:
        tier = ReviewTier("fast", policy.fast_model, "LOW", "LOW", 4)
    elif not has_high_risk and file_count <= 5 and total_churn <= 150:
        tier = ReviewTier("fast", policy.fast_model, "MEDIUM", "MEDIUM", 4)
    elif (not has_high_risk and file_count <= 20 and total_churn <= 800) or (
        has_high_risk and not has_gate_change and file_count <= 4 and total_churn <= 120
    ):
        tier = ReviewTier("standard", policy.fast_model, "MEDIUM", "HIGH", 6)
    elif has_gate_change and file_count <= 3 and total_churn <= 60:
        tier = ReviewTier("deep", policy.deep_model, "MEDIUM", "HIGH", 5)
    else:
        tier = ReviewTier("deep", policy.deep_model, "MEDIUM", "HIGH" if has_gate_change else "MEDIUM", 8)

    return _apply_tier_env_overrides(tier)


def _select_delta_tier(delta_stats: DiffStatSummary, policy: ReviewPolicy = DEFAULT_POLICY) -> ReviewTier:
    risk_paths = [
        *delta_stats.non_generated_files,
        *(delta_stats.rename_sources[p] for p in delta_stats.non_generated_files if p in delta_stats.rename_sources),
    ]
    delta_has_gate = any(is_gate_path(p, policy) for p in risk_paths)
    delta_has_high_risk = any(is_high_risk_path(p, policy) for p in risk_paths)
    delta_churn = delta_stats.added_lines + delta_stats.deleted_lines
    use_deep = delta_has_gate or (delta_has_high_risk and delta_churn > 80)
    tier = ReviewTier(
        "delta",
        policy.deep_model if use_deep else policy.fast_model,
        "MEDIUM",
        "HIGH" if use_deep else "MEDIUM",
        4,
    )
    return _apply_tier_env_overrides(tier)


def _validate_submission(args: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    verdict = args.get("verdict")
    if verdict not in {"PASS", "FAIL"}:
        return None, "`verdict` must be 'PASS' or 'FAIL'."
    coverage = args.get("coverage_summary")
    if not isinstance(coverage, str) or not coverage.strip():
        return None, "`coverage_summary` must be a non-empty string."
    findings_raw = args.get("findings")
    if not isinstance(findings_raw, list):
        return None, "`findings` must be an array."

    findings: list[dict[str, str]] = []
    for idx, item in enumerate(findings_raw):
        if not isinstance(item, dict):
            return None, f"findings[{idx}] must be an object."
        severity = item.get("severity")
        if severity not in _VALID_SEVERITIES:
            return None, f"findings[{idx}].severity must be Blocker, Warning, or Cleanup."
        normalized: dict[str, str] = {"severity": str(severity)}
        for key in ("lens", "location", "issue", "fix"):
            val = item.get(key)
            if not isinstance(val, str) or not val.strip():
                return None, f"findings[{idx}].{key} must be a non-empty string."
            normalized[key] = val.strip()
        findings.append(normalized)

    notes_raw = args.get("pre_existing_notes")
    if notes_raw is None:
        notes_raw = []
    if not isinstance(notes_raw, list) or not all(isinstance(n, str) for n in notes_raw):
        return None, "`pre_existing_notes` must be an array of strings."

    return (
        {
            "verdict": verdict, "coverage_summary": coverage.strip(), "findings": findings,
            "pre_existing_notes": [n.strip() for n in notes_raw if n.strip()][:3],
        },
        None,
    )


def _evaluate_verdict(submission: dict[str, Any]) -> tuple[bool, list[dict[str, str]]]:
    blockers = [f for f in submission["findings"] if f["severity"] == "Blocker"]
    return submission["verdict"] == "PASS" and len(blockers) == 0, blockers


def _escape_md_cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\r\n", " ").replace("\n", " ").strip()


def _format_report(
    submission: dict[str, Any], passed: bool, blockers: list[dict[str, str]],
    *, tier: ReviewTier, base_sha: str, head_sha: str, elapsed_s: float, turns_used: int,
    delta_from_sha: str | None = None,
    executed_levels: list[str] | None = None,
) -> str:
    if executed_levels:
        deduped = list(dict.fromkeys(executed_levels))
        thinking_label = f"`thinkingLevel={'->'.join(deduped)}`"
    elif tier.explore_thinking_level == tier.verdict_thinking_level:
        thinking_label = f"`thinkingLevel={tier.verdict_thinking_level}`"
    else:
        thinking_label = f"`thinkingLevel={tier.explore_thinking_level}->{tier.verdict_thinking_level}`"
    if delta_from_sha:
        range_line = (
            f"- **Range:** `{delta_from_sha[:12]}..{head_sha[:12]}` "
            f"(incremental delta; full PR `{base_sha[:12]}..{head_sha[:12]}`)"
        )
    else:
        range_line = f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`"
    lines = [
        _PR_COMMENT_MARKER,
        f"## `forup` Server-Side Code Review: **{'PASS' if passed else 'FAIL'}**",
        "",
        f"- **Tier:** `{tier.name}` | **Model:** `{tier.model}` ({thinking_label})",
        range_line,
        f"- **Telemetry:** `{turns_used}/{tier.max_turns}` turns in `{elapsed_s:.1f}s`",
        "",
        "### Coverage Summary",
        submission["coverage_summary"],
        "",
    ]

    findings: list[dict[str, str]] = []
    cleanup_seen = 0
    for item in submission["findings"]:
        if item["severity"] == "Cleanup":
            cleanup_seen += 1
            if cleanup_seen > _MAX_CLEANUP_DISPLAY:
                continue
        findings.append(item)

    if findings:
        lines.extend(["### Findings", "| Severity | Lens | Location | Issue & Concrete Fix |", "| :--- | :--- | :--- | :--- |"])
        for item in findings:
            issue_fix = f"{item['issue']} **Fix:** {item['fix']}"
            lines.append(
                f"| `[{item['severity']}]` | {_escape_md_cell(item['lens'])} | "
                f"`{_escape_md_cell(item['location'])}` | {_escape_md_cell(issue_fix)} |"
            )
        lines.append("")
    else:
        lines.extend(["No findings — safe to proceed.", ""])

    if submission["pre_existing_notes"]:
        lines.extend(["### Pre-existing Notes (Non-Blocking)", *(f"- {n}" for n in submission["pre_existing_notes"][:3]), ""])

    if not passed and submission["verdict"] == "PASS" and blockers:
        lines.append(f"**Gate override:** Model returned `PASS` but reported {len(blockers)} `[Blocker]` finding(s); failing deterministically.")
    elif not passed and not blockers:
        lines.append("**Gate failed:** Model returned `verdict='FAIL'` with 0 `[Blocker]` findings (failing closed).")
    elif not passed:
        lines.append(f"**Blocker findings:** {len(blockers)}")
    return "\n".join(lines).rstrip() + "\n"


def _format_size_cap_report(
    stats: DiffStatSummary, *, base_sha: str, head_sha: str, max_added_lines: int, max_files: int,
) -> str:
    reasons: list[str] = []
    if stats.added_lines > max_added_lines:
        reasons.append(f"**{stats.added_lines}** added lines (limit: **{max_added_lines}**)")
    if len(stats.non_generated_files) > max_files:
        reasons.append(f"**{len(stats.non_generated_files)}** files (limit: **{max_files}**)")
    lines = [
        _PR_COMMENT_MARKER,
        "## `forup` Server-Side Code Review: **FAIL (PR Too Large)**",
        "",
        f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`",
        f"- **Exceeded:** {', '.join(reasons)}",
        "- **Note:** `uv.lock`, `**/bun.lock`, and `docs/data-catalog.md` are excluded from both caps. Deletions and pure renames add `0` lines but still count toward the file cap.",
        "",
        "Split this PR into smaller, cohesive PRs (e.g., shared contract PR first, then app implementation PRs) and push again.",
    ]
    return "\n".join(lines) + "\n"


def _format_blocked_paths_report(
    blocked_paths: list[str], *, base_sha: str, head_sha: str,
) -> str:
    listed = "\n".join(f"- `{p}`" for p in blocked_paths)
    lines = [
        _PR_COMMENT_MARKER,
        "## `forup` Server-Side Code Review: **FAIL (Blocked Secret or 2025 Lockbox Path)**",
        "",
        f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`",
        "- **Policy:** Blocked deterministically before calling the LLM so secret or `2025` OOS lockbox paths are never sent to external models.",
        "",
        "### Blocked Path(s)",
        listed,
        "",
        "Remove these file(s) from the PR history (and rotate any exposed secret), then push again.",
    ]
    return "\n".join(lines) + "\n"


def _format_generated_only_report(*, base_sha: str, head_sha: str, files: list[str]) -> str:
    listed = ", ".join(f"`{p}`" for p in files[:10])
    return (
        f"{_PR_COMMENT_MARKER}\n"
        "## `forup` Server-Side Code Review: **PASS (Generated/Lockfile-Only)**\n\n"
        f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`\n"
        f"- **Files:** {listed}\n\n"
        "Deterministically passed with 0 LLM calls (verified by `forup-pr-invariants`).\n"
    )


def _format_error_report(*, exc_msg: str, head_sha: str = "") -> str:
    sha_line = f"- **Head:** `{head_sha[:12]}`\n" if head_sha else ""
    safe_msg = exc_msg.replace("\n", " ")[:400]
    return (
        f"{_PR_COMMENT_MARKER}\n"
        "## `forup` Server-Side Code Review: **FAIL (Execution Error)**\n\n"
        f"{sha_line}"
        f"- **Error:** `{safe_msg}`\n\n"
        "Failing closed; retry the build or inspect Cloud Build logs.\n"
    )


def _sign_review_state(state_body: dict[str, Any], secret: str) -> str:
    key = hashlib.sha256(f"forup-review-state-v2:{secret}".encode()).digest()
    canonical = json.dumps(state_body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hmac.new(key, canonical, hashlib.sha256).hexdigest()[:24]


def _encode_state_comment(state_body: dict[str, Any], secret: str) -> str:
    signed = dict(state_body)
    signed["sig"] = _sign_review_state(state_body, secret)
    raw = json.dumps(signed, sort_keys=True, separators=(",", ":")).replace(">", "\\u003e")
    return f"<!-- forup-code-review-state: {raw} -->"


def _verify_and_parse_state(comment_body: str, secret: str) -> dict[str, Any] | None:
    if not secret or not comment_body:
        return None
    for match in reversed(list(_PR_STATE_RE.finditer(comment_body))):
        try:
            parsed = json.loads(match.group(1))
        except (json.JSONDecodeError, ValueError):
            continue
        if not isinstance(parsed, dict):
            continue
        sig = parsed.pop("sig", None)
        if not isinstance(sig, str) or len(sig) != 24:
            continue
        if not hmac.compare_digest(_sign_review_state(parsed, secret), sig):
            continue
        if parsed.get("v") != 2:
            continue
        if not all(
            isinstance(parsed.get(k), str) and parsed[k]
            for k in ("base_sha", "head_sha", "rubric_sha", "verdict", "full_tier")
        ):
            continue
        if parsed.get("full_tier") not in _TIER_RANK:
            continue
        cum_churn = parsed.get("cumulative_churn")
        if isinstance(cum_churn, bool) or not isinstance(cum_churn, int) or cum_churn < 0:
            continue
        blockers = parsed.get("blockers")
        files = parsed.get("files")
        if not isinstance(blockers, list) or not all(
            isinstance(b, dict) and isinstance(b.get("location"), str) and isinstance(b.get("issue"), str)
            for b in blockers
        ):
            continue
        if not isinstance(files, list) or not all(isinstance(f, str) for f in files):
            continue
        return parsed
    return None


def _clip_state_str(text: str, limit: int = _MAX_STATE_STR_LEN) -> str:
    return text if len(text) <= limit else text[: max(0, limit - 1)] + "…"


def _build_review_state(
    *, base_sha: str, head_sha: str, rubric_sha: str, passed: bool,
    blockers: list[dict[str, str]], full_stats: DiffStatSummary,
    full_tier: str = "fast", cumulative_churn: int = 0,
) -> dict[str, Any] | None:
    if len(full_stats.non_generated_files) > _MAX_STATE_FILES:
        return None
    if len(blockers) > _MAX_STATE_BLOCKERS or (not passed and not blockers):
        return None
    return {
        "v": 2,
        "base_sha": base_sha,
        "head_sha": head_sha,
        "rubric_sha": rubric_sha,
        "verdict": "PASS" if passed else "FAIL",
        "full_tier": full_tier if full_tier in _TIER_RANK else "deep",
        "cumulative_churn": max(0, cumulative_churn),
        "blockers": [
            {
                "location": _clip_state_str(b["location"], 300),
                "lens": _clip_state_str(b.get("lens", ""), 120),
                "issue": _clip_state_str(b["issue"]),
                "fix": _clip_state_str(b.get("fix", "")),
            }
            for b in blockers
        ],
        "files": sorted(full_stats.non_generated_files),
    }


def _github_headers(github_token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {github_token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "Content-Type": "application/json",
    }


def _fetch_pr_metadata(*, repo_slug: str, pr_number: int, github_token: str) -> dict[str, str] | None:
    if pr_number <= 0 or not github_token:
        return None
    url = f"https://api.github.com/repos/{repo_slug}/pulls/{pr_number}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=_github_headers(github_token)), timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, dict):
            return None
        head_obj = data.get("head")
        head_sha = str(head_obj.get("sha") or "") if isinstance(head_obj, dict) else ""
        return {
            "title": str(data.get("title") or "").strip(),
            "body": str(data.get("body") or "").strip(),
            "head_sha": head_sha.strip(),
        }
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"[ci-review] WARNING: failed to fetch PR metadata: {exc}\n")
        return None


_NEXT_LINK_RE = re.compile(r'<([^>]+)>;\s*rel="next"')


def _fetch_pr_comments(*, repo_slug: str, pr_number: int, github_token: str) -> list[dict[str, Any]]:
    if pr_number <= 0 or not github_token:
        return []
    url: str | None = f"https://api.github.com/repos/{repo_slug}/issues/{pr_number}/comments?per_page=100"
    all_comments: list[dict[str, Any]] = []
    try:
        for _ in range(_MAX_COMMENT_PAGES):
            if not url:
                break
            req = urllib.request.Request(url, headers=_github_headers(github_token))
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                link_hdr = resp.headers.get("Link") or ""
            if isinstance(data, list):
                all_comments.extend(i for i in data if isinstance(i, dict))
            m = _NEXT_LINK_RE.search(link_hdr)
            url = m.group(1) if m else None
        return all_comments
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"[ci-review] WARNING: failed to fetch PR comments: {exc}\n")
        return all_comments


def _find_sticky_comment_id(comments: list[dict[str, Any]], github_token: str) -> int | None:
    hmac_match: int | None = None
    trusted_match: int | None = None
    for item in comments:
        cid = item.get("id")
        body = item.get("body")
        if not isinstance(cid, int) or not isinstance(body, str) or _PR_COMMENT_MARKER not in body:
            continue
        if item.get("author_association") not in _TRUSTED_COMMENT_ASSOC:
            continue
        if _verify_and_parse_state(body, github_token) is not None:
            hmac_match = cid
        else:
            trusted_match = cid
    return hmac_match if hmac_match is not None else trusted_match


def _upsert_github_pr_comment(
    *, repo_slug: str, pr_number: int, body: str, github_token: str,
    state: dict[str, Any] | None = None,
    existing_comments: list[dict[str, Any]] | None = None,
    expected_head_sha: str = "",
) -> bool:
    if pr_number <= 0 or not github_token:
        return False
    if expected_head_sha:
        meta = _fetch_pr_metadata(repo_slug=repo_slug, pr_number=pr_number, github_token=github_token)
        if meta and meta["head_sha"] and meta["head_sha"] != expected_head_sha:
            sys.stderr.write(f"[ci-review] superseded by {meta['head_sha'][:12]}; skipping sticky comment update\n")
            return False
    base_url = f"https://api.github.com/repos/{repo_slug}/issues/{pr_number}/comments"
    headers = _github_headers(github_token)
    try:
        comments = _fetch_pr_comments(repo_slug=repo_slug, pr_number=pr_number, github_token=github_token)
        if not comments and existing_comments is not None:
            comments = existing_comments
        comment_id = _find_sticky_comment_id(comments, github_token)
        state_suffix = f"\n{_encode_state_comment(state, github_token)}\n" if state is not None else ""
        if state_suffix and len(state_suffix) < 59_000:
            final_body = body[: 60_000 - len(state_suffix)] + state_suffix
        else:
            final_body = body[:60_000]
        payload = json.dumps({"body": final_body}).encode("utf-8")
        url, method = (
            (f"https://api.github.com/repos/{repo_slug}/issues/comments/{comment_id}", "PATCH")
            if comment_id is not None
            else (base_url, "POST")
        )
        with urllib.request.urlopen(urllib.request.Request(url, data=payload, headers=headers, method=method), timeout=15) as resp:
            resp.read()
        return True
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"[ci-review] WARNING: failed to post PR comment: {exc}\n")
        return False


def _try_load_delta_review(
    *, repo_root: Path, base_sha: str, head_sha: str, rubric_sha: str,
    existing_comments: list[dict[str, Any]], github_token: str,
    policy: ReviewPolicy = DEFAULT_POLICY,
    full_stats: DiffStatSummary | None = None,
    full_tier: str = "",
) -> DeltaReview | None:
    if not existing_comments or not github_token:
        return None
    prior_state: dict[str, Any] | None = None
    for item in reversed(existing_comments):
        body = item.get("body")
        if not isinstance(body, str) or _PR_COMMENT_MARKER not in body:
            continue
        if item.get("author_association") not in _TRUSTED_COMMENT_ASSOC:
            continue
        parsed = _verify_and_parse_state(body, github_token)
        if parsed is not None:
            prior_state = parsed
            break
    if prior_state is None:
        return None
    if prior_state["rubric_sha"] != rubric_sha:
        return None
    prior_base = prior_state["base_sha"]
    prior_head = prior_state["head_sha"]
    if prior_head == head_sha or not _HEX_SHA_RE.match(prior_head) or not _HEX_SHA_RE.match(prior_base):
        return None
    prior_files = set(prior_state["files"])
    rebased = False
    scope_paths: tuple[str, ...] = ()
    if prior_base == base_sha:
        rc, _, _ = run_git(repo_root, ["merge-base", "--is-ancestor", prior_head, head_sha])
        if rc != 0:
            return None
    else:
        if full_stats is None:
            return None
        rc_anc, _, _ = run_git(repo_root, ["merge-base", "--is-ancestor", prior_base, base_sha])
        if rc_anc != 0:
            return None
        rc_ov, main_diff_z, _ = run_git(
            repo_root, ["diff", "--no-renames", "--name-only", "-z", prior_base, base_sha], strip=False
        )
        if rc_ov != 0:
            return None
        main_touched = {p for p in main_diff_z.split("\x00") if p}
        pr_paths = {*full_stats.changed_files, *full_stats.rename_sources.values()}
        if main_touched & (pr_paths | prior_files):
            return None
        scope_paths = tuple(sorted(pr_paths | prior_files))
        if not scope_paths:
            return None
        rebased = True
    try:
        delta_stats = collect_diff_stats(repo_root, prior_head, head_sha, policy, pathspecs=scope_paths, attr_source=base_sha)
    except RuntimeError:
        return None
    delta_churn = delta_stats.added_lines + delta_stats.deleted_lines
    cum_churn = prior_state["cumulative_churn"] + delta_churn
    if delta_churn > policy.delta_max_churn or cum_churn > policy.delta_max_churn:
        return None
    if len(delta_stats.non_generated_files) > policy.delta_max_files:
        return None
    if full_tier and _TIER_RANK.get(full_tier, 2) > _TIER_RANK.get(prior_state["full_tier"], 0):
        return None
    all_delta = [
        *delta_stats.changed_files,
        *(delta_stats.rename_sources[p] for p in delta_stats.changed_files if p in delta_stats.rename_sources),
    ]
    if any(is_redacted_path(p, policy) for p in all_delta):
        return None
    touched_delta = [
        *delta_stats.non_generated_files,
        *(delta_stats.rename_sources[p] for p in delta_stats.non_generated_files if p in delta_stats.rename_sources),
    ]
    if any(is_high_risk_path(p, policy) and p not in prior_files for p in touched_delta):
        return None
    return DeltaReview(
        prior_head_sha=prior_head,
        prior_blockers=prior_state["blockers"],
        delta_stats=delta_stats,
        cumulative_churn=cum_churn,
        rebased=rebased,
        diff_pathspecs=scope_paths,
    )


def _get_access_token() -> str:
    env_token = os.environ.get("FORUP_REVIEW_ACCESS_TOKEN", "").strip()
    if env_token:
        return env_token
    req = urllib.request.Request(_METADATA_TOKEN_URL, headers={"Metadata-Flavor": "Google"}, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            token = json.loads(resp.read().decode("utf-8")).get("access_token")
            if isinstance(token, str) and token.strip():
                return token.strip()
    except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError):
        pass
    try:
        proc = subprocess.run(
            ["gcloud", "auth", "print-access-token", "--quiet"],
            capture_output=True, text=True, timeout=15, check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        pass
    raise RuntimeError("Unable to obtain GCP access token from metadata server or gcloud.")


def _vertex_endpoint(project: str, location: str, model: str) -> str:
    host = "aiplatform.googleapis.com" if location == "global" else f"{location}-aiplatform.googleapis.com"
    return f"https://{host}/v1/projects/{project}/locations/{location}/publishers/google/models/{model}:streamGenerateContent?alt=sse"


class _RetryableSSEError(RuntimeError):
    pass


def _parse_sse_response(raw_stream: Any) -> dict[str, Any]:
    merged_parts: list[dict[str, Any]] = []
    finish_reason: Any = None
    usage_metadata: dict[str, Any] | None = None
    prompt_feedback: Any = None
    is_sse: bool | None = None
    raw_lines: list[bytes] = []
    saw_chunk = False

    for raw_line in raw_stream:
        line_bytes = raw_line if isinstance(raw_line, bytes) else bytes(raw_line) if isinstance(raw_line, bytearray) else str(raw_line).encode("utf-8")
        stripped = line_bytes.strip()
        if not stripped:
            continue
        if is_sse is None:
            is_sse = stripped.startswith((b"data:", b"event:", b":"))
        if not is_sse:
            raw_lines.append(line_bytes)
            continue
        if not stripped.startswith(b"data:"):
            continue
        data_bytes = stripped[5:].strip()
        if not data_bytes or data_bytes == b"[DONE]":
            continue
        chunk = json.loads(data_bytes.decode("utf-8"))
        if not isinstance(chunk, dict):
            raise TypeError("Vertex AI SSE chunk must be a JSON object.")
        if chunk.get("error"):
            err_obj = chunk["error"]
            err_code = err_obj.get("code") if isinstance(err_obj, dict) else None
            msg = f"Vertex AI SSE error: {err_obj!r}"
            if isinstance(err_code, int) and err_code in _RETRYABLE_HTTP_STATUS:
                raise _RetryableSSEError(msg)
            raise RuntimeError(msg)
        saw_chunk = True
        if "promptFeedback" in chunk and chunk["promptFeedback"] is not None:
            prompt_feedback = chunk["promptFeedback"]
        raw_usage = chunk.get("usageMetadata")
        if isinstance(raw_usage, dict):
            usage_metadata = raw_usage
        candidates = chunk.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            continue
        first = candidates[0]
        if not isinstance(first, dict):
            raise TypeError("Vertex AI candidate must be an object.")
        if first.get("finishReason"):
            finish_reason = first["finishReason"]
        content = first.get("content")
        parts = content.get("parts") if isinstance(content, dict) else None
        if not isinstance(parts, list):
            continue
        for part in parts:
            if not isinstance(part, dict):
                continue
            keys = set(part.keys())
            if keys == {"text"} and isinstance(part["text"], str):
                text_val = part["text"]
                if not text_val:
                    continue
                if merged_parts and set(merged_parts[-1].keys()) == {"text"} and isinstance(merged_parts[-1]["text"], str):
                    merged_parts[-1]["text"] += text_val
                else:
                    merged_parts.append({"text": text_val})
            elif keys == {"text", "thought"} and isinstance(part["text"], str) and isinstance(part["thought"], bool):
                text_val = part["text"]
                if not text_val:
                    continue
                if (
                    merged_parts
                    and set(merged_parts[-1].keys()) == {"text", "thought"}
                    and isinstance(merged_parts[-1]["text"], str)
                    and merged_parts[-1]["thought"] == part["thought"]
                ):
                    merged_parts[-1]["text"] += text_val
                else:
                    merged_parts.append({"text": text_val, "thought": part["thought"]})
            else:
                merged_parts.append(part)

    if is_sse is False:
        return json.loads(b"".join(raw_lines).decode("utf-8"))
    if not saw_chunk:
        raise http.client.IncompleteRead(b"")
    if not merged_parts and finish_reason is None and prompt_feedback is not None:
        return {"candidates": [], "promptFeedback": prompt_feedback}
    if finish_reason is None:
        raise http.client.IncompleteRead(b"")
    candidate: dict[str, Any] = {}
    if merged_parts:
        candidate["content"] = {"role": "model", "parts": merged_parts}
    candidate["finishReason"] = finish_reason
    result: dict[str, Any] = {"candidates": [candidate]}
    if usage_metadata is not None:
        result["usageMetadata"] = usage_metadata
    if prompt_feedback is not None:
        result["promptFeedback"] = prompt_feedback
    return result


def _retry_sleep_seconds(attempt: int, retry_after: str | None) -> float:
    if retry_after:
        try:
            return min(max(float(retry_after.strip()), 1.0), 30.0)
        except ValueError:
            pass
    return min(2.0**attempt, 24.0) + random.uniform(0.0, 1.5)


def _call_vertex_ai(
    *, endpoint: str, token: str, payload: dict[str, Any],
    quota_project: str = "", allow_token_refresh: bool = False,
    deadline: float | None = None,
) -> tuple[dict[str, Any], str]:
    current_token, refreshed, attempt = token, False, 1
    body_bytes = json.dumps(payload).encode("utf-8")

    def _remaining() -> float | None:
        return None if deadline is None else deadline - time.monotonic()

    while True:
        rem = _remaining()
        if rem is not None and rem <= 1.0:
            raise TimeoutError("Wall-clock deadline reached before Vertex AI request.")
        req_timeout = _API_TIMEOUT_SECONDS if rem is None else max(1, min(_API_TIMEOUT_SECONDS, int(rem)))
        headers = {"Authorization": f"Bearer {current_token}", "Content-Type": "application/json"}
        if quota_project:
            headers["x-goog-user-project"] = quota_project
        req = urllib.request.Request(endpoint, data=body_bytes, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=req_timeout) as resp:
                return _parse_sse_response(resp), current_token
        except urllib.error.HTTPError as exc:
            err_detail = exc.read().decode("utf-8", errors="replace")[:500]
            if exc.code == 401 and allow_token_refresh and not refreshed:
                refreshed = True
                current_token = _get_access_token()
                sys.stderr.write("[ci-review] refreshed access token after HTTP 401\n")
                continue
            rem = _remaining()
            if exc.code in _RETRYABLE_HTTP_STATUS and attempt < _MAX_API_RETRIES:
                delay = _retry_sleep_seconds(attempt, exc.headers.get("Retry-After"))
                if rem is not None and delay >= rem - 2.0:
                    raise RuntimeError(f"Vertex AI HTTP {exc.code} (no budget to retry): {err_detail}") from exc
                sys.stderr.write(f"[ci-review] retryable HTTP {exc.code} (attempt {attempt}), sleeping {delay:.1f}s\n")
                attempt += 1
                time.sleep(delay)
                continue
            raise RuntimeError(f"Vertex AI HTTP {exc.code}: {err_detail}") from exc
        except (urllib.error.URLError, http.client.HTTPException, _RetryableSSEError, TimeoutError, OSError, json.JSONDecodeError, ValueError) as exc:
            rem = _remaining()
            if attempt < _MAX_API_RETRIES:
                delay = _retry_sleep_seconds(attempt, None)
                if rem is not None and delay >= rem - 2.0:
                    raise RuntimeError(f"Vertex AI request failed (no budget to retry): {exc}") from exc
                sys.stderr.write(f"[ci-review] transient API error (attempt {attempt}): {exc}, sleeping {delay:.1f}s\n")
                attempt += 1
                time.sleep(delay)
                continue
            raise RuntimeError(f"Vertex AI request failed: {exc}") from exc


def _execute_tool_call(
    repo_root: Path,
    head_sha: str,
    name: str,
    args: dict[str, Any],
    policy: ReviewPolicy = DEFAULT_POLICY,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if name == "read_file":
        return tool_read_file(repo_root, head_sha, args, policy), None
    if name == "search_repo":
        return tool_search_repo(repo_root, head_sha, args, policy), None
    if name == "list_files":
        return tool_list_files(repo_root, head_sha, args, policy), None
    if name == "submit_review":
        submission, err = _validate_submission(args)
        if err is not None:
            return {"error": f"Invalid submit_review arguments: {err}"}, None
        return {"accepted": True}, submission
    return {"error": f"Unknown tool: {name}"}, None


def _execute_read_tools_parallel(
    repo_root: Path,
    head_sha: str,
    calls: list[tuple[str, dict[str, Any]]],
    cache: dict[tuple[str, str], dict[str, Any]],
    policy: ReviewPolicy = DEFAULT_POLICY,
) -> list[dict[str, Any]]:
    return execute_read_tools_parallel(
        calls, cache, lambda name, args: _execute_tool_call(repo_root, head_sha, name, args, policy)[0]
    )


def _maybe_post_comment(
    repo_slug: str,
    pr_number: int,
    body: str,
    *,
    state: dict[str, Any] | None = None,
    existing_comments: list[dict[str, Any]] | None = None,
    expected_head_sha: str = "",
) -> None:
    gh_token = os.environ.get("GITHUB_REVIEW_TOKEN", "").strip()
    if pr_number > 0 and gh_token:
        _upsert_github_pr_comment(
            repo_slug=repo_slug,
            pr_number=pr_number,
            body=body,
            github_token=gh_token,
            state=state,
            existing_comments=existing_comments,
            expected_head_sha=expected_head_sha,
        )


def _fn_part(fc_obj: dict[str, Any], payload_res: dict[str, Any]) -> dict[str, Any]:
    fn_resp: dict[str, Any] = {"name": str(fc_obj.get("name") or ""), "response": payload_res}
    if isinstance((fc_id := fc_obj.get("id")), str) and fc_id:
        fn_resp["id"] = fc_id
    return {"functionResponse": fn_resp}


def _run_scout(
    *, repo_root: Path, head_sha: str, system_instruction: str, user_prompt: str,
    project: str, location: str, access_token: str, quota_project: str,
    allow_refresh: bool, read_cache: dict[tuple[str, str], dict[str, Any]],
    deadline: float, t_start: float, policy: ReviewPolicy = DEFAULT_POLICY,
) -> tuple[str, str, int]:
    scout_endpoint = _vertex_endpoint(project, location, policy.fast_model)
    scout_prompt = (
        user_prompt
        + "\n\n[SCOUT PHASE] Do NOT review or render a verdict. In 1–2 parallel batches, fetch only "
        "callers, shared contracts, schemas, or tests missing from the diff/pre-packed files that a "
        "senior Judge needs to verify defects. Call `finish_scout` when ready (or stop after reads)."
    )
    contents: list[dict[str, Any]] = [{"role": "user", "parts": [{"text": scout_prompt}]}]
    tools_payload = [{"functionDeclarations": _SCOUT_TOOL_DECLARATIONS}]
    gathered: list[str] = []
    used_bytes = 0
    scout_summary = ""
    turns_done = 0

    for turn in range(2):
        if time.monotonic() >= deadline - 60.0:
            break
        turns_done = turn + 1
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_instruction}]},
            "contents": contents,
            "tools": tools_payload,
            "generationConfig": {"thinkingConfig": {"thinkingLevel": "LOW"}},
        }
        try:
            t_api = time.monotonic()
            response, access_token = _call_vertex_ai(
                endpoint=scout_endpoint, token=access_token, payload=payload,
                quota_project=quota_project, allow_token_refresh=allow_refresh, deadline=deadline,
            )
        except (RuntimeError, OSError, TimeoutError, http.client.HTTPException, json.JSONDecodeError, ValueError) as exc:
            sys.stderr.write(f"[ci-review] WARNING: scout failed ({exc}); proceeding directly to Judge\n")
            break
        candidates = response.get("candidates")
        first = candidates[0] if isinstance(candidates, list) and candidates and isinstance(candidates[0], dict) else {}
        content = first.get("content")
        if not isinstance(content, dict) or not isinstance(content.get("parts"), list) or not content["parts"]:
            break
        parts: list[Any] = content["parts"]
        contents.append(content)
        fcs = [p["functionCall"] for p in parts if isinstance(p, dict) and isinstance(p.get("functionCall"), dict)]
        raw_usage = response.get("usageMetadata")
        usage: dict[str, Any] = raw_usage if isinstance(raw_usage, dict) else {}
        sys.stderr.write(
            f"[ci-review] scout={turns_done}/2 model={policy.fast_model} thinking=LOW "
            f"elapsed={time.monotonic() - t_start:.1f}s api={time.monotonic() - t_api:.1f}s "
            f"tools={[str(fc.get('name') or '') for fc in fcs]} "
            f"tokens={usage.get('promptTokenCount', '?')}/{usage.get('thoughtsTokenCount', 0)}/"
            f"{usage.get('candidatesTokenCount', '?')}/{usage.get('cachedContentTokenCount', 0)}\n"
        )
        read_calls: list[tuple[str, dict[str, Any]]] = []
        done = False
        for fc in fcs:
            nm = str(fc.get("name") or "")
            args = fc.get("args") if isinstance(fc.get("args"), dict) else {}
            if nm == "finish_scout":
                scout_summary = str(args.get("summary") or "").strip()
                done = True
            elif nm in {"read_file", "search_repo", "list_files"}:
                read_calls.append((nm, args))
        if read_calls:
            results = _execute_read_tools_parallel(repo_root, head_sha, read_calls, read_cache, policy)
            for (nm, args), res in zip(read_calls, results, strict=True):
                if "error" in res:
                    continue
                res_json = json.dumps(res, ensure_ascii=False)
                r_fence = fence_for_content(res_json)
                entry = f"#### `{nm}` `{json.dumps(args, sort_keys=True)}`\n{r_fence}json\n{res_json}\n{r_fence}"
                entry_bytes = len(entry.encode("utf-8"))
                if used_bytes + entry_bytes <= 100_000:
                    gathered.append(entry)
                    used_bytes += entry_bytes
            res_iter = iter(results)
            resp_parts: list[dict[str, Any]] = []
            for fc in fcs:
                nm = str(fc.get("name") or "")
                if nm == "finish_scout":
                    resp_parts.append(_fn_part(fc, {"done": True}))
                elif nm in {"read_file", "search_repo", "list_files"}:
                    resp_parts.append(_fn_part(fc, next(res_iter)))
                else:
                    resp_parts.append(_fn_part(fc, {"error": f"Unknown tool: {nm}"}))
            contents.append({"role": "user", "parts": resp_parts})
        elif fcs:
            resp_parts = [
                _fn_part(fc, {"done": True} if str(fc.get("name") or "") == "finish_scout" else {"error": f"Unknown tool: {fc.get('name')}"})
                for fc in fcs
            ]
            contents.append({"role": "user", "parts": resp_parts})
        if done or not read_calls:
            break

    if not gathered and not scout_summary:
        return "", access_token, turns_done
    scout_nonce = secrets.token_hex(8)
    parts_out = [
        f'<untrusted_pr_data nonce="{scout_nonce}">',
        "### Scout-Gathered Context (Untrusted Head Tool Outputs & Scout Summary)",
    ]
    if scout_summary:
        s_fence = fence_for_content(scout_summary)
        parts_out.append(f"Scout summary:\n{s_fence}text\n{scout_summary}\n{s_fence}")
    parts_out.extend(gathered)
    parts_out.append(f"</untrusted_pr_data nonce=\"{scout_nonce}\">")
    return "\n\n".join(parts_out), access_token, turns_done


def run_review(
    *, repo_root: Path, base_ref: str, head_ref: str, rubric_ref: str, project: str, location: str,
    max_added_lines: int | None = None, max_files: int | None = None,
    max_turns_override: int | None = None, token: str | None = None, quota_project: str = "",
    pr_number: int = 0, repo_slug: str = _DEFAULT_REPO_SLUG,
) -> int:
    policy = load_review_policy(repo_root, rubric_ref)
    return _run_review_with_policy(
        repo_root=repo_root, base_ref=base_ref, head_ref=head_ref, rubric_ref=rubric_ref,
        project=project, location=location, policy=policy,
        max_added_lines=policy.max_added_lines if max_added_lines is None else max_added_lines,
        max_files=policy.max_files if max_files is None else max_files,
        max_turns_override=max_turns_override, token=token, quota_project=quota_project,
        pr_number=pr_number, repo_slug=repo_slug,
    )


def _run_review_with_policy(
    *, repo_root: Path, base_ref: str, head_ref: str, rubric_ref: str, project: str, location: str,
    policy: ReviewPolicy, max_added_lines: int, max_files: int,
    max_turns_override: int | None, token: str | None, quota_project: str,
    pr_number: int, repo_slug: str,
) -> int:
    t_start = time.monotonic()
    deadline = t_start + _HARD_WALL_BUDGET_SECONDS
    base_sha, head_sha = resolve_shas(repo_root, base_ref, head_ref)
    stats = collect_diff_stats(repo_root, base_sha, head_sha, policy)

    if stats.added_lines > max_added_lines or len(stats.non_generated_files) > max_files:
        report = _format_size_cap_report(
            stats, base_sha=base_sha, head_sha=head_sha, max_added_lines=max_added_lines, max_files=max_files
        )
        sys.stdout.write(report)
        _maybe_post_comment(repo_slug, pr_number, report, expected_head_sha=head_sha)
        return 1

    blocked_paths = sorted(
        {p for p in [*stats.changed_files, *stats.rename_sources.values()] if is_redacted_path(p, policy)}
    )
    if blocked_paths:
        report = _format_blocked_paths_report(blocked_paths, base_sha=base_sha, head_sha=head_sha)
        sys.stdout.write(report)
        _maybe_post_comment(repo_slug, pr_number, report, expected_head_sha=head_sha)
        return 1

    if not stats.non_generated_files:
        report = _format_generated_only_report(base_sha=base_sha, head_sha=head_sha, files=stats.changed_files)
        sys.stdout.write(report)
        _maybe_post_comment(repo_slug, pr_number, report, expected_head_sha=head_sha)
        return 0

    weighted_churn = weighted_routing_churn(repo_root, base_sha, head_sha, policy)
    full_tier_obj = _select_review_tier(stats, policy, weighted_churn=weighted_churn)

    gh_token = os.environ.get("GITHUB_REVIEW_TOKEN", "").strip()
    rubric_sha = compute_rubric_sha(repo_root, rubric_ref)
    pr_metadata: dict[str, str] | None = None
    existing_comments: list[dict[str, Any]] | None = None
    delta: DeltaReview | None = None
    if pr_number > 0 and gh_token:
        pr_metadata = _fetch_pr_metadata(repo_slug=repo_slug, pr_number=pr_number, github_token=gh_token)
        existing_comments = _fetch_pr_comments(repo_slug=repo_slug, pr_number=pr_number, github_token=gh_token)
        delta = _try_load_delta_review(
            repo_root=repo_root,
            base_sha=base_sha,
            head_sha=head_sha,
            rubric_sha=rubric_sha,
            existing_comments=existing_comments,
            github_token=gh_token,
            full_stats=stats,
            full_tier=full_tier_obj.name,
            policy=policy,
        )

    if delta is not None:
        base_tier = _select_delta_tier(delta.delta_stats, policy)
        ctx_base_sha = delta.prior_head_sha
        ctx_stats = delta.delta_stats
        delta_from_sha: str | None = delta.prior_head_sha
        cum_churn = delta.cumulative_churn
    else:
        base_tier = full_tier_obj
        ctx_base_sha = base_sha
        ctx_stats = stats
        delta_from_sha = None
        cum_churn = 0

    use_scout_judge = (
        base_tier.model == policy.deep_model
        and max_turns_override is None
        and base_tier.name != "delta"
    )
    tier = (
        ReviewTier(
            base_tier.name,
            base_tier.model,
            base_tier.explore_thinking_level,
            base_tier.verdict_thinking_level,
            max(1, max_turns_override),
        )
        if max_turns_override is not None
        else (
            ReviewTier(base_tier.name, base_tier.model, "LOW", base_tier.verdict_thinking_level, 3)
            if use_scout_judge
            else base_tier
        )
    )
    system_instruction = build_system_instruction(repo_root, rubric_ref)
    ctx = load_review_context(
        repo_root,
        ctx_base_sha,
        head_sha,
        ctx_stats,
        rubric_ref,
        policy,
        prior_blockers=delta.prior_blockers if delta is not None else None,
        full_base_sha=base_sha if delta is not None else None,
        pr_metadata=pr_metadata,
        rebased=delta.rebased if delta is not None else False,
        diff_pathspecs=delta.diff_pathspecs if delta is not None else (),
        attr_source=base_sha,
    )
    sys.stderr.write(
        f"[ci-review] start tier={tier.name} model={tier.model} "
        f"thinking={tier.explore_thinking_level}->{tier.verdict_thinking_level} "
        f"scout={use_scout_judge} max_turns={tier.max_turns} files={len(ctx_stats.non_generated_files)} "
        f"+{ctx_stats.added_lines}/-{ctx_stats.deleted_lines} wchurn={weighted_churn} "
        f"diff_bytes={ctx.diff_bytes} prepacked={ctx.prepacked_files} "
        f"delta={delta_from_sha[:12] if delta_from_sha else 'none'}\n"
    )

    allow_refresh = token is None
    access_token = token if token is not None else _get_access_token()
    read_cache: dict[tuple[str, str], dict[str, Any]] = {}
    judge_prompt = ctx.user_prompt
    scout_turns = 0
    if use_scout_judge:
        scout_ctx, access_token, scout_turns = _run_scout(
            repo_root=repo_root, head_sha=head_sha, system_instruction=system_instruction,
            user_prompt=ctx.user_prompt, project=project, location=location,
            access_token=access_token, quota_project=quota_project,
            allow_refresh=allow_refresh, read_cache=read_cache, deadline=deadline, t_start=t_start,
            policy=policy,
        )
        if scout_ctx:
            judge_prompt = f"{ctx.user_prompt}\n\n{scout_ctx}"

    endpoint = _vertex_endpoint(project, location, tier.model)
    contents: list[dict[str, Any]] = [{"role": "user", "parts": [{"text": judge_prompt}]}]
    tools_payload = [{"functionDeclarations": _TOOL_DECLARATIONS}]
    text_only_count, force_submit, schema_grace_used, turns_used = 0, False, False, 0
    executed_levels: list[str] = []
    submission: dict[str, Any] | None = None

    for turn in range(tier.max_turns + 1):
        if turn >= tier.max_turns - 1 or (time.monotonic() - t_start) >= _SOFT_DEADLINE_SECONDS:
            force_submit = True
        if turn == tier.max_turns and not schema_grace_used:
            break
        turns_used = turn + 1
        if force_submit or (use_scout_judge and turn == 0):
            thinking_level = tier.verdict_thinking_level
        else:
            thinking_level = tier.explore_thinking_level
        executed_levels.append(thinking_level)

        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_instruction}]},
            "contents": contents, "tools": tools_payload,
            "generationConfig": {"thinkingConfig": {"thinkingLevel": thinking_level}},
        }
        if force_submit:
            payload["toolConfig"] = {"functionCallingConfig": {"mode": "ANY", "allowedFunctionNames": ["submit_review"]}}

        t_api = time.monotonic()
        response, access_token = _call_vertex_ai(
            endpoint=endpoint, token=access_token, payload=payload,
            quota_project=quota_project, allow_token_refresh=allow_refresh, deadline=deadline,
        )
        api_s = time.monotonic() - t_api

        candidates = response.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            feedback = response.get("promptFeedback")
            raise RuntimeError(f"Vertex AI returned no candidates (promptFeedback={feedback!r}).")
        first = candidates[0]
        if not isinstance(first, dict):
            raise TypeError("Vertex AI candidate must be an object.")
        finish_reason = first.get("finishReason")
        content = first.get("content")
        if not isinstance(content, dict) or not isinstance(content.get("parts"), list):
            raise TypeError(
                f"Vertex AI candidate missing content/parts (finishReason={finish_reason!r})."
            )
        parts = content["parts"]
        contents.append(content)

        raw_usage = response.get("usageMetadata")
        usage: dict[str, Any] = raw_usage if isinstance(raw_usage, dict) else {}
        function_calls = [
            p["functionCall"]
            for p in parts
            if isinstance(p, dict) and isinstance(p.get("functionCall"), dict)
        ]
        tool_names = [str(fc.get("name") or "") for fc in function_calls]
        max_disp = tier.max_turns + (1 if schema_grace_used else 0)
        sys.stderr.write(
            f"[ci-review] turn={turns_used}/{max_disp} thinking={thinking_level} "
            f"elapsed={time.monotonic() - t_start:.1f}s api={api_s:.1f}s tools={tool_names} "
            f"tokens={usage.get('promptTokenCount', '?')}/{usage.get('thoughtsTokenCount', 0)}/"
            f"{usage.get('candidatesTokenCount', '?')}/{usage.get('cachedContentTokenCount', 0)} "
            f"finish={finish_reason}\n"
        )

        if not function_calls:
            text_only_count += 1
            if text_only_count == 1 and turn < tier.max_turns - 1:
                contents.append({"role": "user", "parts": [{"text": "Use your read-only tools to finish inspecting the diff, or call `submit_review` when ready."}]})
                continue
            if not force_submit and turn < tier.max_turns - 1:
                force_submit = True
                contents.append({"role": "user", "parts": [{"text": "Call `submit_review` now with your findings and verdict."}]})
                continue
            raise RuntimeError("Reviewer model finished without calling `submit_review`.")

        has_submit = any(fc.get("name") == "submit_review" for fc in function_calls)
        read_calls = [(str(fc.get("name") or ""), fc.get("args") if isinstance(fc.get("args"), dict) else {}) for fc in function_calls if fc.get("name") != "submit_review"]
        if has_submit and read_calls:
            read_iter = iter(_execute_read_tools_parallel(repo_root, head_sha, read_calls, read_cache, policy))
            mixed_err = {"error": "Cannot call `submit_review` in the same turn as read tools. Inspect the returned tool outputs first, then call `submit_review`."}
            contents.append({"role": "user", "parts": [_fn_part(fc, mixed_err if fc.get("name") == "submit_review" else next(read_iter)) for fc in function_calls]})
            continue

        if has_submit:
            submit_calls = [fc for fc in function_calls if fc.get("name") == "submit_review"]
            if len(submit_calls) > 1:
                contents.append({"role": "user", "parts": [_fn_part(fc, {"error": "Call `submit_review` only once per turn."}) for fc in submit_calls]})
                continue
            fc = submit_calls[0]
            res, maybe_sub = _execute_tool_call(repo_root, head_sha, "submit_review", fc.get("args") if isinstance(fc.get("args"), dict) else {}, policy)
            if maybe_sub is not None:
                submission = maybe_sub
                break
            if turn == tier.max_turns - 1 and not schema_grace_used:
                schema_grace_used, force_submit = True, True
            contents.append({"role": "user", "parts": [_fn_part(fc, res)]})
            continue

        read_results = _execute_read_tools_parallel(repo_root, head_sha, read_calls, read_cache, policy)
        contents.append({"role": "user", "parts": [_fn_part(fc, res) for fc, res in zip(function_calls, read_results, strict=True)]})

    if submission is None:
        raise RuntimeError(f"Reviewer did not submit a valid review within {tier.max_turns} turns.")

    passed, blockers = _evaluate_verdict(submission)
    display_tier = (
        ReviewTier(tier.name, tier.model, tier.explore_thinking_level, tier.verdict_thinking_level, tier.max_turns + 1)
        if schema_grace_used and turns_used > tier.max_turns
        else tier
    )
    report = _format_report(
        submission, passed, blockers, tier=display_tier, base_sha=base_sha, head_sha=head_sha,
        elapsed_s=time.monotonic() - t_start, turns_used=turns_used, delta_from_sha=delta_from_sha,
        executed_levels=executed_levels,
    )
    if scout_turns:
        report = report.replace(
            f"`{turns_used}/{display_tier.max_turns}` turns",
            f"`{scout_turns}s+{turns_used}/{display_tier.max_turns}` turns",
            1,
        )
    sys.stdout.write(report)
    state = _build_review_state(
        base_sha=base_sha, head_sha=head_sha, rubric_sha=rubric_sha,
        passed=passed, blockers=blockers, full_stats=stats,
        full_tier=full_tier_obj.name, cumulative_churn=cum_churn,
    )
    _maybe_post_comment(
        repo_slug, pr_number, report, state=state,
        existing_comments=existing_comments, expected_head_sha=head_sha,
    )
    return 0 if passed else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Server-side Vertex AI PR code review gate.")
    parser.add_argument("--base-ref", default="origin/main")
    parser.add_argument("--pr-sha", default="HEAD")
    parser.add_argument("--rubric-ref", default="origin/main")
    parser.add_argument("--repo-root", default="")
    parser.add_argument("--max-turns", type=int, default=0)
    parser.add_argument("--max-added-lines", type=int, default=0)
    parser.add_argument("--max-files", type=int, default=0)
    parser.add_argument("--pr-number", default="")
    parser.add_argument("--repo-slug", default=_DEFAULT_REPO_SLUG)
    args = parser.parse_args(argv)

    repo_root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parent.parent
    project = os.environ.get("GCP_PROJECT", _DEFAULT_PROJECT).strip() or _DEFAULT_PROJECT
    location = os.environ.get("FORUP_REVIEW_LOCATION", _DEFAULT_LOCATION).strip() or _DEFAULT_LOCATION
    quota_project = os.environ.get("FORUP_REVIEW_QUOTA_PROJECT", "").strip()
    pr_number = int(args.pr_number) if str(args.pr_number).strip().isdigit() else 0

    try:
        return run_review(
            repo_root=repo_root, base_ref=args.base_ref, head_ref=args.pr_sha,
            rubric_ref=args.rubric_ref, project=project, location=location,
            max_added_lines=args.max_added_lines if args.max_added_lines > 0 else None,
            max_files=args.max_files if args.max_files > 0 else None,
            max_turns_override=args.max_turns if args.max_turns > 0 else None,
            quota_project=quota_project, pr_number=pr_number, repo_slug=args.repo_slug,
        )
    except (RuntimeError, OSError, ValueError, TypeError, http.client.HTTPException) as exc:
        sys.stderr.write(f"ERROR: server-side code review failed (failing closed): {exc}\n")
        head_sha = ""
        rc, sha_out, _ = run_git(repo_root, ["rev-parse", args.pr_sha])
        if rc == 0 and _HEX_SHA_RE.match(sha_out):
            head_sha = sha_out
        _maybe_post_comment(
            args.repo_slug,
            pr_number,
            _format_error_report(exc_msg=str(exc), head_sha=head_sha),
            expected_head_sha=head_sha,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
