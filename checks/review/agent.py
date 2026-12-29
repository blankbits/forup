"""Tier routing, structured verdict validation, Scout-then-Judge orchestration, and review loop."""

from __future__ import annotations

import http.client
import json
import os
import secrets
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from checks.review.context import (
    build_system_instruction,
    fence_for_content,
    load_review_context,
)
from checks.review.git_tools import (
    REGULAR_BLOB_MODES,
    DiffStatSummary,
    collect_diff_stats,
    execute_read_tools_parallel,
    resolve_shas,
    run_git,
    run_git_bytes,
    tool_list_files,
    tool_read_file,
    tool_search_repo,
    weighted_routing_churn,
)
from checks.review.github import (
    DeltaReview,
    build_review_state,
    fetch_pr_comments,
    fetch_pr_metadata,
    maybe_post_comment,
    post_inline_pr_review,
    try_load_delta_review,
)
from checks.review.policy import (
    DEFAULT_POLICY,
    ReviewPolicy,
    compute_rubric_sha,
    is_gate_path,
    is_high_risk_path,
    is_redacted_path,
    load_review_policy,
    strip_rel_prefix,
)
from checks.review.render import (
    estimate_cost_usd,
    format_blocked_paths_report,
    format_generated_only_report,
    format_report,
    format_size_cap_report,
    log_event,
)
from checks.review.vertex import call_vertex_ai, get_access_token, vertex_endpoint

DEFAULT_REPO_SLUG = "blankbits/forup"
SOFT_DEADLINE_SECONDS = 450.0
HARD_WALL_BUDGET_SECONDS = 540.0
VALID_SEVERITIES = frozenset({"Blocker", "Warning", "Cleanup"})
VALID_THINKING_LEVELS = frozenset({"MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"})
VALID_LENSES = frozenset({
    "Gate Integrity & Self-Modification",
    "Correctness, Lifecycle & Regression Risk",
    "Shared Primitives & Consumer Parity",
    "Security & Packaging",
    "Python & Data Pipelines",
    "Web, Async JS/TS & Frontend",
})

TOOL_DECLARATIONS: list[dict[str, Any]] = [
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
            "exists; verdict='PASS' only when 0 Blockers exist. Warning and Cleanup are advisory."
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
                            "lens": {"type": "STRING", "enum": sorted(VALID_LENSES)},
                            "path": {"type": "STRING", "description": "Repo-relative POSIX path, or 'PR' for cross-PR findings."},
                            "start_line": {"type": "INTEGER", "description": "1-indexed start line (>= 1 for files, 0 for 'PR')."},
                            "end_line": {"type": "INTEGER", "description": "Optional 1-indexed end line (>= start_line)."},
                            "issue": {"type": "STRING"},
                            "fix": {"type": "STRING"},
                        },
                        "required": ["severity", "lens", "path", "start_line", "issue", "fix"],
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

SCOUT_TOOL_DECLARATIONS: list[dict[str, Any]] = [
    *TOOL_DECLARATIONS[:3],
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


def _apply_tier_env_overrides(tier: ReviewTier) -> ReviewTier:
    env_model = os.environ.get("FORUP_REVIEW_MODEL", "").strip()
    env_thinking = os.environ.get("FORUP_REVIEW_THINKING_LEVEL", "").strip().upper()
    model = env_model or tier.model
    if env_thinking in VALID_THINKING_LEVELS:
        return ReviewTier(tier.name, model, env_thinking, env_thinking, tier.max_turns)
    return ReviewTier(tier.name, model, tier.explore_thinking_level, tier.verdict_thinking_level, tier.max_turns)


def select_review_tier(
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


def select_delta_tier(delta_stats: DiffStatSummary, policy: ReviewPolicy = DEFAULT_POLICY) -> ReviewTier:
    risk_paths = [
        *delta_stats.non_generated_files,
        *(delta_stats.rename_sources[p] for p in delta_stats.non_generated_files if p in delta_stats.rename_sources),
    ]
    delta_has_gate = any(is_gate_path(p, policy) for p in risk_paths)
    delta_has_high_risk = any(is_high_risk_path(p, policy) for p in risk_paths)
    delta_churn = delta_stats.added_lines + delta_stats.deleted_lines
    use_deep = delta_has_gate or (delta_has_high_risk and delta_churn > 80)
    tier = ReviewTier("delta", policy.deep_model if use_deep else policy.fast_model, "MEDIUM", "HIGH" if use_deep else "MEDIUM", 4)
    return _apply_tier_env_overrides(tier)


def _path_exists_at_head(repo_root: Path, head_sha: str, rel_path: str) -> bool:
    rc, out, _ = run_git(repo_root, ["--literal-pathspecs", "ls-tree", "-z", head_sha, "--", rel_path])
    if rc != 0 or not out:
        return False
    meta = out.split("\x00", 1)[0].split("\t", 1)[0].split()
    return len(meta) >= 3 and meta[1] == "blob" and meta[0] in REGULAR_BLOB_MODES


def _blob_line_count(repo_root: Path, head_sha: str, rel_path: str) -> int | None:
    if not _path_exists_at_head(repo_root, head_sha, rel_path):
        return None
    rc, data, _ = run_git_bytes(repo_root, ["show", f"{head_sha}:{rel_path}"])
    if rc != 0 or b"\x00" in data[:4096]:
        return None
    return max(1, len(data.decode("utf-8", errors="replace").splitlines()))


def validate_submission(
    args: dict[str, Any],
    *, repo_root: Path | None = None, head_sha: str = "",
    valid_paths: frozenset[str] | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    verdict = args.get("verdict")
    if verdict not in {"PASS", "FAIL"}:
        return None, "`verdict` must be 'PASS' or 'FAIL'."
    coverage = args.get("coverage_summary")
    if not isinstance(coverage, str) or not coverage.strip():
        return None, "`coverage_summary` must be a non-empty string."
    findings_raw = args.get("findings")
    if not isinstance(findings_raw, list):
        return None, "`findings` must be an array."

    findings: list[dict[str, Any]] = []
    blocker_count = 0
    for idx, item in enumerate(findings_raw):
        if not isinstance(item, dict):
            return None, f"findings[{idx}] must be an object."
        severity = item.get("severity")
        if severity not in VALID_SEVERITIES:
            return None, f"findings[{idx}].severity must be Blocker, Warning, or Cleanup."
        if severity == "Blocker":
            blocker_count += 1
        lens = item.get("lens")
        if not isinstance(lens, str) or lens.strip() not in VALID_LENSES:
            return None, f"findings[{idx}].lens must be one of: {', '.join(sorted(VALID_LENSES))}."
        path_raw = item.get("path")
        if not isinstance(path_raw, str) or not path_raw.strip():
            return None, f"findings[{idx}].path must be a non-empty string (repo-relative POSIX path or 'PR')."
        norm_path = path_raw.strip()
        start_raw, end_raw = item.get("start_line"), item.get("end_line")
        if isinstance(start_raw, bool) or (end_raw is not None and isinstance(end_raw, bool)):
            return None, f"findings[{idx}].start_line/end_line must be integers."
        if norm_path == "PR":
            if start_raw not in (None, 0) or end_raw not in (None, 0):
                return None, f"findings[{idx}] with path='PR' must use start_line=0 and end_line=0 (or omit end_line)."
            start_line, end_line = 0, 0
        else:
            if "\x00" in norm_path or norm_path.startswith("/") or norm_path.startswith(":"):
                return None, f"findings[{idx}].path must be a clean repo-relative POSIX path."
            norm_path = strip_rel_prefix(norm_path)
            if not norm_path or ".." in norm_path.split("/"):
                return None, f"findings[{idx}].path must not contain traversal ('..')."
            in_valid = valid_paths is not None and norm_path in valid_paths
            if not in_valid and repo_root is not None and head_sha and not _path_exists_at_head(repo_root, head_sha, norm_path):
                return None, f"findings[{idx}].path '{norm_path}' does not exist in changed files or at {head_sha[:12]}."
            if not isinstance(start_raw, int) or start_raw < 1:
                return None, f"findings[{idx}].start_line must be an integer >= 1."
            start_line = start_raw
            if end_raw is None:
                end_line = start_line
            elif not isinstance(end_raw, int) or end_raw < start_line:
                return None, f"findings[{idx}].end_line must be an integer >= start_line ({start_line})."
            else:
                end_line = end_raw
            if repo_root is not None and head_sha:
                total_lines = _blob_line_count(repo_root, head_sha, norm_path)
                if total_lines is not None and (start_line > total_lines or end_line > total_lines):
                    return None, f"findings[{idx}] line range {start_line}-{end_line} exceeds {norm_path} length ({total_lines} lines)."
        normalized: dict[str, Any] = {
            "severity": str(severity),
            "lens": lens.strip(),
            "path": norm_path,
            "start_line": start_line,
            "end_line": end_line,
        }
        for key in ("issue", "fix"):
            val = item.get(key)
            if not isinstance(val, str) or not val.strip():
                return None, f"findings[{idx}].{key} must be a non-empty string."
            normalized[key] = val.strip()
        findings.append(normalized)

    if verdict == "PASS" and blocker_count > 0:
        return None, f"Contradictory verdict: verdict='PASS' cannot include {blocker_count} [Blocker] finding(s). Set verdict='FAIL' or downgrade non-blocking findings."
    if verdict == "FAIL" and blocker_count == 0:
        return None, "Contradictory verdict: verdict='FAIL' requires at least one [Blocker] finding. Set verdict='PASS' or add the verified [Blocker] finding."

    notes_raw = args.get("pre_existing_notes")
    if notes_raw is None:
        notes_raw = []
    if not isinstance(notes_raw, list) or not all(isinstance(n, str) for n in notes_raw):
        return None, "`pre_existing_notes` must be an array of strings."

    return {
        "verdict": verdict,
        "coverage_summary": coverage.strip(),
        "findings": findings,
        "pre_existing_notes": [n.strip() for n in notes_raw if n.strip()][:3],
    }, None


def evaluate_verdict(submission: dict[str, Any]) -> tuple[bool, list[dict[str, Any]]]:
    blockers = [f for f in submission["findings"] if f["severity"] == "Blocker"]
    return submission["verdict"] == "PASS" and len(blockers) == 0, blockers


def execute_tool_call(
    repo_root: Path, head_sha: str, name: str, args: dict[str, Any],
    policy: ReviewPolicy = DEFAULT_POLICY, *, valid_paths: frozenset[str] | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if name == "read_file":
        return tool_read_file(repo_root, head_sha, args, policy), None
    if name == "search_repo":
        return tool_search_repo(repo_root, head_sha, args, policy), None
    if name == "list_files":
        return tool_list_files(repo_root, head_sha, args, policy), None
    if name == "submit_review":
        submission, err = validate_submission(args, repo_root=repo_root, head_sha=head_sha, valid_paths=valid_paths)
        if err is not None:
            return {"error": f"Invalid submit_review arguments: {err}"}, None
        return {"accepted": True}, submission
    return {"error": f"Unknown tool: {name}"}, None


def execute_read_batch(
    repo_root: Path, head_sha: str, calls: list[tuple[str, dict[str, Any]]],
    cache: dict[tuple[str, str], dict[str, Any]], policy: ReviewPolicy = DEFAULT_POLICY,
) -> list[dict[str, Any]]:
    return execute_read_tools_parallel(calls, cache, lambda name, args: execute_tool_call(repo_root, head_sha, name, args, policy)[0])


def _fn_part(fc_obj: dict[str, Any], payload_res: dict[str, Any]) -> dict[str, Any]:
    fn_resp: dict[str, Any] = {"name": str(fc_obj.get("name") or ""), "response": payload_res}
    if isinstance((fc_id := fc_obj.get("id")), str) and fc_id:
        fn_resp["id"] = fc_id
    return {"functionResponse": fn_resp}


def _append_user_nudge(contents: list[dict[str, Any]], text: str) -> None:
    if contents and contents[-1].get("role") == "user" and isinstance(contents[-1].get("parts"), list):
        parts: list[Any] = contents[-1]["parts"]
        fn_resps = [p["functionResponse"] for p in parts if isinstance(p, dict) and isinstance(p.get("functionResponse"), dict)]
        if fn_resps:
            last_resp = fn_resps[-1].get("response")
            updated = dict(last_resp) if isinstance(last_resp, dict) else {}
            prev = str(updated.get("_review_note") or "").strip()
            updated["_review_note"] = f"{prev} {text}".strip() if prev else text
            fn_resps[-1]["response"] = updated
            return
        parts.append({"text": text})
        return
    contents.append({"role": "user", "parts": [{"text": text}]})


def _add_usage(totals: dict[str, int] | None, usage: dict[str, Any], prefix: str) -> None:
    if totals is None:
        return
    for src, dst in (("promptTokenCount", "prompt"), ("thoughtsTokenCount", "thoughts"), ("candidatesTokenCount", "output"), ("cachedContentTokenCount", "cached")):
        val = usage.get(src)
        if isinstance(val, int) and not isinstance(val, bool) and val > 0:
            totals[f"{prefix}_{dst}"] = totals.get(f"{prefix}_{dst}", 0) + val


def run_scout(
    *, repo_root: Path, head_sha: str, system_instruction: str, user_prompt: str,
    project: str, location: str, access_token: str, quota_project: str,
    allow_refresh: bool, read_cache: dict[tuple[str, str], dict[str, Any]],
    deadline: float, t_start: float, policy: ReviewPolicy = DEFAULT_POLICY,
    usage_totals: dict[str, int] | None = None,
) -> tuple[str, str, int]:
    scout_endpoint = vertex_endpoint(project, location, policy.fast_model)
    scout_prompt = (
        user_prompt
        + "\n\n[SCOUT PHASE] Do NOT review or render a verdict. In 1–2 parallel batches, fetch only "
        "callers, shared contracts, schemas, or tests missing from the diff/pre-packed files that a "
        "senior Judge needs to verify defects. Call `finish_scout` when ready (or stop after reads)."
    )
    contents: list[dict[str, Any]] = [{"role": "user", "parts": [{"text": scout_prompt}]}]
    tools_payload = [{"functionDeclarations": SCOUT_TOOL_DECLARATIONS}]
    gathered: list[str] = []
    used_bytes, scout_summary, turns_done = 0, "", 0

    for turn in range(2):
        if time.monotonic() >= deadline - 60.0:
            break
        turns_done = turn + 1
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_instruction}]},
            "contents": contents, "tools": tools_payload,
            "generationConfig": {"thinkingConfig": {"thinkingLevel": "LOW"}},
        }
        try:
            t_api = time.monotonic()
            response, access_token = call_vertex_ai(
                endpoint=scout_endpoint, token=access_token, payload=payload,
                quota_project=quota_project, allow_token_refresh=allow_refresh, deadline=deadline,
            )
        except (RuntimeError, OSError, TimeoutError, http.client.HTTPException, json.JSONDecodeError, ValueError) as exc:
            log_event("scout_error", severity="WARNING", error=str(exc))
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
        _add_usage(usage_totals, usage, "scout")
        log_event(
            "scout_turn", turn=turns_done, max_turns=2, model=policy.fast_model, thinking="LOW",
            elapsed_s=round(time.monotonic() - t_start, 2), api_s=round(time.monotonic() - t_api, 2),
            tools=[str(fc.get("name") or "") for fc in fcs],
            prompt_tokens=usage.get("promptTokenCount", 0), thoughts_tokens=usage.get("thoughtsTokenCount", 0),
            output_tokens=usage.get("candidatesTokenCount", 0), cached_tokens=usage.get("cachedContentTokenCount", 0),
        )
        read_calls: list[tuple[str, dict[str, Any]]] = []
        done = False
        for fc in fcs:
            nm = str(fc.get("name") or "")
            args = fc.get("args") if isinstance(fc.get("args"), dict) else {}
            if nm == "finish_scout":
                scout_summary, done = str(args.get("summary") or "").strip(), True
            elif nm in {"read_file", "search_repo", "list_files"}:
                read_calls.append((nm, args))
        if read_calls:
            results = execute_read_batch(repo_root, head_sha, read_calls, read_cache, policy)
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
            resp_parts = [
                _fn_part(fc, {"done": True}) if str(fc.get("name") or "") == "finish_scout"
                else (_fn_part(fc, next(res_iter)) if str(fc.get("name") or "") in {"read_file", "search_repo", "list_files"} else _fn_part(fc, {"error": f"Unknown tool: {fc.get('name')}"}))
                for fc in fcs
            ]
            contents.append({"role": "user", "parts": resp_parts})
        elif fcs:
            contents.append({"role": "user", "parts": [_fn_part(fc, {"done": True} if str(fc.get("name") or "") == "finish_scout" else {"error": f"Unknown tool: {fc.get('name')}"}) for fc in fcs]})
        if done or not read_calls:
            break

    if not gathered and not scout_summary:
        return "", access_token, turns_done
    scout_nonce = secrets.token_hex(8)
    parts_out = [f'<untrusted_pr_data nonce="{scout_nonce}">', "### Scout-Gathered Context (Untrusted Head Tool Outputs & Scout Summary)"]
    if scout_summary:
        s_fence = fence_for_content(scout_summary)
        parts_out.append(f"Scout summary:\n{s_fence}text\n{scout_summary}\n{s_fence}")
    parts_out.extend(gathered)
    parts_out.append(f'</untrusted_pr_data nonce="{scout_nonce}">')
    return "\n\n".join(parts_out), access_token, turns_done


def run_review(
    *, repo_root: Path, base_ref: str, head_ref: str, rubric_ref: str, project: str, location: str,
    max_added_lines: int | None = None, max_files: int | None = None,
    max_turns_override: int | None = None, token: str | None = None, quota_project: str = "",
    pr_number: int = 0, repo_slug: str = DEFAULT_REPO_SLUG,
) -> int:
    policy = load_review_policy(repo_root, rubric_ref)
    t_start = time.monotonic()
    deadline = t_start + HARD_WALL_BUDGET_SECONDS
    max_lines = policy.max_added_lines if max_added_lines is None else max_added_lines
    max_f = policy.max_files if max_files is None else max_files
    base_sha, head_sha = resolve_shas(repo_root, base_ref, head_ref)
    stats = collect_diff_stats(repo_root, base_sha, head_sha, policy)

    if stats.added_lines > max_lines or len(stats.non_generated_files) > max_f:
        report = format_size_cap_report(stats, base_sha=base_sha, head_sha=head_sha, max_added_lines=max_lines, max_files=max_f)
        sys.stdout.write(report)
        maybe_post_comment(repo_slug, pr_number, report, expected_head_sha=head_sha)
        return 1
    blocked_paths = sorted({p for p in [*stats.changed_files, *stats.rename_sources.values()] if is_redacted_path(p, policy)})
    if blocked_paths:
        report = format_blocked_paths_report(blocked_paths, base_sha=base_sha, head_sha=head_sha)
        sys.stdout.write(report)
        maybe_post_comment(repo_slug, pr_number, report, expected_head_sha=head_sha)
        return 1
    if not stats.non_generated_files:
        report = format_generated_only_report(base_sha=base_sha, head_sha=head_sha, files=stats.changed_files)
        sys.stdout.write(report)
        maybe_post_comment(repo_slug, pr_number, report, expected_head_sha=head_sha)
        return 0

    weighted_churn = weighted_routing_churn(repo_root, base_sha, head_sha, policy)
    full_tier_obj = select_review_tier(stats, policy, weighted_churn=weighted_churn)
    gh_token = os.environ.get("GITHUB_REVIEW_TOKEN", "").strip()
    rubric_sha = compute_rubric_sha(repo_root, rubric_ref)
    pr_metadata: dict[str, str] | None = None
    existing_comments: list[dict[str, Any]] | None = None
    delta: DeltaReview | None = None
    if pr_number > 0 and gh_token:
        pr_metadata = fetch_pr_metadata(repo_slug=repo_slug, pr_number=pr_number, github_token=gh_token)
        existing_comments = fetch_pr_comments(repo_slug=repo_slug, pr_number=pr_number, github_token=gh_token)
        delta = try_load_delta_review(
            repo_root=repo_root, base_sha=base_sha, head_sha=head_sha, rubric_sha=rubric_sha,
            existing_comments=existing_comments, github_token=gh_token,
            full_stats=stats, full_tier=full_tier_obj.name, policy=policy,
        )

    if delta is not None:
        base_tier, ctx_base_sha, ctx_stats, delta_from_sha, cum_churn = select_delta_tier(delta.delta_stats, policy), delta.prior_head_sha, delta.delta_stats, delta.prior_head_sha, delta.cumulative_churn
    else:
        base_tier, ctx_base_sha, ctx_stats, delta_from_sha, cum_churn = full_tier_obj, base_sha, stats, None, 0

    use_scout_judge = base_tier.model == policy.deep_model and max_turns_override is None and base_tier.name != "delta"
    if max_turns_override is not None:
        tier = ReviewTier(base_tier.name, base_tier.model, base_tier.explore_thinking_level, base_tier.verdict_thinking_level, max(1, max_turns_override))
    elif use_scout_judge:
        # Keep Judge at verdict_thinking_level across all Judge turns (fixes PR #23/#25 Turn-2 drop to LOW).
        tier = ReviewTier(base_tier.name, base_tier.model, base_tier.verdict_thinking_level, base_tier.verdict_thinking_level, 3)
    else:
        tier = base_tier
    valid_paths = frozenset([*stats.changed_files, *stats.rename_sources.values()])
    system_instruction = build_system_instruction(repo_root, rubric_ref)
    ctx = load_review_context(
        repo_root, ctx_base_sha, head_sha, ctx_stats, rubric_ref, policy,
        prior_blockers=delta.prior_blockers if delta is not None else None,
        full_base_sha=base_sha if delta is not None else None,
        pr_metadata=pr_metadata, rebased=delta.rebased if delta is not None else False,
        diff_pathspecs=delta.diff_pathspecs if delta is not None else (), attr_source=base_sha,
    )
    log_event(
        "review_start", pr_number=pr_number, tier=tier.name, model=tier.model,
        thinking=f"{tier.explore_thinking_level}->{tier.verdict_thinking_level}",
        scout=use_scout_judge, max_turns=tier.max_turns, files=len(ctx_stats.non_generated_files),
        added_lines=ctx_stats.added_lines, deleted_lines=ctx_stats.deleted_lines,
        weighted_churn=weighted_churn, diff_bytes=ctx.diff_bytes, prepacked=ctx.prepacked_files,
        delta_from=delta_from_sha[:12] if delta_from_sha else None,
    )

    allow_refresh = token is None
    access_token = token if token is not None else get_access_token()
    read_cache: dict[tuple[str, str], dict[str, Any]] = {}
    usage_totals: dict[str, int] = {}
    judge_prompt = ctx.user_prompt
    scout_turns = 0
    if use_scout_judge:
        scout_ctx, access_token, scout_turns = run_scout(
            repo_root=repo_root, head_sha=head_sha, system_instruction=system_instruction,
            user_prompt=ctx.user_prompt, project=project, location=location,
            access_token=access_token, quota_project=quota_project,
            allow_refresh=allow_refresh, read_cache=read_cache, deadline=deadline, t_start=t_start,
            policy=policy, usage_totals=usage_totals,
        )
        if scout_ctx:
            judge_prompt = f"{ctx.user_prompt}\n\n{scout_ctx}"

    endpoint = vertex_endpoint(project, location, tier.model)
    contents: list[dict[str, Any]] = [{"role": "user", "parts": [{"text": judge_prompt}]}]
    tools_payload = [{"functionDeclarations": TOOL_DECLARATIONS}]
    text_only_count, force_submit, final_nudge_sent, schema_grace_used, turns_used = 0, False, False, False, 0
    executed_levels: list[str] = []
    submission: dict[str, Any] | None = None

    for turn in range(tier.max_turns + 1):
        if turn >= tier.max_turns - 1 or (time.monotonic() - t_start) >= SOFT_DEADLINE_SECONDS:
            force_submit = True
        if turn == tier.max_turns and not schema_grace_used:
            break
        if force_submit and not final_nudge_sent:
            # Inject into functionResponse (or append to trailing text turn) to keep alternating roles and preserve prefix cache.
            _append_user_nudge(
                contents,
                "This is your final turn. Do NOT call read tools; call `submit_review` now with your complete `coverage_summary` and `findings`.",
            )
            final_nudge_sent = True
        turns_used = turn + 1
        thinking_level = tier.verdict_thinking_level if force_submit else tier.explore_thinking_level
        executed_levels.append(thinking_level)
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_instruction}]},
            "contents": contents, "tools": tools_payload,
            "generationConfig": {"thinkingConfig": {"thinkingLevel": thinking_level}},
        }
        t_api = time.monotonic()
        response, access_token = call_vertex_ai(
            endpoint=endpoint, token=access_token, payload=payload,
            quota_project=quota_project, allow_token_refresh=allow_refresh, deadline=deadline,
        )
        api_s = time.monotonic() - t_api
        candidates = response.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            raise RuntimeError(f"Vertex AI returned no candidates (promptFeedback={response.get('promptFeedback')!r}).")
        first = candidates[0]
        if not isinstance(first, dict):
            raise TypeError("Vertex AI candidate must be an object.")
        finish_reason, content = first.get("finishReason"), first.get("content")
        if not isinstance(content, dict) or not isinstance(content.get("parts"), list) or not content["parts"]:
            if finish_reason == "MALFORMED_FUNCTION_CALL" and (turn < tier.max_turns - 1 or not schema_grace_used):
                log_event("malformed_function_call", severity="WARNING", turn=turns_used)
                if turn == tier.max_turns - 1 and not schema_grace_used:
                    schema_grace_used = True
                _append_user_nudge(contents, "Your previous tool call was malformed. Retry with valid JSON arguments.")
                continue
            raise TypeError(f"Vertex AI candidate missing content/parts (finishReason={finish_reason!r}).")
        parts = content["parts"]
        contents.append(content)
        raw_usage = response.get("usageMetadata")
        usage: dict[str, Any] = raw_usage if isinstance(raw_usage, dict) else {}
        _add_usage(usage_totals, usage, "judge")
        function_calls = [p["functionCall"] for p in parts if isinstance(p, dict) and isinstance(p.get("functionCall"), dict)]
        max_disp = tier.max_turns + (1 if schema_grace_used else 0)
        log_event(
            "judge_turn", turn=turns_used, max_turns=max_disp, thinking=thinking_level,
            elapsed_s=round(time.monotonic() - t_start, 2), api_s=round(api_s, 2),
            tools=[str(fc.get("name") or "") for fc in function_calls],
            prompt_tokens=usage.get("promptTokenCount", 0), thoughts_tokens=usage.get("thoughtsTokenCount", 0),
            output_tokens=usage.get("candidatesTokenCount", 0), cached_tokens=usage.get("cachedContentTokenCount", 0),
            finish=finish_reason,
        )
        if not function_calls:
            text_only_count += 1
            if text_only_count == 1 and not force_submit and turn < tier.max_turns - 1:
                contents.append({"role": "user", "parts": [{"text": "Use your read-only tools to finish inspecting the diff, or call `submit_review` when ready."}]})
                continue
            if turn < tier.max_turns - 1:
                force_submit = True
                contents.append({"role": "user", "parts": [{"text": "Call `submit_review` now with your complete `coverage_summary` and `findings`."}]})
                final_nudge_sent = True
                continue
            if turn == tier.max_turns - 1 and not schema_grace_used:
                schema_grace_used = True
                contents.append({"role": "user", "parts": [{"text": "Call `submit_review` now with your complete `coverage_summary` and `findings`."}]})
                final_nudge_sent = True
                continue
            raise RuntimeError("Reviewer model finished without calling `submit_review`.")
        has_submit = any(fc.get("name") == "submit_review" for fc in function_calls)
        read_calls = [(str(fc.get("name") or ""), fc.get("args") if isinstance(fc.get("args"), dict) else {}) for fc in function_calls if fc.get("name") != "submit_review"]
        if has_submit and read_calls:
            if force_submit:
                if turn == tier.max_turns - 1 and not schema_grace_used:
                    schema_grace_used = True
                read_err = {"error": "Final turn budget reached; read tools are disabled. Call `submit_review` now."}
                mixed_err = {"error": "Cannot call `submit_review` in the same turn as read tools. Call `submit_review` alone now."}
                contents.append({"role": "user", "parts": [_fn_part(fc, mixed_err if fc.get("name") == "submit_review" else read_err) for fc in function_calls]})
                continue
            read_iter = iter(execute_read_batch(repo_root, head_sha, read_calls, read_cache, policy))
            mixed_err = {"error": "Cannot call `submit_review` in the same turn as read tools. Inspect the returned tool outputs first, then call `submit_review`."}
            contents.append({"role": "user", "parts": [_fn_part(fc, mixed_err if fc.get("name") == "submit_review" else next(read_iter)) for fc in function_calls]})
            continue
        if has_submit:
            submit_calls = [fc for fc in function_calls if fc.get("name") == "submit_review"]
            if len(submit_calls) > 1:
                if turn == tier.max_turns - 1 and not schema_grace_used:
                    schema_grace_used = True
                contents.append({"role": "user", "parts": [_fn_part(fc, {"error": "Call `submit_review` only once per turn."}) for fc in submit_calls]})
                continue
            fc = submit_calls[0]
            res, maybe_sub = execute_tool_call(repo_root, head_sha, "submit_review", fc.get("args") if isinstance(fc.get("args"), dict) else {}, policy, valid_paths=valid_paths)
            if maybe_sub is not None:
                submission = maybe_sub
                break
            log_event("submit_validation_error", severity="WARNING", turn=turns_used, error=str(res.get("error") or ""))
            if turn == tier.max_turns - 1 and not schema_grace_used:
                schema_grace_used, force_submit = True, True
            contents.append({"role": "user", "parts": [_fn_part(fc, res)]})
            continue
        if force_submit:
            read_err = {"error": "Final turn budget reached; read tools are disabled. Call `submit_review` now."}
            if turn == tier.max_turns - 1 and not schema_grace_used:
                schema_grace_used = True
            contents.append({"role": "user", "parts": [_fn_part(fc, read_err) for fc in function_calls]})
            continue
        read_results = execute_read_batch(repo_root, head_sha, read_calls, read_cache, policy)
        contents.append({"role": "user", "parts": [_fn_part(fc, res) for fc, res in zip(function_calls, read_results, strict=True)]})

    if submission is None:
        raise RuntimeError(f"Reviewer did not submit a valid review within {tier.max_turns} turns.")

    passed, blockers = evaluate_verdict(submission)
    elapsed_s = time.monotonic() - t_start
    total_prompt = usage_totals.get("scout_prompt", 0) + usage_totals.get("judge_prompt", 0)
    total_cached = usage_totals.get("scout_cached", 0) + usage_totals.get("judge_cached", 0)
    cost_usd = round(
        estimate_cost_usd(policy.fast_model, usage_totals.get("scout_prompt", 0), usage_totals.get("scout_cached", 0), usage_totals.get("scout_output", 0) + usage_totals.get("scout_thoughts", 0))
        + estimate_cost_usd(tier.model, usage_totals.get("judge_prompt", 0), usage_totals.get("judge_cached", 0), usage_totals.get("judge_output", 0) + usage_totals.get("judge_thoughts", 0)),
        5,
    )
    display_tier = ReviewTier(tier.name, tier.model, tier.explore_thinking_level, tier.verdict_thinking_level, tier.max_turns + 1) if schema_grace_used and turns_used > tier.max_turns else tier
    report = format_report(
        submission, passed, blockers, tier_name=display_tier.name, model=display_tier.model,
        explore_thinking_level=display_tier.explore_thinking_level, verdict_thinking_level=display_tier.verdict_thinking_level,
        max_turns=display_tier.max_turns, base_sha=base_sha, head_sha=head_sha,
        elapsed_s=elapsed_s, turns_used=turns_used, delta_from_sha=delta_from_sha,
        executed_levels=executed_levels, scout_turns=scout_turns,
    )
    sys.stdout.write(report)
    state = build_review_state(
        base_sha=base_sha, head_sha=head_sha, rubric_sha=rubric_sha,
        passed=passed, blockers=blockers, full_stats=stats,
        full_tier=full_tier_obj.name, cumulative_churn=cum_churn,
    )
    posted = maybe_post_comment(repo_slug, pr_number, report, state=state, existing_comments=existing_comments, expected_head_sha=head_sha)
    if posted and pr_number > 0 and gh_token and submission["findings"]:
        post_inline_pr_review(
            repo_root=repo_root, repo_slug=repo_slug, pr_number=pr_number,
            base_sha=base_sha, head_sha=head_sha, findings=submission["findings"],
            github_token=gh_token, attr_source=base_sha,
        )
    log_event(
        "review_complete", pr_number=pr_number, tier=display_tier.name, model=display_tier.model,
        passed=passed, blocker_count=len(blockers), finding_count=len(submission["findings"]),
        scout_turns=scout_turns, judge_turns=turns_used, elapsed_s=round(elapsed_s, 2),
        prompt_tokens=total_prompt, cached_tokens=total_cached,
        cache_hit_ratio=round(total_cached / total_prompt, 3) if total_prompt else 0.0,
        estimated_cost_usd=cost_usd, delta=bool(delta_from_sha),
    )
    return 0 if passed else 1
