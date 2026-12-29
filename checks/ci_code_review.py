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
import http.client
import json
import os
import secrets
import sys
import time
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
from checks.review.github import (  # noqa: E402
    HEX_SHA_RE,
    DeltaReview,
    build_review_state,
    fetch_pr_comments,
    fetch_pr_metadata,
    maybe_post_comment,
    post_inline_pr_review,
    try_load_delta_review,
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
from checks.review.render import (  # noqa: E402
    estimate_cost_usd,
    format_blocked_paths_report,
    format_error_report,
    format_generated_only_report,
    format_report,
    format_size_cap_report,
    log_event,
)
from checks.review.vertex import (  # noqa: E402
    call_vertex_ai,
    get_access_token,
    vertex_endpoint,
)

_DEFAULT_PROJECT = "blankbits"
_DEFAULT_LOCATION = "global"
_DEFAULT_REPO_SLUG = "blankbits/forup"
_SOFT_DEADLINE_SECONDS = 450.0
_HARD_WALL_BUDGET_SECONDS = 540.0
_VALID_SEVERITIES = frozenset({"Blocker", "Warning", "Cleanup"})
_VALID_THINKING_LEVELS = frozenset({"MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"})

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


def _fn_part(fc_obj: dict[str, Any], payload_res: dict[str, Any]) -> dict[str, Any]:
    fn_resp: dict[str, Any] = {"name": str(fc_obj.get("name") or ""), "response": payload_res}
    if isinstance((fc_id := fc_obj.get("id")), str) and fc_id:
        fn_resp["id"] = fc_id
    return {"functionResponse": fn_resp}


def _add_usage(totals: dict[str, int] | None, usage: dict[str, Any], prefix: str) -> None:
    if totals is None:
        return
    for src, dst in (("promptTokenCount", "prompt"), ("thoughtsTokenCount", "thoughts"), ("candidatesTokenCount", "output"), ("cachedContentTokenCount", "cached")):
        val = usage.get(src)
        if isinstance(val, int) and not isinstance(val, bool) and val > 0:
            totals[f"{prefix}_{dst}"] = totals.get(f"{prefix}_{dst}", 0) + val


def _run_scout(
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
        report = format_size_cap_report(
            stats, base_sha=base_sha, head_sha=head_sha, max_added_lines=max_added_lines, max_files=max_files
        )
        sys.stdout.write(report)
        maybe_post_comment(repo_slug, pr_number, report, expected_head_sha=head_sha)
        return 1

    blocked_paths = sorted(
        {p for p in [*stats.changed_files, *stats.rename_sources.values()] if is_redacted_path(p, policy)}
    )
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
    full_tier_obj = _select_review_tier(stats, policy, weighted_churn=weighted_churn)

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
        base_tier = _select_delta_tier(delta.delta_stats, policy)
        ctx_base_sha, ctx_stats, delta_from_sha, cum_churn = delta.prior_head_sha, delta.delta_stats, delta.prior_head_sha, delta.cumulative_churn
    else:
        base_tier, ctx_base_sha, ctx_stats, delta_from_sha, cum_churn = full_tier_obj, base_sha, stats, None, 0

    use_scout_judge = base_tier.model == policy.deep_model and max_turns_override is None and base_tier.name != "delta"
    tier = (
        ReviewTier(base_tier.name, base_tier.model, base_tier.explore_thinking_level, base_tier.verdict_thinking_level, max(1, max_turns_override))
        if max_turns_override is not None
        else (ReviewTier(base_tier.name, base_tier.model, "LOW", base_tier.verdict_thinking_level, 3) if use_scout_judge else base_tier)
    )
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
        scout_ctx, access_token, scout_turns = _run_scout(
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
        thinking_level = tier.verdict_thinking_level if force_submit or (use_scout_judge and turn == 0) else tier.explore_thinking_level
        executed_levels.append(thinking_level)

        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_instruction}]},
            "contents": contents, "tools": tools_payload,
            "generationConfig": {"thinkingConfig": {"thinkingLevel": thinking_level}},
        }
        if force_submit:
            payload["toolConfig"] = {"functionCallingConfig": {"mode": "ANY", "allowedFunctionNames": ["submit_review"]}}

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
        finish_reason = first.get("finishReason")
        content = first.get("content")
        if not isinstance(content, dict) or not isinstance(content.get("parts"), list):
            raise TypeError(f"Vertex AI candidate missing content/parts (finishReason={finish_reason!r}).")
        parts = content["parts"]
        contents.append(content)

        raw_usage = response.get("usageMetadata")
        usage: dict[str, Any] = raw_usage if isinstance(raw_usage, dict) else {}
        _add_usage(usage_totals, usage, "judge")
        function_calls = [p["functionCall"] for p in parts if isinstance(p, dict) and isinstance(p.get("functionCall"), dict)]
        tool_names = [str(fc.get("name") or "") for fc in function_calls]
        max_disp = tier.max_turns + (1 if schema_grace_used else 0)
        log_event(
            "judge_turn", turn=turns_used, max_turns=max_disp, thinking=thinking_level,
            elapsed_s=round(time.monotonic() - t_start, 2), api_s=round(api_s, 2), tools=tool_names,
            prompt_tokens=usage.get("promptTokenCount", 0), thoughts_tokens=usage.get("thoughtsTokenCount", 0),
            output_tokens=usage.get("candidatesTokenCount", 0), cached_tokens=usage.get("cachedContentTokenCount", 0),
            finish=finish_reason,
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
    elapsed_s = time.monotonic() - t_start
    total_prompt = usage_totals.get("scout_prompt", 0) + usage_totals.get("judge_prompt", 0)
    total_cached = usage_totals.get("scout_cached", 0) + usage_totals.get("judge_cached", 0)
    cost_usd = round(
        estimate_cost_usd(policy.fast_model, usage_totals.get("scout_prompt", 0), usage_totals.get("scout_cached", 0), usage_totals.get("scout_output", 0) + usage_totals.get("scout_thoughts", 0))
        + estimate_cost_usd(tier.model, usage_totals.get("judge_prompt", 0), usage_totals.get("judge_cached", 0), usage_totals.get("judge_output", 0) + usage_totals.get("judge_thoughts", 0)),
        5,
    )
    display_tier = (
        ReviewTier(tier.name, tier.model, tier.explore_thinking_level, tier.verdict_thinking_level, tier.max_turns + 1)
        if schema_grace_used and turns_used > tier.max_turns
        else tier
    )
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
    posted = maybe_post_comment(
        repo_slug, pr_number, report, state=state,
        existing_comments=existing_comments, expected_head_sha=head_sha,
    )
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
        log_event("review_error", severity="ERROR", pr_number=pr_number, error=str(exc))
        head_sha = ""
        rc, sha_out, _ = run_git(repo_root, ["rev-parse", args.pr_sha])
        if rc == 0 and HEX_SHA_RE.match(sha_out):
            head_sha = sha_out
        maybe_post_comment(
            args.repo_slug, pr_number, format_error_report(exc_msg=str(exc), head_sha=head_sha),
            expected_head_sha=head_sha,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
