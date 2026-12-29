"""Markdown report rendering, machine-readable JSON block, and structured Cloud Logging telemetry."""

from __future__ import annotations

import json
import sys
from typing import Any

from checks.review.context import fence_for_content
from checks.review.git_tools import DiffStatSummary
from checks.review.github import PR_COMMENT_MARKER, format_finding_location

MAX_CLEANUP_DISPLAY = 3

# Approximate Vertex AI list rates (USD per 1M tokens) for observability telemetry only.
_MODEL_RATES_PER_M: dict[str, tuple[float, float, float]] = {
    "gemini-helium": (0.30, 0.075, 2.50),
    "gemini-4-neon": (1.25, 0.3125, 10.00),
}


def escape_md_cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\r\n", " ").replace("\n", " ").strip()


def estimate_cost_usd(model: str, prompt_tokens: int, cached_tokens: int, output_tokens: int) -> float:
    in_rate, cache_rate, out_rate = _MODEL_RATES_PER_M.get(model, _MODEL_RATES_PER_M["gemini-4-neon"])
    uncached = max(0, prompt_tokens - max(0, cached_tokens))
    return round((uncached * in_rate + max(0, cached_tokens) * cache_rate + max(0, output_tokens) * out_rate) / 1_000_000, 5)


def log_event(event: str, *, severity: str = "INFO", **fields: Any) -> None:
    record = {"severity": severity, "component": "forup-code-review", "event": event, **fields}
    sys.stderr.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")


def format_report(
    submission: dict[str, Any], passed: bool, blockers: list[dict[str, Any]],
    *, tier_name: str, model: str, explore_thinking_level: str, verdict_thinking_level: str,
    max_turns: int, base_sha: str, head_sha: str, elapsed_s: float, turns_used: int,
    delta_from_sha: str | None = None, executed_levels: list[str] | None = None,
    scout_turns: int = 0,
) -> str:
    if executed_levels:
        deduped = list(dict.fromkeys(executed_levels))
        thinking_label = f"`thinkingLevel={'->'.join(deduped)}`"
    elif explore_thinking_level == verdict_thinking_level:
        thinking_label = f"`thinkingLevel={verdict_thinking_level}`"
    else:
        thinking_label = f"`thinkingLevel={explore_thinking_level}->{verdict_thinking_level}`"
    range_line = (
        f"- **Range:** `{delta_from_sha[:12]}..{head_sha[:12]}` (incremental delta; full PR `{base_sha[:12]}..{head_sha[:12]}`)"
        if delta_from_sha
        else f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`"
    )
    turns_label = f"`{scout_turns}s+{turns_used}/{max_turns}` turns" if scout_turns else f"`{turns_used}/{max_turns}` turns"
    lines = [
        PR_COMMENT_MARKER,
        f"## `forup` Server-Side Code Review: **{'PASS' if passed else 'FAIL'}**",
        "",
        f"- **Tier:** `{tier_name}` | **Model:** `{model}` ({thinking_label})",
        range_line,
        f"- **Telemetry:** {turns_label} in `{elapsed_s:.1f}s`",
        "",
        "### Coverage Summary",
        submission["coverage_summary"],
        "",
    ]
    findings: list[dict[str, Any]] = []
    cleanup_seen = 0
    for item in submission["findings"]:
        if item["severity"] == "Cleanup":
            cleanup_seen += 1
            if cleanup_seen > MAX_CLEANUP_DISPLAY:
                continue
        findings.append(item)
    if findings:
        lines.extend(["### Findings", "| Severity | Lens | Location | Issue & Concrete Fix |", "| :--- | :--- | :--- | :--- |"])
        for item in findings:
            issue_fix = f"{item['issue']} **Fix:** {item['fix']}"
            lines.append(
                f"| `[{item['severity']}]` | {escape_md_cell(item['lens'])} | "
                f"`{escape_md_cell(format_finding_location(item))}` | {escape_md_cell(issue_fix)} |"
            )
        lines.append("")
    else:
        lines.extend(["No findings — safe to proceed.", ""])
    if submission.get("pre_existing_notes"):
        lines.extend(["### Pre-existing Notes (Non-Blocking)", *(f"- {n}" for n in submission["pre_existing_notes"][:3]), ""])
    if not passed and submission["verdict"] == "PASS" and blockers:
        lines.append(f"**Gate override:** Model returned `PASS` but reported {len(blockers)} `[Blocker]` finding(s); failing deterministically.")
    elif not passed and not blockers:
        lines.append("**Gate failed:** Model returned `verdict='FAIL'` with 0 `[Blocker]` findings (failing closed).")
    elif not passed:
        lines.append(f"**Blocker findings:** {len(blockers)}")
    machine_payload = json.dumps(
        {
            "verdict": submission["verdict"],
            "passed": passed,
            "base_sha": base_sha,
            "head_sha": head_sha,
            "tier": tier_name,
            "model": model,
            "findings": submission["findings"],
            "pre_existing_notes": submission.get("pre_existing_notes", []),
        },
        ensure_ascii=False, indent=2,
    )
    fence = fence_for_content(machine_payload)
    lines.extend(["", "<details><summary>Machine-readable findings (JSON)</summary>", "", f"{fence}json", machine_payload, fence, "", "</details>"])
    return "\n".join(lines).rstrip() + "\n"


def format_size_cap_report(stats: DiffStatSummary, *, base_sha: str, head_sha: str, max_added_lines: int, max_files: int) -> str:
    reasons: list[str] = []
    if stats.added_lines > max_added_lines:
        reasons.append(f"**{stats.added_lines}** added lines (limit: **{max_added_lines}**)")
    if len(stats.non_generated_files) > max_files:
        reasons.append(f"**{len(stats.non_generated_files)}** files (limit: **{max_files}**)")
    return "\n".join([
        PR_COMMENT_MARKER,
        "## `forup` Server-Side Code Review: **FAIL (PR Too Large)**",
        "",
        f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`",
        f"- **Exceeded:** {', '.join(reasons)}",
        "- **Note:** `uv.lock`, `**/bun.lock`, and `docs/data-catalog.md` are excluded from both caps. Deletions and pure renames add `0` lines but still count toward the file cap.",
        "",
        "Split this PR into smaller, cohesive PRs (e.g., shared contract PR first, then app implementation PRs) and push again.",
    ]) + "\n"


def format_blocked_paths_report(blocked_paths: list[str], *, base_sha: str, head_sha: str) -> str:
    return "\n".join([
        PR_COMMENT_MARKER,
        "## `forup` Server-Side Code Review: **FAIL (Blocked Secret or 2025 Lockbox Path)**",
        "",
        f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`",
        "- **Policy:** Blocked deterministically before calling the LLM so secret or `2025` OOS lockbox paths are never sent to external models.",
        "",
        "### Blocked Path(s)",
        "\n".join(f"- `{p}`" for p in blocked_paths),
        "",
        "Remove these file(s) from the PR history (and rotate any exposed secret), then push again.",
    ]) + "\n"


def format_generated_only_report(*, base_sha: str, head_sha: str, files: list[str]) -> str:
    return (
        f"{PR_COMMENT_MARKER}\n"
        "## `forup` Server-Side Code Review: **PASS (Generated/Lockfile-Only)**\n\n"
        f"- **Range:** `{base_sha[:12]}..{head_sha[:12]}`\n"
        f"- **Files:** {', '.join(f'`{p}`' for p in files[:10])}\n\n"
        "Deterministically passed with 0 LLM calls (verified by `forup-pr-invariants`).\n"
    )


def format_error_report(*, exc_msg: str, head_sha: str = "") -> str:
    sha_line = f"- **Head:** `{head_sha[:12]}`\n" if head_sha else ""
    safe_msg = exc_msg.replace("\n", " ")[:400]
    return (
        f"{PR_COMMENT_MARKER}\n"
        "## `forup` Server-Side Code Review: **FAIL (Execution Error)**\n\n"
        f"{sha_line}- **Error:** `{safe_msg}`\n\n"
        "Failing closed; retry the build or inspect Cloud Build logs.\n"
    )
