---
name: code-review
description: >-
  Run a fresh-context, read-only local code review against RUBRIC.md before
  opening a PR in blankbits/forup. The same RUBRIC.md is enforced server-side
  from origin/main on every PR targeting main by forup-pr-code-review.
---

# `forup` Local Code Review Wrapper

Optional fresh-context pre-PR review locally (CI review is fast on most PRs; run locally for large or high-risk changes).

> **Server-side enforcement:** [`.agents/skills/code-review/RUBRIC.md`](RUBRIC.md) and [`checks/review_policy.json`](../../../checks/review_policy.json) are loaded from `origin/main` and enforced on **every** PR targeting `main` by Cloud Build `forup-pr-code-review` (`checks/ci_code_review.py` over `checks/review/`). Reviews use single-model constant-`thinkingLevel` routing (preserving Vertex implicit prefix cache), structured findings (`lens` enum + grounded `path:start_line`), best-effort inline PR comments, and `[Blocker]`-only merge gating. Run `python3 checks/ci_code_review.py --preflight --base-ref origin/main --pr-sha HEAD` locally for an instant pre-PR routing/token estimate.

## How to Invoke Locally

Spawn 1 fresh, read-only `research` subagent via `invoke_subagent` (or split into 2 parallel subagents for cross-cutting Python + JS/TS PRs). Pass:
1. **Intent** (1–2 sentences) and what must not break.
2. **Diff & untracked scope**: `git diff $(git merge-base origin/main HEAD)...HEAD` (or staged + unstaged diff) plus `git status --short`.
3. **Verification already run**: exact lint, typecheck, invariant, and test commands executed.
4. The full contents of [`RUBRIC.md`](RUBRIC.md).

## Output Format

Start with a 3–5 line **Coverage Summary**, then return verified diff-introduced findings in a `| Severity | Lens | Location | Issue & Concrete Fix |` table (`[Blocker]`, `[Warning]`, `[Cleanup]`), plus optional `[Pre-existing Note]` bullets (max 3). If clean, write: `No findings — safe to proceed.`

### Extracting Server-Side Findings as JSON

```bash
gh pr view <PR_NUMBER> --repo blankbits/forup --json comments \
  --jq '[.comments[] | select(.body | contains("<!-- forup-code-review-report -->")) | .body] | last | capture("```json\\n(?<j>[\\s\\S]*?)\\n```").j' | jq .
```

## Maintenance: Graduate & Prune

When a deterministic defect class shows up twice, encode it in `checks/test_repo_invariants.py`, Ruff/Biome, or a shared contract test—and prune the redundant prose from [`RUBRIC.md`](RUBRIC.md). Add representative regression fixtures to [`checks/eval_cases.json`](../../../checks/eval_cases.json) and validate via `pytest checks/test_ci_code_review.py` (or `python3 checks/eval_code_review.py --live`).
