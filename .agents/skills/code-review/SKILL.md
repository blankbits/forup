---
name: code-review
description: >-
  Run a fresh-context, read-only local code review against RUBRIC.md before
  opening a PR in blankbits/forup. The same RUBRIC.md is enforced server-side
  from origin/main on every PR targeting main by forup-pr-code-review.
---

# `forup` Local Code Review Wrapper

Use this skill to run an optional fresh-context pre-PR review locally (to catch `[Blocker]` issues before waiting on CI).

> **Server-side enforcement:** [`.agents/skills/code-review/RUBRIC.md`](RUBRIC.md) is loaded from `origin/main` and enforced on **every** PR targeting `main` by Cloud Build trigger `forup-pr-code-review` (`checks/ci_code_review.py`). Only `[Blocker]` findings block merge; `[Warning]` and `[Cleanup]` are advisory.

## How to Invoke Locally

Spawn one or more fresh, read-only `research` subagents via `invoke_subagent`:
- **Small / single-app (`<= ~400 LOC`)**: 1 `research` subagent.
- **Large or cross-cutting (`> ~500 LOC`, or `packages/*` + multiple `apps/*`)**: split into parallel `research` subagents by domain (e.g., *Python / Data / Infra* and *Node / TS / Web UI*).

Pass each subagent:
1. **Intent** (1–2 sentences): what the change is supposed to do and what it must not break.
2. **Diff & untracked scope**: `git diff $(git merge-base origin/main HEAD)...HEAD` (or `git diff --cached` plus `git diff`) **and** explicit instruction to run `git status --short` and inspect untracked files.
3. **Verification already run**: exact lint, typecheck, invariant, and test commands already executed.
4. **Consumer fan-out flag**: state explicitly if `packages/*`, `catalog/datasets.yaml`, or any Parquet writer in `apps/*` changed columns, semantics, or config hashes.
5. The full contents of [`RUBRIC.md`](RUBRIC.md).

## Local Output Format

Begin with a compact **Coverage Summary** (3–5 lines: files/domains inspected, `AGENTS.md`/docs read, verification commands checked), then return only verified diff-introduced findings:

| Severity | Lens | Location | Issue & Concrete Fix |
| :--- | :--- | :--- | :--- |
| `[Blocker]` | ... | `path:line` | ... |
| `[Warning]` | ... | `path:line` | ... |
| `[Cleanup]` | ... | `path:line` | ... |

Add an optional `[Pre-existing Note]` bullet list (max 3) outside the table. If clean, write: `No findings — safe to proceed.`

## Maintenance: Graduate & Prune

When the reviewer flags the same deterministic defect class twice, encode it in `checks/test_repo_invariants.py`, Ruff/Biome, or a shared contract test—and prune the redundant prose from [`RUBRIC.md`](RUBRIC.md).
