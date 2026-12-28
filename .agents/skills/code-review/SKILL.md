---
name: code-review
description: >-
  Run a fresh-context, read-only code review on the current git diff before
  committing or pushing non-trivial changes in blankbits/forup. Uses core
  engineering lenses plus conditional quant/data-lake and web/async-Node
  lenses, strict evidence rules, and regression-vs-pre-existing separation.
---

# `forup` Code Review Agent

Always run this review in a **fresh, read-only context** (spawn one or more `research` subagents via `invoke_subagent`) rather than reviewing code inside the authoring context window.

## How to Invoke

Pass each reviewer subagent:
1. **Intent** (1–2 sentences): what the change is supposed to do and what it must not break.
2. **Diff & untracked scope**: the diff command (e.g., `git diff $(git merge-base origin/main HEAD)...HEAD`, or `git diff --cached` plus `git diff`) **and** explicit instruction to run `git status --short` and read untracked files.
3. **Verification already run**: exact lint, typecheck, invariant, and test commands already executed (and their status).
4. **Consumer fan-out flag**: explicitly state if `packages/*`, `catalog/datasets.yaml`, **or any Parquet writer in `apps/*`** changed output columns, semantics, or config hashes so the reviewer audits `datasets.yaml`, `docs/data-catalog.md`, `forup_lake.testing`, and all consuming `apps/*` across Python and Node.
5. This rubric verbatim (especially the scoping, evidence, and negative rules).

> **Server-side enforcement:** This rubric is loaded verbatim by [`checks/ci_code_review.py`](../../../checks/ci_code_review.py) and enforced on **every** PR targeting `main` via Cloud Build trigger `forup-pr-code-review` (required by the GitHub Ruleset on `main` with zero bypasses). Running a fresh-context `research` subagent locally before opening a PR is optional but recommended to avoid CI round-trips.

### Diff-Size Triage
- **Small / single-app (`<= ~400 LOC`)**: 1 fresh `research` subagent.
- **Large or cross-cutting (`> ~500 LOC`, or `packages/*` + multiple `apps/*`)**: split into parallel fresh-context `research` subagents by domain (e.g., *Python / Data / Infra* and *Node / TS / Web UI*) so attention does not dilute.

## Scoping & Verification Protocol

Before raising any finding, the reviewer must:
1. Run `git status --short` and inspect `--stat` to see every modified and untracked file.
2. Read root `AGENTS.md` and the touched app's `apps/<app>/AGENTS.md` (plus `docs/research-methodology.md` when quant/backtest logic changes).
3. Read **full enclosing functions, direct callers, and companion tests**—never infer bugs solely from a diff hunk.
4. Cite exact verified `path:line` evidence and a concrete failing input, sequence, race order, or broken invariant. Drop speculative claims.

## Core Lenses (Always Check)

1. **Correctness, Boundaries & Regression Risk**
   - Logic bugs, off-by-one/null-handling defects, swallowed exceptions or signals, unvalidated SQL/subprocess/path inputs.
   - New branches, bug fixes, or changed contracts have focused regression tests.
   - Cohesion and responsibility boundaries: flag tangling unrelated concerns (e.g., HTTP routing + SQL + domain logic) rather than raw file line counts.

2. **Shared Primitives & Consumer Parity**
   - Before accepting a new helper, search `packages/*` for an existing canonical primitive (storage/URI, DuckDB, calendar/NY time, HTTP/static, WS relay, alert strip, CSS tokens, idle/reconnect helpers).
   - Bidirectional schema/contract parity: when `packages/*` or `catalog/datasets.yaml` changes, verify downstream Python and Node consumers stay compatible; **when any writer in `apps/*` changes output columns, semantics, or config hashes**, verify `datasets.yaml`, `docs/data-catalog.md`, `forup_lake.testing`, and downstream readers are updated in sync.
   - Flag dead exports, unused parameters/flags, orphaned CSS, or leftover shims introduced by the diff.

3. **Security, Secrets & Packaging Parity**
   - No API keys, tokens, or auth headers leaked into logs, error JSON, WS broadcasts, or committed files.
   - Least-privilege IAM and GCP project/region boundaries respected (never touching unrelated projects/regions).
   - New files, entrypoints, CLI flags, env vars, or dependencies are reflected in `Dockerfile` `COPY`, `cloudbuild*.yaml` triggers/steps, lockfiles, and semantic `README.md` / `AGENTS.md` sections.

## Conditional Domain Lenses (Activate Only for Matching Paths)

- **Quant & Data Lake** (`packages/forup-lake/`, `apps/{derived-market-data,signals,backtest-engine,refdata,massive-ingest}/`):
  - **Causality & PIT rigor**: no lookahead leakage (`<= bucket_end_ts`, prior-day `d < trading_date`, `T -> T+1s` fills, CPCV purge/embargo, in-fold detrending); `composite_figi` identity across ticker renames; split adjustments strictly `<= as_of_date`; immutable experiment ledger and cumulative trial count (`M`, `M_eff`).
  - **Units, precision & lockbox**: trading units (e.g., round lots vs exact shares), DST-safe `America/New_York` session bounds, int64 ns/ms timestamp precision, NaN/Inf/zero-division handling, SIP correction sensitivity flags, and strict `2025` OOS lockbox compliance (including default-date/semantic paths).
  - **Local-vs-GCS & semantic parity**: flat GCS prefix listing (trailing `/`), blob `metadata` vs local drops, temp staging filename collisions (`*/data.parquet`), missing-input fail-closed behavior (`require_splits`), and **semantic/description/consumer parity** (structural column/type parity is enforced by strict `validate_parquet_schema`, so focus review on whether units, window definitions, null semantics, `datasets.yaml` descriptions, and downstream reader assumptions stayed aligned).

- **Web, Async Node & Frontend** (`packages/{forup-web,forup-node-lake}/`, `apps/{price-chart,price-ladder-viewer,forup-hub}/`, `*/web.py`, `*/static/*`):
  - **Async lifecycle & resources**: request abort/cancellation propagation, DuckDB connection/lock/promise poisoning and shutdown cleanup, WS reconnect/heartbeat/timer/listener leaks, Cloud Run `min-instances=0` scale-to-zero and hidden-tab idle pause.
  - **Frontend state, retry & safety**: stale-response races on rapid symbol/date/timeframe changes (`AbortController` or nonce), broken or unbounded retry flows, DOM XSS (`innerHTML` with untrusted text) in vanilla JS, React hook dependency/closure bugs, modal Escape/focus/ARIA semantics, keyboard hijacking.
  - **HTTP/API contracts**: health endpoints avoid expensive N+1 storage I/O and handle errors cleanly; `405` includes `Allow`; unknown `/api/*` returns JSON `404` (not SPA HTML); consistent error payload shapes.

## Negative Rules (What to Ignore)

- Do **NOT** report formatting, whitespace, import order, or lint/type errors already blocked by CI **for that exact file** (check actual CI scope—unlinted vanilla JS, disabled rules, and `warn`-only checks are still in scope).
- Do **NOT** block or inflate severity for pre-existing issues outside the diff; record severe nearby bugs at most as a 1-line `[Pre-existing Note]`.
- Do **NOT** suggest unrelated refactors or restyle code untouched by the diff.

## Required Output Format

Begin with a compact **Coverage Summary** (3–5 lines: files/domains inspected, `AGENTS.md`/docs read, verification commands checked) even when clean.

Then return only verified, diff-introduced findings (omit empty sections; cap `[Cleanup]` at 3):

| Severity | Lens | Location | Issue & Concrete Fix |
| :--- | :--- | :--- | :--- |
| `[Blocker]` | ... | `path:line` | ... |
| `[Warning]` | ... | `path:line` | ... |
| `[Cleanup]` | ... | `path:line` | ... |

Severities:
- **`[Blocker]`**: Bug, data/math/lockbox violation, security flaw, broken contract/CI/packaging — must fix before pushing.
- **`[Warning]`**: Real maintainability, DRY, lifecycle, or design regression with concrete cost.
- **`[Cleanup]`**: Small dead code or minor doc/comment mismatch introduced by the diff.
- **`[Pre-existing Note]`** (optional bullet list outside the table, max 3): verified pre-existing defects spotted adjacent to the diff; never blocks the push.

If no diff-introduced issues are found, write the Coverage Summary followed by: `No findings — safe to proceed.`

## Maintenance: Graduate & Prune

When the review agent flags the same deterministic defect class twice (e.g., missing `Dockerfile` `COPY`, forbidden path suffix, schema mismatch, `/api/*` returning HTML), encode it in `checks/test_repo_invariants.py`, Ruff/Biome, or a shared contract test—and **prune** the redundant prose from this file so it stays sharp and concise.
