---
name: code-review
description: >-
  Run a fresh-context, read-only code review on the current git diff before
  committing or pushing non-trivial changes in blankbits/forup. Covers DRY
  reuse of shared packages, data/terminology/domain correctness, canonical
  software engineering design, and docs/lockfile/trigger materiality.
---

# `forup` Code Review Agent

Always run this review in a **fresh, read-only context** (spawn a `research` subagent via `invoke_subagent`) rather than reviewing code inside the authoring context window.

## How to Invoke

Pass the subagent:
- The diff command to inspect (e.g., `git diff origin/main...HEAD` or `git diff --cached` plus `git diff`).
- The exact scope/intent of the change in 1–2 sentences.
- The rubric below verbatim (especially the negative rules).

## Review Lenses (Check Only These Four)

1. **DRY & Existing Shared Primitives**
   - Before accepting any new helper, grep `packages/forup-lake`, `packages/forup-web`, and `packages/forup-node-lake` for an existing equivalent (e.g., storage/URI resolution, DuckDB config, calendar/NY date helpers, HTTP/static helpers, CSS tokens, WS relay/idle helpers).
   - Flag dead exports, unused types, orphaned CSS rules, or leftover compatibility shims created by refactors in the diff.

2. **Data, Terminology & Domain Correctness**
   - Canonical column & entity naming: `ticker` in Parquet/lake schemas (flag new `symbol` drift in schemas/cross-app contracts), `td` for trading days, `s` for intraday seconds.
   - `FORUP_STORAGE_URI` always points to the lake root (`gs://blankbits-forup-market-data` or `./data`), never a domain subpath (`/massive`, `/refdata`, `/derived`, `/signals`, `/experiments`).
   - Trading units and causality: US equities NBBO round lots (×100) vs exact share prints, DST-safe `America/New_York` RTH `[09:30, 16:00)` bounds before intraday bucketing, no lookahead leakage, strict `2025` OOS lockbox compliance.
   - HTTP/API contract consistency: standard `/api/health` (`ok: true, status: "ok", service`), `405` with `Allow` header, unknown `/api/*` returning `404` JSON (not SPA `index.html`).

3. **Canonical Software Engineering Design**
   - Shallow pass-through wrappers that add indirection without abstraction (*A Philosophy of Software Design*).
   - Swallowed errors/signals, unvalidated subprocess/SQL inputs, or silent fallbacks (*Code Complete* / *The Pragmatic Programmer*).
   - Cross-domain ownership or least-privilege IAM leaks (e.g., writing outside the app's declared GCS prefix or reusing an over-privileged service account).
   - God-file growth: flag adding major new responsibilities to files already >800 lines without decomposing.

4. **Docs, Lockfiles & Trigger Materiality**
   - If the diff adds/renames/deletes files, entrypoints, CLI flags, env vars, dependencies, or dataset schemas, require matching updates to `README.md`, `AGENTS.md`, `datasets.yaml` + `docs/data-catalog.md`, `uv.lock` / `bun.lock`, and Cloud Build configs/substitutions.

## Negative Rules (What to IGNORE)

- Do **NOT** report formatting, import order, whitespace, or lint issues already covered by `ruff`, `biome`, `pyright`, or `tsc`.
- Do **NOT** invent speculative theoretical edge cases without a concrete failing input or execution path.
- Do **NOT** suggest unrelated refactors outside files touched by the diff.

## Required Output Format

Return only verified findings grounded in exact `path/to/file:line` evidence (omit empty sections):

| Severity | Lens | Location | Issue & Concrete Fix |
| :--- | :--- | :--- | :--- |
| `[Blocker]` | ... | `path:line` | ... |
| `[Warning]` | ... | `path:line` | ... |
| `[Cleanup]` | ... | `path:line` | ... |

Severities:
- **`[Blocker]`**: Bug, data/lockbox violation, security flaw, broken contract/CI/lockfile — author **must** fix before pushing.
- **`[Warning]`**: Real maintainability, DRY, or design regression with concrete cost.
- **`[Cleanup]`**: Small dead code or minor doc/comment mismatch introduced by the diff.

If no issues are found, state `No findings — safe to proceed.`
