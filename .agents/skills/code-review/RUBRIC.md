# `forup` Code Review Rubric

Canonical review rubric for `blankbits/forup`, loaded from `origin/main` by `forup-pr-code-review` (`checks/ci_code_review.py`) and used by local reviews (`.agents/skills/code-review/SKILL.md`).

Scope: **engineering correctness, security, shared-contract parity, and data quality.** (Quant strategy math and statistical-validation methodology are out of scope.)

## Protocol

1. Pre-packed changed files, sibling tests, and commit/PR intent are provided inline when they fit; use read-only tools (`read_file`, `search_repo`, `list_files`) to inspect callers, full enclosing functions, or tests only when needed to verify a concrete potential defect.
2. Batch independent tool calls in parallel. Root and ancestor-directory `AGENTS.md` files from `origin/main` are already included as trusted instructions.
3. Cite exact verified `path:line` evidence and a concrete failing input, sequence, race order, or broken invariant. Drop speculative claims.
4. Target 1–3 turns when inline context suffices.

## Core Lenses (Always Check)

1. **Gate Integrity & Self-Modification** — Scrutinize changes touching `checks/`, `cloudbuild*.yaml`, `.agents/`, `AGENTS.md`, `**/AGENTS.md`, `.gitattributes`, `biome.json`, or `pyproject.toml`/`package.json` lint/type config for weakened checks, widened exemptions, dropped tests, suppressed rules, or broken fail-closed behavior.
2. **Correctness, Lifecycle & Regression Risk** — Logic bugs, off-by-one/null defects, swallowed errors or signals, unvalidated SQL/subprocess/path inputs, async races, cancellation/abort gaps, lock or promise-chain poisoning, resource/timer/socket leaks, and missing regression tests for high-risk bug fixes.
3. **Shared Primitives & Consumer Parity** — Reuse existing helpers under `packages/` before accepting duplicated utilities. When shared library contracts, `datasets.yaml`, or data writers change output columns, units, semantics, or nullability, verify producers, test fixtures, and downstream consumers stay aligned. Flag newly introduced dead exports or unused flags.
4. **Security & Packaging** — No leaked credentials, tokens, or auth headers in logs, error JSON, WS broadcasts, or prompts. New entrypoints, files, CLI flags, env vars, or dependencies are reflected in `Dockerfile` `COPY`, `cloudbuild*.yaml`, and relevant `README.md` / `AGENTS.md` docs.

## Conditional Lenses (Activate by File Type / Capability)

- **Python & Data Pipelines** (`*.py`, `*.yaml` dataset/pipeline configs) — Strict OOS lockbox protection (no default-date, config, or dynamic path exposing locked-out years without explicit authorization); `composite_figi` identity, semantic/unit/nullability parity with `datasets.yaml`, NaN/Inf/zero-division handling; DuckDB memory/thread/temp-dir limits and staging cleanup on bounded-RAM batch runners; local-vs-object-store parity (trailing `/` prefixes, blob metadata, staging path collisions, complete upstream input fingerprints, avoiding N+1 I/O).
- **Web, Async JS/TS & Frontend** (`*.js`, `*.mjs`, `*.ts`, `*.tsx`, `*.css`, `*.html`) — Request abort/cancellation propagation, serialized shared client state, and hidden-tab idle pause; `BigInt`/exact parsing for 64-bit nanosecond timestamps and unit scaling (`×100` round-lot vs shares), DST-safe `America/New_York` bounds; WS `Origin`/payload/topic allowlist validation, strict auth-key isolation, SSRF guards on dynamic upstream URLs/resource names, `K_SERVICE` bind host; stale-response races, DOM XSS (`innerHTML`), React hook deps (`useExhaustiveDependencies` is warn-only), keyboard/ARIA basics, `405` `Allow`, JSON `404` for unknown `/api/*`, and lightweight health endpoints.

## Severity Rules

- **`[Blocker]`** *(merge-blocking — ask: "would a staff engineer block merge and force another CI cycle for this?")*: High-confidence, realistic, material defects — correctness/null/race/OOM/leak/buffer bugs, broken cross-consumer schema/contract parity, security/XSS/SSRF/auth/lockbox violations, CI/packaging breakage, or weakened gates. Require verified failing proof.
- **`[Warning]`** *(advisory, non-blocking)*: Hardening opportunities, non-critical edge cases, missing tests for minor branches, or maintainability/DRY/cohesion improvements (flag a PR mixing unrelated transport/state/rendering responsibilities into one module or component as advisory `[Warning]`, never `[Blocker]`).
- **`[Cleanup]`** *(advisory, non-blocking, cap 3)*: Small dead code, unused export/CSS, or minor doc/comment nit introduced by the diff.
- **`[Pre-existing Note]`** *(optional, non-blocking, max 3)*: Verified pre-existing defects spotted adjacent to the diff.

## Negative Rules (Already Enforced by CI — Do Not Re-Report)

- **Required on `main` (`forup-pr-invariants`):** Workspace-wide Ruff (`E,F,I,W,UP,B`, `E501` ignored) on `apps/`, `packages/`, and `checks/`, Pyright (`basic`) on `checks/`, Biome `--diagnostic-level=error` on `packages/` and `apps/` via `ci-biome:2.6.12` (including `complexity/noExcessiveLinesPerFunction` at 200 lines; still in scope: warn-only `useExhaustiveDependencies`, disabled `a11y/*`, and grandfathered `warn` size overrides), `uv lock --check`, and `checks/test_repo_invariants.py` (`checks/size_baselines.json` shrink-only file/Python-function size ratchets, GCP `blankbits`/`us-east1` & no GitHub Actions boundaries, Python and Node Dockerfile non-root `USER`, Python Dockerfile `uv` workspace fan-out, web server `SIGTERM` graceful shutdown helpers, `validate_parquet_schema()` presence on Parquet writers, single domain-prefix owner, Massive API isolation, tracked secrets/`2025` data files, shared favicons/`theme.css`/alert strip, `docs/data-catalog.md` sync, and no duplicate storage classes).
- **Path-filtered triggers (NOT required by `main` Ruleset):** App-level Pyright (`basic`, `src/` only — `tests/` NOT checked), `tsc --noEmit`, and `bun install --frozen-lockfile`. Still flag clear type/syntax bugs in app code or tests if spotted.
- Do **NOT** block on pre-existing issues outside the diff or request unrelated refactors.
