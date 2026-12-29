# `forup` Code Review Rubric

Canonical review rubric for `blankbits/forup`. Enforced server-side from `origin/main` on every pull request targeting `main` by `forup-pr-code-review` (`checks/ci_code_review.py`), and referenced by local fresh-context reviews (`.agents/skills/code-review/SKILL.md`).

Scope: **raw engineering practices, security, packaging parity, and data quality.** (Quant strategy math and statistical-validation methodology are intentionally out of scope.)

## Scoping & Verification Protocol

1. Inspect full enclosing functions, direct callers, and companion tests using your read-only tools (`read_file`, `search_repo`, `list_files`, `get_file_diff`)—never infer bugs solely from a diff hunk.
2. Batch independent tool calls in parallel within a single turn whenever possible.
3. Read root `AGENTS.md` and touched `apps/<app>/AGENTS.md` context (already provided in server-side PR prompts).
4. If the prompt lists any `Omitted Diff Files`, inspect them with `get_file_diff` before submitting your verdict.
5. Cite exact verified `path:line` evidence and a concrete failing input, sequence, race order, or broken invariant. Drop speculative claims.
6. Any `[DIFF REDACTED ...]` entry for a secret/env file or `2025` OOS lockbox path is itself sufficient `[Blocker]` evidence—do **not** attempt to read redacted files.

## Core Lenses (Always Check)

1. **Gate Integrity & Self-Modification**
   - Scrutinize any change touching `checks/*`, `cloudbuild*.yaml`, `.agents/skills/code-review/*`, `biome.json`, or `pyproject.toml` lint/type config for weakening checks, widening exemptions, dropping invariant tests, suppressing rules, or altering fail-closed behavior.
   - Verify no legacy client-side hook bypasses (`.agents/hooks.json`, `checks/pre_push_guard.py`) are re-introduced.

2. **Correctness, Lifecycle & Regression Risk**
   - Logic bugs, off-by-one/null-handling defects, swallowed exceptions or signals, unvalidated SQL/subprocess/path inputs.
   - Async/concurrency hazards: race conditions, request cancellation/abort gaps, lock or promise-chain poisoning, timer/listener/WebSocket leaks, broken shutdown/retry loops.
   - New bug fixes or high-risk behavioral branches have focused regression tests.

3. **Shared Primitives & Consumer Parity**
   - Before accepting a new helper, search `packages/*` for an existing canonical primitive (`storage`, `paths`, `catalog`, `duckdb_utils`, `calendar`, `manifest`, `refdata`, `httpServer`, `duckdbClient`, `idlePolicy`, `theme.css`, `alert_strip.js`).
   - Bidirectional schema & semantic parity: when `packages/*`, `catalog/datasets.yaml`, **or any Parquet writer in `apps/*`** changes output columns, semantics, units, or nullability, verify `datasets.yaml`, `forup_lake.testing`, and all downstream Python and Node readers stay aligned.
   - Flag dead exports, unused CLI flags, orphaned CSS, or leftover shims introduced by the diff.

4. **Security, Secrets & Packaging Parity**
   - No API keys, tokens, credentials, or auth headers leaked into logs, error JSON, WS broadcasts, LLM prompts, or committed files.
   - Least-privilege IAM and strict GCP boundaries (`blankbits` / `us-east1` only; never touch `vibe-card`, `us-west1`, or add `.github/workflows/`).
   - Cross-app Python `uv` workspace `Dockerfile` fan-out: adding or removing any Python app/package requires updating `COPY` lines for every member's `pyproject.toml` and `README.md` in all 6 Python Dockerfiles so `uv sync --frozen` succeeds.
   - New files, entrypoints, CLI flags, env vars, or dependencies are reflected in `Dockerfile` `COPY`, `cloudbuild*.yaml`, and semantic `README.md` / `AGENTS.md` sections.

## Conditional Domain Lenses (Activate Only for Matching Paths)

- **Data Lake & Cloud Run Batch** (`packages/forup-lake/`, `apps/{derived-market-data,signals,backtest-engine,refdata,massive-ingest}/`):
  - **Strict `2025` OOS lockbox**: reject any default-date, config, dynamic, or code path that exposes `2025` data without explicit lockbox authorization.
  - **Data quality & schema integrity**: `composite_figi` identity, `validate_parquet_schema` coverage on Parquet writers, semantic/unit/nullability parity with `datasets.yaml` descriptions (note: `experiments.run_artifacts` holds mixed artifacts until typed specs are enforced), NaN/Inf/zero-division handling, and `verify_local_parquet()` before GCS upload.
  - **Cloud Run `/tmp` tmpfs & DuckDB resource safety**: flag missing `configure_duckdb` limits (`memory_limit`, `threads`, `temp_directory`, `preserve_insertion_order=false`), missing `prune_staging_cache()`, or unbounded in-RAM sorts on large tick/quote datasets that risk silent Cloud Run OOM kills.
  - **Local-vs-GCS parity & idempotency**: flat GCS prefix listing (trailing `/`), blob `metadata` vs local drops, temp staging filename collisions (`*/data.parquet`), complete `StageReceipt.input_fingerprints` covering every upstream dependency, missing-input fail-closed behavior (`require_splits`), and avoiding N+1 GCS/Autoclass I/O.
  - **Single-writer & Massive API isolation**: apps write only to their own GCS domain prefix declared in `datasets.yaml`; `refdata` and historical viewer modes never call live Massive APIs.

- **Web, Async Node & Frontend** (`packages/{forup-web,forup-node-lake}/`, `apps/{price-chart,price-ladder-viewer,forup-hub}/`, `**/web.py`, `**/static/**`):
  - **Async lifecycle & DuckDB/Node packaging**: request abort/cancellation propagation, serialized `withDuckDb` `httpfs` secret rotation, read-only `/opt/duckdb_ext` running as non-root `USER node`, Cloud Run `min-instances=0` scale-to-zero, `SIGTERM` drain, and hidden-tab idle pause.
  - **Web Worker & Canvas 2D**: zero-copy `ArrayBuffer` transfer ownership (no post-transfer reuse/detachment bugs), `ROW_STRIDE`/layout parity between `OrderBookEngine` (`feedWorker.ts`) and `LadderCanvasRenderer.ts`, `requestAnimationFrame` cleanup, and DPR/resize handling.
  - **Numeric, timestamp & unit precision in JS/TS**: prevent 53-bit `Number` truncation of int64 nanosecond timestamps (require `BigInt` + `JSON.parse` `ctx.source` where ns timestamps cross JSON boundaries), preserve US equity round-lot (`×100`) vs share scaling, and enforce DST-safe `America/New_York` session bounds.
  - **WS, SSRF & auth isolation**: WS `Origin` validation, `maxPayload`, `maxTopicsPerClient`, `maxHubs`, wildcard-blocking topic allowlists (`httpServer.js`); strict `x-feed-api-key` isolation (never logged or shared across hubs); SSRF validation on upstream pagination `next_url` and Cloud Run execution resource names; `K_SERVICE` bind host (`0.0.0.0` on Cloud Run, `127.0.0.1` locally).
  - **Frontend state & HTTP contracts**: stale-response races on rapid symbol/date/timeframe changes (`AbortController` or nonce), bounded retries, DOM XSS (`innerHTML` with untrusted text) in vanilla JS, React hook dependency/closure bugs (`useExhaustiveDependencies` is warn-only in Biome!), modal Escape/focus/ARIA semantics, health endpoints avoiding expensive N+1 storage I/O, `405` `Allow`, and unknown `/api/*` returning JSON `404` (not SPA HTML).

## Severity Rules (Sharp Boundary)

- **`[Blocker]`** *(merge-blocking — falsifiable failure proof required)*:
  Concrete correctness/null/off-by-one bug, lifecycle/async/race/OOM/leak/buffer defect, broken schema/contract/consumer parity, security/secret/XSS/SSRF/2025-lockbox violation, packaging/CI break, weakening of CI/review/invariant gates, redacted secret/lockbox file committed, or missing regression test on a bug fix or high-risk behavioral branch.
- **`[Warning]`** *(advisory, non-blocking)*:
  Non-buggy maintainability, DRY, cohesion, or design improvement suggestions with concrete rationale.
- **`[Cleanup]`** *(advisory, non-blocking, cap 3)*:
  Small dead code, unused export/CSS, or minor comment/doc nit introduced by the diff.
- **`[Pre-existing Note]`** *(optional, non-blocking, max 3)*:
  Verified pre-existing defects spotted adjacent to the diff.

## Negative Rules (What to Ignore)

- Do **NOT** report formatting, whitespace, import order, lockfile sync, or lint/type errors already blocked by CI:
  - Ruff (`E,F,I,W,UP,B`) on Python `src/`, `tests/`, and `checks/` (`E501` ignored on `checks/`).
  - Pyright (`basic`) on Python `src/` and `checks/`.
  - Biome `--diagnostic-level=error` on `**/*.{ts,tsx,js,mjs}` (including vanilla static `*.js`).
  - `tsc --noEmit` (`strict`, `noUnusedLocals`, `noUnusedParameters`) on `apps/{price-chart,price-ladder-viewer}/src`.
  - `checks/test_repo_invariants.py` (catalog markdown sync, single owner, duplicate storage, forbidden path suffixes, favicons, `theme.css`).
- Still **in scope**: Biome `warn`-only `useExhaustiveDependencies`, disabled Biome `a11y/*` rules, untyped `.js` outside `tsconfig.json`, and Python `tests/` under Pyright.
- Do **NOT** block on or inflate severity for pre-existing issues outside the diff, and do **NOT** request unrelated refactors or restyling.
