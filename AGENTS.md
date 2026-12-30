# forup Agent Guidelines

`forup` (`blankbits/forup`) is a multi-app quantitative finance monorepo organized around self-contained apps under `apps/`, shared foundational libraries under `packages/`, and mechanical CI invariants under `checks/`.

Read deeper references on demand:
- Adding/deploying apps: [`.agents/skills/new-forup-app/SKILL.md`](.agents/skills/new-forup-app/SKILL.md)
- Mandatory PR code review gate: [`.agents/skills/code-review/RUBRIC.md`](.agents/skills/code-review/RUBRIC.md) + [`checks/review_policy.json`](checks/review_policy.json) (optional local wrapper: [`SKILL.md`](.agents/skills/code-review/SKILL.md)). Enforced server-side on every PR targeting `main` by Cloud Build `forup-pr-code-review` → [`checks/ci_code_review.py`](checks/ci_code_review.py) + `checks/review/` (regional `ci-review:3.12`, SSE streaming, single-model constant-`thinkingLevel` routing, zero-LLM sibling test pre-enrichment, `--preflight` local JSON mode, structured grounded findings, native inline PR reviews, author-bound HMAC-v2 delta re-reviews, JSON telemetry, `[Blocker]`-only merge gate; 14 golden-diff evals + `--smoke` live canary in [`checks/eval_code_review.py`](checks/eval_code_review.py), gated on review-engine PRs by zero-secret `forup-pr-review-smoke`).
- Required PR workflow: `main` is protected by a GitHub Ruleset requiring `forup-pr-invariants` and `forup-pr-code-review` with zero bypasses. Never push directly to `main`; push a feature branch, open a PR (`gh pr create`), and merge via `gh pr merge --squash --auto`. Keep PRs small: hard cap of `<= 1,200` added non-generated lines and `<= 30` non-generated files (`uv.lock`, `**/bun.lock`, `docs/data-catalog.md` excluded from both caps; deletions and pure renames add `0` lines but still count toward the `30`-file cap).
- App inventory & architecture: [`docs/architecture.md`](docs/architecture.md)
- Generated GCS data catalog (do not edit by hand): [`docs/data-catalog.md`](docs/data-catalog.md)
- Backtesting & statistical rigor spec: [`docs/research-methodology.md`](docs/research-methodology.md)
- App-specific rules live in `apps/<app>/AGENTS.md` (auto-loaded hierarchically).

## Non-Negotiable Invariants

- **Unified `FORUP_STORAGE_URI`:** Always points to the **lake root** (`gs://blankbits-forup-market-data` or `./data`). Never pass `/massive`, `/refdata`, `/derived`, `/signals`, or `/experiments` suffixes; resolve domain paths through `forup_lake.paths.resolve_lake_uris()` (or `FORUP_MASSIVE_URI` / `FORUP_REFDATA_URI` / `FORUP_DERIVED_URI` / `FORUP_SIGNALS_URI` / `FORUP_EXPERIMENTS_URI` overrides).
- **Single source of truth for storage & catalog:**
  - Use [`packages/forup-lake`](packages/forup-lake) (`forup_lake.storage`, `forup_lake.paths`, `forup_lake.catalog`, `forup_lake.duckdb_utils`, `forup_lake.manifest`, `forup_lake.refdata`). Do not duplicate `GCSStorage` / `LocalStorage` or hardcode GCS paths in apps.
  - Use [`packages/forup-web`](packages/forup-web) for shared dark-theme CSS tokens (`theme.css`), shared connection alert strip (`.forup-alert-strip`, `alert_strip.js` / `compose_app_js()`), canonical `/favicon.svg`, and graceful `SIGTERM` HTTP shutdown.
  - All GCS dataset schemas & versions are declared in [`packages/forup-lake/src/forup_lake/catalog/datasets.yaml`](packages/forup-lake/src/forup_lake/catalog/datasets.yaml); regenerate `docs/data-catalog.md` whenever it changes.
- **Strict `2025` single-use OOS lockbox:** Research, exploration, audits, and CV use **`2021–2024` only**. Never read, inspect, summarize, or tune on `2025` candidate, NBBO, or return data. Default date ceiling in backtesting code stays `<= 2024-12-31`.
- **Terminology:** Always use `td` for trading-day windows (`1td`, `5td`, `20td`, `60td`) and `s` for intraday seconds (`10s`, `60s`, `300s`). Use explicit execution names (`quote-based NBBO execution`, `sub-second raw tick replay`).
- **4-layer separation:** Keep Foundational Derived Data (`apps/derived-market-data`), Signal/Candidate Generation (`apps/signals`), Backtesting & Validation (`apps/backtest-engine`, strategy-agnostic), and Strategy Definitions cleanly decoupled.
- **Modularity & size ceilings (CI-enforced):** Target `<= 600` LOC per new production logic file (matching `checks/review_policy.json`'s `max_prepack_file_lines`) and `<= 200` lines per routine/component; split transport/I/O, domain logic, and UI rendering on day 1. Enforced via shrink-only baselines in [`checks/size_baselines.json`](checks/size_baselines.json) and `noExcessiveLinesPerFunction` in [`biome.json`](biome.json).

## Parallel Agents & Contract-PR Discipline

- **Single-writer ownership:** Each GCS dataset prefix and app directory has one owner declared in `datasets.yaml`. Stay inside your assigned app boundary unless making a deliberate contract change.
- **Two-phase contract PRs:** Land shared contract edits (`packages/forup-lake`, `packages/forup-web`, `catalog/datasets.yaml`, shared protocols) in a small, verified commit **before** fanning out parallel agent work across independent `apps/*`.
- **Offline tests first:** Use `forup_lake.testing.build_mini_lake()` (synthetic 5-day `2024` fixture) or app-local fixtures so tests run fast with zero GCS or `2025` access.

## GCP, CI/CD & Deployment Rules

- **Target:** GCP project `blankbits`, region `us-east1`, bucket `gs://blankbits-forup-market-data/`. Always pass `--project=blankbits`, `--region=us-east1`, `--quiet`. **Never touch `vibe-card` in `us-west1`.**
- **No GitHub Actions:** `blankbits` has an Actions billing lock. Use path-filtered Google Cloud Build (`apps/<app>/cloudbuild.yaml`, `packages/<pkg>/cloudbuild.yaml`, and root `cloudbuild.yaml` running `checks/test_repo_invariants.py`).
- **Deploy after git push:** Deploy affected Cloud Run Services/Jobs whenever files under `apps/` or `packages/` are pushed to `main` (unless asked not to). Web services scale to zero (`min-instances=0`, `SIGTERM` drain, hidden-tab pause).
- **Custom `.cloud.run` domains:** Subdomains must be 6–63 characters. Register new deployed web apps in [`apps/forup-hub/src/forup_hub/apps.json`](apps/forup-hub/src/forup_hub/apps.json) using concise, high-level use-case descriptions, then redeploy `forup-hub`.

## Keep Repo Context in Sync

Whenever a change adds/renames/removes an app, updates a Cloud Run service/job/domain, modifies `datasets.yaml`, or changes a shared convention, update the affected docs (`README.md`, `docs/architecture.md`, `docs/data-catalog.md`, `AGENTS.md`) in the same commit and pass `pytest checks/test_repo_invariants.py`.
