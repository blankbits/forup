---
name: new-forup-app
description: >-
  Use this skill when scaffolding, adding, wiring CI for, or deploying a new app
  in the blankbits/forup monorepo so it matches shared packages/forup-lake and
  packages/forup-web contracts, Cloud Build CI, Cloud Run scale-to-zero,
  forup-hub registration, and mechanical repo-invariant checks.
---

# Adding a New App to `forup`

Follow this runbook whenever creating or deploying an app under `apps/` in `blankbits/forup`.

## 1. Scope & Boundary Check

1. Read [`docs/architecture.md`](../../../docs/architecture.md) and [`docs/data-catalog.md`](../../../docs/data-catalog.md) to verify single-writer ownership and prevent duplicating existing apps or datasets.
2. For backtesting, CV, execution, or strategy work, read [`docs/research-methodology.md`](../../../docs/research-methodology.md) first.
3. Use `<kebab-case-name>` for `apps/<kebab-case-name>/` and `<snake_case>` for its Python package (`src/<snake_case>/`).
4. Reuse [`packages/forup-lake`](../../../packages/forup-lake) (`storage`, `paths`, `catalog`, `duckdb_utils`, `manifest`, `refdata`, `testing`) and [`packages/forup-web`](../../../packages/forup-web) (`theme.css`, `favicon.svg`, `compose_app_css`, `serve_http_with_graceful_shutdown`). **Do not** copy `storage.py`, `:root` CSS tokens, or `favicon.svg` into a new app.
5. Land any new GCS dataset or shared contract change in `packages/forup-lake/src/forup_lake/catalog/datasets.yaml` first (and regenerate `docs/data-catalog.md`).
6. Keep new production logic files `<= 600` LOC and routines/components `<= 200` lines from commit 1 (enforced across all apps by `checks/size_baselines.json` and `biome.json` in `forup-pr-invariants`).

## 2. Standard Directory Skeleton

```text
apps/<kebab-case-name>/
├── src/<snake_case>/          # Scoped Python package (or src/ for Node/TS)
├── tests/                     # Fast offline unit tests (use forup_lake.testing.build_mini_lake)
├── AGENTS.md                  # Optional 15–30 line local guide (only for non-trivial apps)
├── cloudbuild.yaml            # Path-filtered Google Cloud Build CI
├── cloudbuild.deploy.yaml     # Repo-root Docker build config (when deploying via image)
├── Dockerfile                 # Builds from repo root copying packages/* + apps/<app>
├── deploy/gcp/                # deploy.sh or setup_job.sh (FORUP_STORAGE_URI=gs://$BUCKET_NAME)
├── pyproject.toml             # Or package.json (+ bun.lock)
├── .gitignore
└── README.md
```

## 3. Cloud Build CI (`apps/<kebab-case-name>/cloudbuild.yaml`)

Do **not** add GitHub Actions workflows (`blankbits` has an Actions billing lock).

```yaml
# Cloud Build CI config for apps/<kebab-case-name> (locked via root uv.lock).
steps:
  - id: install
    name: ghcr.io/astral-sh/uv:python3.12-bookworm-slim
    entrypoint: uv
    args: ["sync", "--frozen", "--package", "forup-<kebab-case-name>", "--extra", "dev"]

  - id: lint
    name: ghcr.io/astral-sh/uv:python3.12-bookworm-slim
    dir: apps/<kebab-case-name>
    entrypoint: /workspace/.venv/bin/ruff
    args: ["check", "src", "tests"]

  - id: typecheck
    name: ghcr.io/astral-sh/uv:python3.12-bookworm-slim
    dir: apps/<kebab-case-name>
    entrypoint: /workspace/.venv/bin/pyright
    args: ["--project", "/workspace/pyproject.toml", "--pythonpath", "/workspace/.venv/bin/python", "src"]

  - id: test
    name: ghcr.io/astral-sh/uv:python3.12-bookworm-slim
    dir: apps/<kebab-case-name>
    entrypoint: /workspace/.venv/bin/pytest
    args: ["-v"]

options:
  logging: CLOUD_LOGGING_ONLY
```

For Node/TS apps, mirror `apps/price-chart/cloudbuild.yaml` (`oven/bun:1`).

## 4. Web Service & Cloud Run Checklist

- **Shared assets:**
  - Python apps: call `compose_app_css(...)`, `favicon_svg_bytes()`, and `serve_http_with_graceful_shutdown(...)` from `forup_web`.
  - Node/Vite apps: `@import "../../../../packages/forup-web/src/forup_web/static/theme.css";` in `src/styles/app.css` and copy `packages/forup-web/src/forup_web/static/favicon.svg` to `public/favicon.svg` (enforced by `checks/test_repo_invariants.py`).
- **Scale-to-zero:** `min-instances=0`, request-based CPU billing, `startup-cpu-boost`, graceful `SIGTERM` drain, client visibility/idle pause.
- **Unified URI:** Always pass `FORUP_STORAGE_URI=gs://blankbits-forup-market-data` (lake root, no subfolder suffix).
- **Custom domain:** `.cloud.run` subdomains must be 6–63 characters (`forup-<short>.cloud.run`).
- **Register in `forup-hub`:** Add a concise, high-level entry to [`apps/forup-hub/src/forup_hub/apps.json`](../../../apps/forup-hub/src/forup_hub/apps.json) and redeploy `forup-hub`.

## 5. Sync Docs, Verify & Deploy

1. Run local app lint + tests AND `.venv/bin/pytest -v checks/test_repo_invariants.py`.
2. Update root [`README.md`](../../../README.md), [`docs/architecture.md`](../../../docs/architecture.md), and (if datasets changed) regenerate [`docs/data-catalog.md`](../../../docs/data-catalog.md).
3. Open a pull request targeting `main` (`gh pr create`) and merge via `gh pr merge --squash --auto` after `forup-pr-invariants` and `forup-pr-code-review` pass.
4. Deploy to `blankbits` / `us-east1` (never touch `vibe-card` in `us-west1`), grant `forup-ci-deployer@blankbits.iam.gserviceaccount.com` scoped `roles/run.developer` (and `roles/iam.serviceAccountUser` on any new runtime SA), and add matching `forup-pr-<app>` / `forup-cd-<app>` Cloud Build triggers using `cloudbuild.cd-python.yaml` or `cloudbuild.cd-node.yaml`.
5. Verify live `Ready: True` and HTTP `200` on `/`, `/favicon.svg` (`image/svg+xml`), and `/api/health`.
