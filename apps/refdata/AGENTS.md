# `refdata` Local Guide

Sole writer of `refdata/` (`silver/universe_memberships.parquet`, `silver/splits.parquet`, `_meta/manifest.json`) and Web Viewer (`forup-r.cloud.run`).

- **Module map:** `build.py` (memberships), `splits.py` (offline split compilation + validation from `massive/bronze/reference/`), `figi.py` (OpenFIGI mapping), `validate.py`, `client.py` (DuckDB read API), `web.py` (HTTP API + viewer).
- **Invariants:** Zero live Massive API calls—read untouched vendor files from `massive/bronze/reference/` and `massive/silver/us_stocks_sip/day_aggs_v1/`. Keep missing-input fail-closed behavior (`require_splits`) and call `verify_local_parquet()` before GCS upload.
- **Verify:**
  ```bash
  uv sync --frozen --package forup-refdata --extra dev
  .venv/bin/ruff check apps/refdata/src apps/refdata/tests && .venv/bin/pytest apps/refdata -v
  ```
- **Deploy:** `PROJECT_ID=blankbits ./apps/refdata/deploy/gcp/deploy.sh`.
