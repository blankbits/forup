# `market-metadata` Local Guide

Sole writer of `refdata/` (`silver/universe_memberships.parquet`, `silver/splits.parquet`, `_meta/manifest.json`) and Web Viewer (`forup-mm.cloud.run`).

- **Module map:** `build.py` (memberships), `splits.py` (offline split compilation + validation from `massive/bronze/reference/`), `figi.py` (OpenFIGI mapping), `validate.py`, `client.py` (DuckDB read API), `web.py` (HTTP API + viewer).
- **Invariants:** Zero live Massive API calls—read untouched vendor files from `massive/bronze/reference/` and `massive/silver/us_stocks_sip/day_aggs_v1/`.
- **Verify:**
  ```bash
  uv pip install --python .venv/bin/python -e ../../packages/forup-lake -e ../../packages/forup-web -e ".[dev]"
  .venv/bin/ruff check src tests main.py && .venv/bin/pytest -v
  ```
- **Deploy:** `PROJECT_ID=blankbits ./deploy/gcp/deploy.sh`.
