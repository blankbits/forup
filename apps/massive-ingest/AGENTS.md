# `massive-ingest` Local Guide

Sole writer of `massive/` (`bronze/reference/{splits,tickers}.json` and `silver/us_stocks_sip/*`). Houses Cloud Run Job ingestion and Monitor Web UX (`forup-mi.cloud.run`).

- **Module map:** `massive_s3.py` (S3 flat files), `reference.py` (REST reference JSON), `convert.py` (ZSTD Silver Parquet), `pipeline.py`, `runs.py` + `runs_backends.py` (orchestration/backends), `nyse_calendar.py` (stdlib UI date estimator), `web.py` (HTTP API + UI).
- **Invariants:** `FORUP_STORAGE_URI` is lake root; `load_config()` resolves `<root>/massive` internally (explicit YAML `storage.root_uri` still honored for unit tests). All Massive API/S3 calls live exclusively in this app.
- **Verify:**
  ```bash
  uv pip install --python .venv/bin/python -e ../../packages/forup-lake -e ../../packages/forup-web -e ".[dev]"
  .venv/bin/ruff check src tests examples && .venv/bin/pytest -v
  ```
- **Deploy:** `PROJECT_ID=blankbits ./deploy/gcp/setup_daily_job.sh` (also update `forup-massive-ingest-queue` if job image changes).
