# `backtest-engine` Local Guide

Strategy-agnostic backtesting, purged CV, statistical validation (PBO/DSR/SPA/Romano-Wolf), immutable experiment ledger, and read-only Ledger Web UX (`forup-be.cloud.run`).

- **Module map:** `strategy.py` (protocol), `data.py` (causal loader), `execution.py` (quote-based NBBO fills + hygiene filters), `benchmarks.py` (3-view `ew_sp500_1s` returns), `cv.py` (`select_cpcv_params` + walk-forward), `stats.py`, `lockbox.py` (`2025` guard), `ledger.py` (immutable append-only writes), `web.py` (GET/HEAD only).
- **Invariants:** Never add `"2025-"` literals outside `lockbox.py` / `config.py` (CI-enforced). Keep strategy rules out of this engine. Read `massive/`, `derived/`, `signals/` strictly read-only; write exclusively to `experiments/` via `write_text_exclusive`.
- **Verify:**
  ```bash
  uv pip install --python .venv/bin/python -e ../../packages/forup-lake -e ../../packages/forup-web -e ".[dev]"
  .venv/bin/ruff check src tests && .venv/bin/pytest -v
  ```
- **Deploy:** `PROJECT_ID=blankbits ./deploy/gcp/setup_job.sh`.
