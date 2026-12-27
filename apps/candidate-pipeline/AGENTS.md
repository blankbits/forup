# `candidate-pipeline` Local Guide

Owns causal 1s bars, daily rollups, `ew_sp500_1s`, `session_levels`, `level_touches`, and `level_touches_nbbo` under `derived/` (scheduled to split into `apps/derived-market-data` and `apps/signals`).

- **Module map:** `bars.py` (`trades_1s` + rollups), `benchmarks.py` (`ew_sp500_1s`), `baselines.py` (`session_levels` + on-demand `compute_tod_baselines_for_points`), `candidates.py` (`level_touches`), `features.py` (`level_touches_nbbo`), `pipeline.py` (orchestrator), `validate.py` (causality QA).
- **Invariants:** Strictly causal (`<= signal_ts_ns`); read `massive/` and `refdata/` read-only; TOD baselines are scored on demand (do not re-introduce materialized `tod_volume_profiles`).
- **Verify:**
  ```bash
  uv pip install --python .venv/bin/python -e ../../packages/forup-lake -e ".[dev]"
  .venv/bin/ruff check src tests && .venv/bin/pytest -v
  ```
- **Deploy:** `PROJECT_ID=blankbits ./deploy/gcp/setup_job.sh` (repo-root Docker build).
