# `signals` Local Guide

Owns modular, versioned trading signal and candidate detectors under `derived/signals/` and `derived/features/` (`derived.signals.level_touches`, `derived.features.level_touches_nbbo`).

- **Module map:** `registry.py` (`SignalDetector` protocol + `DetectorRegistry`), `tod.py` (lossless on-demand TOD scoring from `tod_10s_daily`), `detectors/level_touches.py` (`level_touches`), `detectors/level_touches_nbbo.py` (`level_touches_nbbo`), `runner.py` (sharded orchestrator), `validate.py` (causality/schema QA), `cli.py`.
- **Adding a detector:** Implement `SignalDetector` in `src/signals/detectors/<name>.py`, register it in `detectors/__init__.py`, and declare its dataset in `packages/forup-lake/src/forup_lake/catalog/datasets.yaml`.
- **Invariants:** Strictly causal (`<= signal_ts_ns`); read `derived/bars`, `derived/rollups`, `derived/baselines`, `massive/`, and `refdata/` strictly read-only via `forup_lake`; never re-introduce materialized `tod_volume_profiles`; never read or inspect `2025` Parquet data in dev/tests.
- **Verify:**
  ```bash
  uv pip install --python .venv/bin/python -e ../../packages/forup-lake -e ".[dev]"
  .venv/bin/ruff check src tests && .venv/bin/pytest -v
  ```
- **Deploy:** `PROJECT_ID=blankbits ./deploy/gcp/setup_job.sh` (Cloud Run Job `forup-signals`, 4 vCPU / 8Gi, repo-root Docker build).
