# `apps/signals`

Modular, versioned trading signal and candidate detectors for `forup` (DuckDB + ZSTD Parquet).

Reads foundational market data (`derived/bars`, `derived/rollups`, `derived/baselines`, `massive/`, and `refdata/`) **strictly read-only** via `packages/forup-lake` and writes versioned signal and feature tables under `derived/signals/` and `derived/features/`.

## Built-in Detectors

| Detector | Dataset ID | Path | Dependencies |
| :--- | :--- | :--- | :--- |
| `level_touches` | `derived.signals.level_touches` | `derived/signals/level_touches/v=1/` | `trades_1s`, `session_levels`, `tod_10s_daily` (on-demand TOD) |
| `level_touches_nbbo` | `derived.features.level_touches_nbbo` | `derived/features/level_touches_nbbo/v=1/` | `level_touches`, `massive/silver/us_stocks_sip/quotes_v1` |

`tod_volume_profiles` is intentionally **not** materialized; time-of-day volume baselines are computed losslessly on demand via `signals.tod.compute_tod_baselines_for_points` only for touched `(composite_figi, bin_end_s)` points.

## Adding a New Detector

New detectors (for example, `orb` or `vwap_reversion`) plug into `DetectorRegistry` without modifying existing detectors, the runner, or the validator:

1. Declare the output dataset and `owner: apps/signals` in `packages/forup-lake/src/forup_lake/catalog/datasets.yaml` and regenerate `docs/data-catalog.md`.
2. Implement the `SignalDetector` protocol (`signals.registry`) in `src/signals/detectors/<name>.py` with `name`, `dataset_id`, `schema_version`, `depends_on`, `aliases`, `output_prefix`, `output_rel_path`, `config_hash`, `input_fingerprints`, `build_date`, and `validate_date`.
3. Register the instance in `src/signals/detectors/__init__.py` (`register_builtin_detectors`).
4. Add optional detector-specific config under `detectors:` in `config/signals.yaml`.

## Local Setup & Offline Tests

```bash
cd apps/signals
uv venv .venv
uv pip install --python .venv/bin/python -e ../../packages/forup-lake -e ".[dev]"
.venv/bin/ruff check src tests
.venv/bin/pytest -v
```

## CLI Examples (`2024` Sample)

```bash
signals list-detectors
signals run --detectors level_touches,level_touches_nbbo --start 2024-06-13 --end 2024-06-14 --dry-run
signals status
signals validate --start 2024-06-13 --end 2024-06-14
```

## Deployment (Cloud Run Job)

`forup-signals` runs on Cloud Run Jobs (4 vCPU / 8Gi, `--parallelism=20`, `FORUP_STORAGE_URI=gs://blankbits-forup-market-data`).

```bash
PROJECT_ID=blankbits ./apps/signals/deploy/gcp/setup_job.sh
```
