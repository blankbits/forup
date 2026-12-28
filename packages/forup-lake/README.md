# `forup-lake` (`packages/forup-lake`)

Shared data-lake library for `blankbits/forup`. Single source of truth for:

- **Declarative data catalog** (`src/forup_lake/catalog/datasets.yaml`) and Markdown renderer (`docs/data-catalog.md`)
- **Unified `FORUP_STORAGE_URI` resolution** (`forup_lake.paths`) — always the lake root (`gs://blankbits-forup-market-data` or `./data`), rejecting accidental `/massive`, `/refdata`, `/derived`, `/signals`, or `/experiments` suffixes
- **Storage backends** (`forup_lake.storage`) — `LocalStorage` and `GCSStorage` with atomic writes, exclusive create, parallel staging, and `PAR1` Parquet verification
- **DuckDB helpers** (`forup_lake.duckdb_utils`) — SQL quoting, config, COPY options, and bulk `UNNEST` inserts
- **Idempotent stage manifests** (`forup_lake.manifest`) and **PIT refdata snapshot loader** (`forup_lake.refdata`)
- **Synthetic mini-lake fixture** (`forup_lake.testing.build_mini_lake`) — deterministic 5-day / 3-ticker `2024` dataset for offline tests (never touches `2025`)

## Verify

```bash
uv sync --frozen --package forup-lake --extra dev
.venv/bin/ruff check packages/forup-lake/src packages/forup-lake/tests
.venv/bin/pytest -v packages/forup-lake/tests
```
