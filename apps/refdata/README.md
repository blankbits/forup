# Refdata (`apps/refdata`)

Streamlined, point-in-time refdata utility for `forup`, backed by **DuckDB** and **ZSTD Parquet**.

Provides canonical **S&P 500 historical universe constituents (`2015-12-29` .. `2026-12-22`)** aligned strictly to **Massive trading availability**, with **OpenFIGI / Massive `composite_figi` and `cik`** identifiers (`503/503` active constituents have `composite_figi`; `782/782` total intervals have `composite_figi` or `cik`), in a strictly additive schema ready for additional universes, futures, and options later.

## Storage Layout

Built artifacts default to `./data/refdata` (overridable via `--storage-uri` / `FORUP_STORAGE_URI` pointing at the **lake root** so `<root>/refdata` is resolved, or `--refdata-uri` / `FORUP_REFDATA_URI` to override the `refdata/` domain URI directly), matching `apps/massive-ingest`'s `silver / _meta` layout:

```text
<storage_uri>/
├── silver/
│   ├── universe_memberships.parquet   # Half-open [valid_from, valid_to) ZSTD Parquet
│   └── splits.parquet                 # Composite-FIGI-resolved, validated corporate splits
└── _meta/
    └── manifest.json                  # Coverage bounds, splits stats, row/FIGI counts, source SHA-256 hashes
```

All **Massive API interactions** (`MASSIVE_API_KEY`, `api.massive.com`, S3 flat files) are strictly centralized in [`apps/massive-ingest`](../massive-ingest). `refdata` consumes `<FORUP_STORAGE_URI>/massive/bronze/reference/{splits,tickers}.json` and `silver/us_stocks_sip/{day_aggs_v1,minute_aggs_v1}` **100% offline**.

Git-versioned canonical seed files live under `seeds/<universe>/` (auto-discovered on `build`):

```text
seeds/sp500/
├── coverage.json      # universe_id, coverage_start, coverage_end, count_bounds, description, reference_sources
└── memberships.csv    # symbol,valid_from,valid_to,composite_figi,share_class_figi,cik,name
```

> Note: Silver Parquet tables and `datasets.yaml` standardize on `ticker`; `memberships.csv`, default TSV exports, and CLI `--id-type symbol` retain `symbol` as a backward-compatible alias.

### Invariants Enforced on `build`
- Every `valid_from` lies within `[coverage_start, coverage_end]`; `valid_from < valid_to` when closed.
- Zero overlapping `[valid_from, valid_to)` intervals per `(universe_id, ticker)`.
- Active constituent count stays within `count_bounds` (`[498, 508]` for `SP500`) across every boundary date.

### Strict Availability Rules Enforced on `validate`
- Compares every interval offline against `SPY` in `<massive_uri>/silver/us_stocks_sip/day_aggs_v1` (`max_delist_lag_days=0`).
- Zero missing leading, trailing, or all-missing intervals allowed.
- Short interior halts (`<= 2` trading days) are checked offline against `silver/us_stocks_sip/minute_aggs_v1` when available.

## Quickstart

```bash
# From repo root (recommended)
uv sync --frozen --package forup-refdata --extra dev
source .venv/bin/activate

# Compile canonical seed CSVs -> Silver ZSTD Parquet + manifest (100% offline)
refdata build

# Compile Silver splits.parquet strictly offline from massive/bronze/reference/splits.json
# (run `massive-ingest sync-reference` first to refresh Bronze JSONs)
refdata sync-splits --massive-uri gs://blankbits-forup-market-data/massive
refdata validate-splits SP500 --massive-uri gs://blankbits-forup-market-data/massive

# Query constituents on any covered date (tickers, FIGIs, or TSV)
refdata members SP500 --date 2026-12-22
refdata members SP500 --date 2026-12-22 --id-type figi
refdata members SP500 --date 2026-12-22 --format tsv

# Export a structured TSV for external validation (stdout or --out file)
refdata export SP500 --date 2026-12-22 --out sp500_2026-12-22.tsv
refdata export SP500 --date 2026-12-22 --columns ticker,composite_figi,cik,name

# Launch the web viewer locally (defaults to http://127.0.0.1:8080)
refdata serve

# Inspect coverage bounds and FIGI coverage
refdata status

# Validate every interval strictly offline against Silver day_aggs_v1 + minute_aggs_v1 Parquet
refdata validate SP500 --massive-uri gs://blankbits-forup-market-data/massive

# Resolve missing FIGIs / CIKs directly into memberships.csv
refdata resolve-figi --source openfigi
refdata resolve-figi --source massive --massive-uri gs://blankbits-forup-market-data/massive
```

## Web Viewer & HTTP API

The built-in stdlib HTTP server (`refdata serve`) serves a responsive dark trading-desk UI (matching `apps/price-ladder-viewer`) to browse all defined universes, filter and sort constituents for any covered date, inspect per-symbol membership history, and copy or download the canonical TSV.

Hosted on Google Cloud Run (`blankbits`, `us-east1`) at **https://forup-r.cloud.run**.

| Endpoint | Description |
| :--- | :--- |
| `GET /` | Web viewer UI (`index.html`) |
| `GET /assets/<file>` | Static CSS/JS assets (`app.css`, `app.js`) |
| `GET /api/health` | Service health check, universe count, splits availability, and storage backend |
| `GET /api/universes` | List all defined universes plus public splits validation summary |
| `GET /api/universes/<universe_id>/members[?date=YYYY-MM-DD]` | Point-in-time constituent rows (defaults to `coverage_end`) |
| `GET /api/universes/<universe_id>/export.tsv[?date=YYYY-MM-DD&columns=...]` | Downloadable canonical TSV matching `export_universe_tsv` |
| `GET /api/universes/<universe_id>/history?symbol=<SYMBOL>[&as_of=YYYY-MM-DD]` | Membership intervals, FIGI-linked corporate splits, and cumulative PIT factors |
| `GET /api/universes/<universe_id>/changes[?action=...&start=...&end=...&q=...]` | Derived `ADDED`, `REMOVED`, and FIGI/CIK-linked `RENAMED` universe events |
| `GET /api/universes/<universe_id>/changes.tsv[?action=...&start=...&end=...&q=...&columns=...]` | Downloadable canonical TSV of matching universe changes |
| `GET /api/splits[?scope=<UNIVERSE\|ALL>&status=...&sort=...&dir=...&start=...&end=...&q=...&limit=...&offset=...]` | Filterable, server-sorted, paginated corporate splits table (`verified_small_ratio` status supported) |
| `GET /api/splits/export.tsv[?scope=...&status=...&start=...&end=...&q=...&columns=...]` | Downloadable canonical TSV of all matching splits |
| `GET /api/splits/instrument?composite_figi=<FIGI>[&ticker=<SYM>]` | Splits and membership intervals linked to one instrument |

## Python API

```python
import datetime as dt
from refdata import RefdataClient

meta = RefdataClient("./data/refdata")  # or "gs://<bucket>/refdata"

# List all defined universes
universes = meta.list_universes()

# Point-in-time tickers or canonical FIGIs
tickers = meta.universe_members("SP500", as_of=dt.date(2026, 12, 22))
figis = meta.universe_members("SP500", as_of=dt.date(2026, 12, 22), id_type="figi")

# Full row dicts for a date or symbol history
rows = meta.universe_members_rows("SP500", as_of=dt.date(2026, 12, 22))
history = meta.symbol_history_rows("SP500", "FISV")

# Export a clean TSV string or atomic file for external validation
tsv_text = meta.export_universe_tsv("SP500", as_of=dt.date(2026, 12, 22))
meta.export_universe_tsv("SP500", as_of=dt.date(2026, 12, 22), output_path="sp500.tsv")

# Coverage guard
start, end = meta.universe_coverage("SP500")

# Join directly with apps/massive-ingest Silver Parquet in DuckDB
con = meta.connect()
rel = con.sql("""
    SELECT d.*
    FROM read_parquet('data/massive/silver/us_stocks_sip/day_aggs_v1/year=2026/month=*/date=*/*.parquet',
                      hive_partitioning=true) d
    JOIN universe_memberships m
      ON m.universe_id = 'SP500'
     AND m.ticker = d.ticker
     AND d.date >= m.valid_from
     AND (m.valid_to IS NULL OR d.date < m.valid_to)
""")
```

## Running Tests & Lint

```bash
cd apps/refdata
../../.venv/bin/ruff check src tests
../../.venv/bin/pytest -v
```
