# Price Chart (`apps/price-chart`)

Minimalist dark trading-desk price and volume chart web app hosted at **https://forup-pc.cloud.run**.

## Modes

- **Live mode (default):** Reads 100% directly from the Massive API (`/v2/aggs/ticker/...` REST + multiplexed `wss://socket.massive.com/stocks` WebSocket updates over `/ws/live`). Zero GCS access.
- **Historical mode:** Reads 100% from GCS Silver Parquet (`us_stocks_sip/day_aggs_v1` and `us_stocks_sip/minute_aggs_v1`, plus optional point-in-time split adjustments from `refdata/silver/splits.parquet`) via DuckDB `httpfs` Range requests. Zero Massive API calls.

## Features

- **Time period presets & auto bar scaling (`barScaling.js`):** Defaults to **60td** with presets for `Today`, `1td`, `5td`, `20td`, `60td`, `1 Year`, and `Custom`. Automatically selects `1m` / `5m` / `15m` / `30m` / `1D` / `1W` bars for visual clarity, with automatic daily fallback for pre-2021 historical dates not covered by `minute_aggs_v1`.
- **Chart types & volume:** Defaults to **Line** (cyan stroke with subtle vertical fill) and supports **Candlestick** (`#10b981` up / `#ef4444` down), paired with an aligned directional volume bar plot underneath.
- **Optional High/Low markers:** Toggleable **H/L** horizontal dashed lines, extremum ring markers, and right-axis pills using the exact `price-ladder-viewer` colors (**High `#38bdf8`**, **Low `#fb923c`**).
- **Adjustments & sessions:** Optional split adjustment (**Adj**, default ON) and extended hours (**Ext**, default OFF for intraday bars).
- **Scale-to-zero hygiene:** Pauses live sockets after a `30s` hidden-tab grace period or `10m` inactivity (`idlePolicy.ts`), auto-resumes on focus/interaction, and handles `SIGTERM` cleanly.

## Quickstart

```bash
cd apps/price-chart

# Install dependencies
bun install

# Run unit & DuckDB integration tests
bun run test

# Type-check and build production bundle
bun run build

# Start standalone server (defaults to PORT=8080)
MASSIVE_API_KEY=your_key npm start
```

## HTTP & WebSocket Endpoints

| Endpoint | Description |
| :--- | :--- |
| `GET /` | SPA HTML shell |
| `GET /favicon.svg` | Shared `forup` double-chevron SVG favicon |
| `GET /api/health` | Service health & configured provider/storage flags |
| `GET /api/live/bars` | Live Massive REST bars (`symbol`, `preset`, `from`, `to`, `adjusted`, `extended`) |
| `GET /api/historical/availability` | Available GCS Parquet trading dates (`day_aggs_v1` & `minute_aggs_v1`) |
| `GET /api/historical/bars` | Historical GCS Parquet bars (`symbol`, `preset`, `asOf`, `from`, `to`, `adjusted`, `extended`) |
| `WS /ws/live` | Multiplexed Massive `AM` / `T` live update relay |

## Cloud Run Deployment (`blankbits`, `us-east1`)

```bash
cd apps/price-chart
CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud alpha run deploy price-chart \
  --project="blankbits" \
  --billing-project="blankbits" \
  --source . --no-build --base-image=nodejs22 --run-upload \
  --region="us-east1" \
  --cpu=1 --memory=1Gi \
  --min-instances=0 --cpu-boost \
  --allow-unauthenticated \
  --set-env-vars="FORUP_HISTORICAL_STORAGE_URI=gs://blankbits-forup-market-data/massive,FORUP_REFDATA_STORAGE_URI=gs://blankbits-forup-market-data/refdata" \
  --set-secrets="MASSIVE_API_KEY=massive-api-key:latest" \
  --labels=managed-by=antigravity \
  --domain="forup-pc.cloud.run" \
  --quiet
```
