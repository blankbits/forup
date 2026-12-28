# Price Chart (`apps/price-chart`)

Minimalist dark trading-desk price and volume chart web app hosted at **https://forup-pc.cloud.run**.

## Modes

- **Live mode (default):** Reads 100% directly from the Massive API (`/v2/aggs/ticker/...` REST + multiplexed `wss://socket.massive.com/stocks` WebSocket updates over `/ws/live`). Zero GCS access.
- **Historical mode:** Reads 100% from GCS Silver Parquet (`us_stocks_sip/day_aggs_v1` and `us_stocks_sip/minute_aggs_v1`, plus optional point-in-time split adjustments from `refdata/silver/splits.parquet`) via DuckDB `httpfs` Range requests. Zero Massive API calls.

## Features

- **Time period presets & configurable bar size (`barScaling.js`):** Defaults to **60td** with presets for `Today` (Live mode only), `1td`, `5td`, `20td`, `60td`, `1 Year`, and `Custom`. The bar size dropdown (`1m`, `5m`, `15m`, `30m`, `1h`, `1D`, `1W`) snaps automatically to a visually balanced interval whenever the time period changes and can be overridden manually (with automatic daily fallback for pre-2021 historical dates without `minute_aggs_v1`).
- **Chart types & volume:** Defaults to **Candlestick** (`#10b981` up / `#ef4444` down) and supports a **white Line** plot (`#ffffff`), paired with flat solid **gray** volume bars underneath.
- **Dynamic right-axis formatting:** Automatically infers tick precision (equities, index futures, Treasury/rate futures, FX, and sub-dollar instruments) and sizes the right axis and marker pills to fit long formatted prices cleanly on one line.
- **High/Low/POC & optional VAP:** Toggleable **H/L/POC** horizontal dashed lines and right-axis pills (**High `#38bdf8`**, **Low `#fb923c`**, **POC `#94a3b8`**), optional **VAP** toggle (default OFF) displaying matching gray Volume-at-Price bars on the right, and an upper-right **`?`** help modal.
- **Aligned multi-day axis ticks:** Multi-day intraday charts align bottom timestamps cleanly to day starts and `12:00` midday marks.
- **Adjustments & sessions:** Optional split adjustment (**Adj**, default ON) and extended hours (**Ext**, default OFF for intraday `1m`–`1h` bars).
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
| `GET /api/live/bars` | Live Massive REST bars (`symbol`, `preset`, `barSize`, `from`, `to`, `adjusted`, `extended`) |
| `GET /api/historical/availability` | Available GCS Parquet trading dates (`day_aggs_v1` & `minute_aggs_v1`) |
| `GET /api/historical/bars` | Historical GCS Parquet bars (`symbol`, `preset`, `barSize`, `asOf`, `from`, `to`, `adjusted`, `extended`) |
| `WS /ws/live` | Multiplexed Massive `AM` / `T` live update relay |

## Cloud Run Deployment (`blankbits`, `us-east1`)

Build from the **repo root** using the multi-stage `apps/price-chart/Dockerfile` (which bundles `packages/forup-node-lake` and `packages/forup-web/src/forup_web/static/theme.css`):

```bash
TAG=$(git rev-parse --short HEAD)
IMAGE="us-east1-docker.pkg.dev/blankbits/forup/price-chart:${TAG}"

gcloud builds submit . \
  --project="blankbits" \
  --region="us-east1" \
  --default-buckets-behavior=regional-user-owned-bucket \
  --config=/dev/stdin <<EOF
steps:
  - name: gcr.io/cloud-builders/docker
    args: ["build", "-f", "apps/price-chart/Dockerfile", "-t", "${IMAGE}", "."]
images: ["${IMAGE}"]
options:
  machineType: E2_HIGHCPU_8
  logging: CLOUD_LOGGING_ONLY
EOF

gcloud run services update price-chart \
  --project="blankbits" \
  --region="us-east1" \
  --image="${IMAGE}" \
  --quiet
```
