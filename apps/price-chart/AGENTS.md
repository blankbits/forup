# `price-chart` Local Guide

Live Massive + historical GCS price/volume charting SPA (`forup-pc.cloud.run`) with Canvas 2D renderer and PIT split-adjusted historical views.

- **Module map:** `server.js` (HTTP + WS relay), `massiveClient.js`, `historicalStore.js` (DuckDB/GCS reader for `day_aggs_v1`, `minute_aggs_v1`, and `refdata/silver/splits.parquet` via shared `packages/forup-node-lake`), `barScaling.js`, `src/engine/`, `src/components/`.
- **Invariants:** CSS tokens come from `packages/forup-web/src/forup_web/static/theme.css` with only the 3 app-specific overrides (`--bg-chart`, `--accent-orange`, `--accent-red`). `public/favicon.svg` must match `forup-web`. Zero Massive API calls in historical mode.
- **Verify:** `bun run test && bun run build`; deploy via root-context multi-stage `apps/price-chart/Dockerfile` built on Cloud Build into Artifact Registry.
