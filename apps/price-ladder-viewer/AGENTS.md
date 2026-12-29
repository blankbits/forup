# `price-ladder-viewer` Local Guide

Provider-agnostic browser MD Trader-style static price ladder (`forup-plv.cloud.run`) with Web Worker + Canvas 2D renderer and live/historical feeds.

- **Module map:** `server.js` (HTTP + WS relay), `historicalStore.js` (DuckDB/GCS Parquet reader via shared `packages/forup-node-lake`), `liveVapBackfill.js` (parallel time-sliced live session VAP backfill), `src/workers/feedWorker.ts`, `src/engine/` (`OrderBookEngine`, `LadderCanvasRenderer`, provider adapters), `src/components/`.
- **Invariants:** Keep provider-specific wire logic inside `src/engine/providers/`. CSS tokens come from `packages/forup-web/src/forup_web/static/theme.css` (bundled into `dist/` by Vite). `public/favicon.svg` must match `forup-web`. Preserve zero-copy `ArrayBuffer` transfer ownership (no post-transfer detachment/reuse), `ROW_STRIDE`/layout parity between `OrderBookEngine` (`src/workers/feedWorker.ts`) and `src/engine/LadderCanvasRenderer.ts`, `requestAnimationFrame`/DPR resize cleanup, and hidden-tab idle pause.
- **Verify:** `bun run test && bun run build`; deploy via root-context multi-stage `apps/price-ladder-viewer/Dockerfile` built on Cloud Build into Artifact Registry.
