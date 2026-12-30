# Multi-stage root-context Dockerfile for apps/price-ladder-viewer.
# Build from repo root:
#   docker build -f apps/price-ladder-viewer/Dockerfile -t us-east1-docker.pkg.dev/blankbits/forup/price-ladder-viewer:<TAG> .

FROM oven/bun:1 AS builder
WORKDIR /workspace

COPY packages/forup-node-lake/package.json packages/forup-node-lake/
COPY packages/forup-node-lake/src packages/forup-node-lake/src
COPY packages/forup-web/src/forup_web/static/theme.css packages/forup-web/src/forup_web/static/theme.css
COPY apps/price-ladder-viewer/package.json apps/price-ladder-viewer/bun.lock apps/price-ladder-viewer/
RUN cd apps/price-ladder-viewer && bun install --frozen-lockfile

COPY apps/price-ladder-viewer apps/price-ladder-viewer
RUN cd apps/price-ladder-viewer && bun run build

FROM oven/bun:1 AS prod-deps
WORKDIR /workspace
COPY packages/forup-node-lake/package.json packages/forup-node-lake/
COPY packages/forup-node-lake/src packages/forup-node-lake/src
COPY apps/price-ladder-viewer/package.json apps/price-ladder-viewer/bun.lock apps/price-ladder-viewer/
RUN cd apps/price-ladder-viewer && bun install --frozen-lockfile --production

FROM node:22-slim
ENV NODE_ENV=production PORT=8080 DUCKDB_EXTENSION_DIR=/opt/duckdb_ext
WORKDIR /workspace

COPY packages/forup-node-lake/package.json packages/forup-node-lake/
COPY packages/forup-node-lake/src packages/forup-node-lake/src
COPY --from=builder /workspace/apps/price-ladder-viewer/package.json /workspace/apps/price-ladder-viewer/bun.lock apps/price-ladder-viewer/
COPY --from=prod-deps /workspace/apps/price-ladder-viewer/node_modules apps/price-ladder-viewer/node_modules
COPY --from=builder /workspace/apps/price-ladder-viewer/dist apps/price-ladder-viewer/dist
COPY --from=builder \
  /workspace/apps/price-ladder-viewer/server.js \
  /workspace/apps/price-ladder-viewer/historicalStore.js \
  /workspace/apps/price-ladder-viewer/quoteSanitizer.js \
  /workspace/apps/price-ladder-viewer/liveVapBackfill.js \
  apps/price-ladder-viewer/

# Verify @duckdb/node-api native addon, pre-install httpfs into read-only dir, and check ESM resolution.
RUN mkdir -p /opt/duckdb_ext \
  && cd apps/price-ladder-viewer \
  && node -e "import('@duckdb/node-api').then(async ({DuckDBInstance}) => { const db = await DuckDBInstance.create(':memory:'); const c = await db.connect(); await c.run(\"SET extension_directory = '/opt/duckdb_ext'; INSTALL httpfs; LOAD httpfs;\"); c.closeSync(); })" \
  && chmod -R a+rX /opt/duckdb_ext \
  && node -e "import('./historicalStore.js').then(m => { if (typeof m.createHistoricalStore !== 'function') process.exit(1); })" \
  && node -e "import('./liveVapBackfill.js').then(m => { if (typeof m.createLiveVapBackfiller !== 'function') process.exit(1); })"

WORKDIR /workspace/apps/price-ladder-viewer
USER node
RUN node -e "import('@duckdb/node-api').then(async ({DuckDBInstance}) => { const db = await DuckDBInstance.create(':memory:'); const c = await db.connect(); await c.run(\"SET extension_directory = '/opt/duckdb_ext'; LOAD httpfs;\"); c.closeSync(); })"
EXPOSE 8080
CMD ["node", "server.js"]
