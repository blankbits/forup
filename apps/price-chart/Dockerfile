# Multi-stage root-context Dockerfile for apps/price-chart.
# Build from repo root:
#   docker build -f apps/price-chart/Dockerfile -t us-east1-docker.pkg.dev/blankbits/forup/price-chart:<TAG> .

FROM oven/bun:1 AS builder
WORKDIR /workspace

COPY packages/forup-node-lake/package.json packages/forup-node-lake/
COPY packages/forup-node-lake/src packages/forup-node-lake/src
COPY packages/forup-web/src/forup_web/static/theme.css packages/forup-web/src/forup_web/static/theme.css
COPY apps/price-chart/package.json apps/price-chart/bun.lock apps/price-chart/
RUN cd apps/price-chart && bun install --frozen-lockfile

COPY apps/price-chart apps/price-chart
RUN cd apps/price-chart && bun run build

FROM oven/bun:1 AS prod-deps
WORKDIR /workspace
COPY packages/forup-node-lake/package.json packages/forup-node-lake/
COPY packages/forup-node-lake/src packages/forup-node-lake/src
COPY apps/price-chart/package.json apps/price-chart/bun.lock apps/price-chart/
RUN cd apps/price-chart && bun install --frozen-lockfile --production

FROM node:22-slim
ENV NODE_ENV=production PORT=8080 DUCKDB_EXTENSION_DIR=/opt/duckdb_ext
WORKDIR /workspace

COPY packages/forup-node-lake/package.json packages/forup-node-lake/
COPY packages/forup-node-lake/src packages/forup-node-lake/src
COPY --from=builder /workspace/apps/price-chart/package.json /workspace/apps/price-chart/bun.lock apps/price-chart/
COPY --from=prod-deps /workspace/apps/price-chart/node_modules apps/price-chart/node_modules
COPY --from=builder /workspace/apps/price-chart/dist apps/price-chart/dist
COPY --from=builder \
  /workspace/apps/price-chart/server.js \
  /workspace/apps/price-chart/historicalStore.js \
  /workspace/apps/price-chart/splitResolution.js \
  /workspace/apps/price-chart/barScaling.js \
  /workspace/apps/price-chart/massiveClient.js \
  apps/price-chart/

# Verify @duckdb/node-api native addon, pre-install httpfs into read-only dir, and check ESM resolution.
RUN mkdir -p /opt/duckdb_ext \
  && cd apps/price-chart \
  && node -e "import('@duckdb/node-api').then(async ({DuckDBInstance}) => { const db = await DuckDBInstance.create(':memory:'); const c = await db.connect(); await c.run(\"SET extension_directory = '/opt/duckdb_ext'; INSTALL httpfs; LOAD httpfs;\"); c.closeSync(); })" \
  && chmod -R a+rX /opt/duckdb_ext \
  && node -e "import('./historicalStore.js').then(m => { if (typeof m.createHistoricalStore !== 'function') process.exit(1); })"

WORKDIR /workspace/apps/price-chart
USER node
RUN node -e "import('@duckdb/node-api').then(async ({DuckDBInstance}) => { const db = await DuckDBInstance.create(':memory:'); const c = await db.connect(); await c.run(\"SET extension_directory = '/opt/duckdb_ext'; LOAD httpfs;\"); c.closeSync(); })"
EXPOSE 8080
CMD ["node", "server.js"]
