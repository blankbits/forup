# `forup-node-lake`

Zero-dependency shared ESM package for Node.js market data viewers (`apps/price-chart` and `apps/price-ladder-viewer`).

## Design

Consuming apps depend on `"forup-node-lake": "file:../../packages/forup-node-lake"`.
Because Node ESM resolves bare package specifiers from the symlink target's realpath (`packages/forup-node-lake/`), this package deliberately has **zero external npm dependencies** and uses only Node built-ins (`node:fs`, `node:path`).

Callers inject `{ DuckDBInstance, GoogleAuth }` into `createDuckDbLakeClient(...)` so native `@duckdb/node-api` binaries and `google-auth-library` always resolve from the app's own `node_modules/`.

## Exports

- **Lake URI & SQL/type helpers (`src/utils.js`)**: `DEFAULT_LAKE_URI`, `NS_PER_MS`, `DATE_PATH_RE`, `FORBIDDEN_ROOT_SUFFIXES`, `resolveLakeDomainUri`, `sqlString`, `sqlStringList`, `encodeObjectPath`, `parseGsUri`, `toBigIntOrNull`, `toNum`, `nsToMs`, `parseYearMonthDay`, `scanLocalParquetDates`.
- **DuckDB + GCS client (`src/duckdbClient.js`)**: `createDuckDbLakeClient` providing `getAuthToken()`, `getHttpScope()`, `listGcsDatasetObjects(gsInfo, dataset)`, `withDuckDb(fn)`, and `close()`.

## Testing

```bash
node --test test/*.test.js
```
