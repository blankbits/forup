import { DATE_PATH_RE, sqlString } from './utils.js';

const TOKEN_REFRESH_BUFFER_MS = 60 * 1000;
const TOKEN_FALLBACK_TTL_MS = 30 * 60 * 1000;
const DEFAULT_GCS_SCOPE = 'https://storage.googleapis.com';
const DEFAULT_LIST_TIMEOUT_MS = 15_000;

/**
 * Create a serialized DuckDB + GCS JSON API client with cached OAuth bearer tokens
 * and automatic `httpfs` `gcs_http` secret rotation.
 *
 * Dependencies (`DuckDBInstance`, `GoogleAuth`) are injected by the caller so this
 * package stays zero-dependency and avoids Node ESM symlink resolution pitfalls
 * when consumed via `"file:../../packages/forup-node-lake"`.
 *
 * @param {{
 *   DuckDBInstance: { create: (path: string) => Promise<any> };
 *   GoogleAuth?: new (opts: { scopes: string[] }) => any;
 *   isRemoteHttp?: boolean;
 *   httpBaseUrl?: string | null;
 *   getBearerToken?: (() => Promise<{ token: string; expiryMs?: number }>) | null;
 *   memoryLimit?: string;
 *   threads?: number;
 *   duckdbHomeDir?: string;
 *   duckdbExtensionDir?: string;
 *   fetchImpl?: typeof globalThis.fetch;
 *   listTimeoutMs?: number;
 * }} options
 */
export function createDuckDbLakeClient({
  DuckDBInstance,
  GoogleAuth,
  isRemoteHttp = false,
  httpBaseUrl = null,
  getBearerToken = null,
  memoryLimit = '512MB',
  threads = 2,
  duckdbHomeDir = '/tmp',
  duckdbExtensionDir = process.env.DUCKDB_EXTENSION_DIR || '/tmp/duckdb_ext',
  fetchImpl = globalThis.fetch,
  listTimeoutMs = DEFAULT_LIST_TIMEOUT_MS,
}) {
  if (!DuckDBInstance || typeof DuckDBInstance.create !== 'function') {
    throw new Error('createDuckDbLakeClient requires DuckDBInstance with a create() method.');
  }

  let auth = null;
  let cachedToken = '';
  let cachedTokenExpiryMs = 0;

  let instancePromise = null;
  let httpfsReady = false;
  let activeSecretToken = '';
  let activeSecretScope = '';
  let queryChain = Promise.resolve();

  function getAuthToken() {
    if (getBearerToken) {
      return (async () => {
        if (cachedToken && Date.now() + TOKEN_REFRESH_BUFFER_MS < cachedTokenExpiryMs) {
          return cachedToken;
        }
        const res = await getBearerToken();
        const token = String(res?.token || '').trim();
        if (!token) {
          throw new Error('Bearer token provider returned an empty token');
        }
        cachedToken = token;
        cachedTokenExpiryMs =
          typeof res?.expiryMs === 'number' && Number.isFinite(res.expiryMs)
            ? res.expiryMs
            : Date.now() + TOKEN_FALLBACK_TTL_MS;
        return cachedToken;
      })();
    }

    return (async () => {
      if (cachedToken && Date.now() + TOKEN_REFRESH_BUFFER_MS < cachedTokenExpiryMs) {
        return cachedToken;
      }
      if (!GoogleAuth) {
        throw new Error('createDuckDbLakeClient requires GoogleAuth when getBearerToken is not provided.');
      }
      if (!auth) {
        auth = new GoogleAuth({
          scopes: ['https://www.googleapis.com/auth/devstorage.read_only'],
        });
      }
      const client = await auth.getClient();
      const tokenRes = await client.getAccessToken();
      const token =
        typeof tokenRes === 'string' ? tokenRes : tokenRes?.token ? String(tokenRes.token) : '';
      if (!token) {
        throw new Error('Failed to acquire Google Cloud access token for historical storage');
      }
      cachedToken = token;
      const credExpiry = client.credentials?.expiry_date;
      cachedTokenExpiryMs =
        typeof credExpiry === 'number' && Number.isFinite(credExpiry)
          ? credExpiry
          : Date.now() + TOKEN_FALLBACK_TTL_MS;
      return cachedToken;
    })();
  }

  function getHttpScope() {
    if (httpBaseUrl) {
      return httpBaseUrl.replace(/\/+$/, '');
    }
    return DEFAULT_GCS_SCOPE;
  }

  /**
   * List hive-partitioned Silver Parquet objects in GCS for a dataset.
   *
   * @param {{ bucket: string; prefix: string } | null} gsInfo
   * @param {string} dataset
   * @returns {Promise<Map<string, string>>}
   */
  async function listGcsDatasetObjects(gsInfo, dataset) {
    /** @type {Map<string, string>} */
    const map = new Map();
    if (!gsInfo) return map;
    const token = await getAuthToken();
    const prefix = gsInfo.prefix
      ? `${gsInfo.prefix}/silver/${dataset}/`
      : `silver/${dataset}/`;

    const MAX_PAGES = 1000;
    const seenTokens = new Set();
    let pageToken = '';
    let pages = 0;
    do {
      if (pages >= MAX_PAGES) {
        throw new Error(`GCS list exceeded maximum pagination limit for ${dataset}`);
      }
      pages++;
      const qs = new URLSearchParams({
        prefix,
        fields: 'items(name,size),nextPageToken',
        maxResults: '1000',
      });
      if (pageToken) qs.set('pageToken', pageToken);
      const url = `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(
        gsInfo.bucket
      )}/o?${qs.toString()}`;
      const fetchOpts = {
        headers: { Authorization: `Bearer ${token}` },
      };
      if (typeof AbortSignal?.timeout === 'function' && listTimeoutMs > 0) {
        fetchOpts.signal = AbortSignal.timeout(listTimeoutMs);
      }
      const resp = await fetchImpl(url, fetchOpts);
      if (!resp.ok) {
        throw new Error(`GCS list failed for ${dataset} (HTTP ${resp.status})`);
      }
      const data = await resp.json();
      const items = Array.isArray(data?.items) ? data.items.slice() : [];
      items.sort((a, b) => String(a?.name || '').localeCompare(String(b?.name || '')));
      for (const item of items) {
        const name = typeof item?.name === 'string' ? item.name : '';
        if (!name.endsWith('.parquet')) continue;
        const match = DATE_PATH_RE.exec(name);
        if (match) {
          const existing = map.get(match[1]);
          if (!existing || name.endsWith('/data.parquet')) {
            map.set(match[1], name);
          }
        }
      }
      const nextToken = typeof data?.nextPageToken === 'string' ? data.nextPageToken : '';
      if (nextToken && seenTokens.has(nextToken)) {
        throw new Error(`GCS list returned repeated pageToken for ${dataset}`);
      }
      if (nextToken) seenTokens.add(nextToken);
      pageToken = nextToken;
    } while (pageToken);

    return map;
  }

  async function ensureDuckDb() {
    if (!instancePromise) {
      instancePromise = DuckDBInstance.create(':memory:').catch((err) => {
        instancePromise = null;
        throw err;
      });
    }
    return instancePromise;
  }

  async function withDuckDb(fn) {
    const prev = queryChain;
    let release;
    queryChain = new Promise((resolve) => {
      release = resolve;
    });
    await prev;

    if (!Number.isInteger(threads) || threads <= 0) {
      release();
      throw new Error(`Invalid DuckDB threads value: ${String(threads)}`);
    }

    let conn = null;
    try {
      const instance = await ensureDuckDb();
      conn = await instance.connect();
      await conn.run(`SET home_directory = ${sqlString(duckdbHomeDir)};`);
      await conn.run(`SET extension_directory = ${sqlString(duckdbExtensionDir)};`);
      await conn.run(`SET memory_limit = ${sqlString(memoryLimit)};`);
      await conn.run(`SET threads = ${threads};`);

      if (isRemoteHttp) {
        if (!httpfsReady) {
          await conn.run('LOAD httpfs;').catch(async () => {
            await conn.run('INSTALL httpfs;');
            await conn.run('LOAD httpfs;');
          });
          httpfsReady = true;
        }
        const scope = getHttpScope();
        const token = await getAuthToken();
        if (token !== activeSecretToken || scope !== activeSecretScope) {
          const headersSql = token
            ? `EXTRA_HTTP_HEADERS MAP {'Authorization': ${sqlString(`Bearer ${token}`)}}, `
            : '';
          await conn.run(
            `CREATE OR REPLACE SECRET gcs_http (TYPE HTTP, ${headersSql}SCOPE ${sqlString(scope)});`
          );
          activeSecretToken = token;
          activeSecretScope = scope;
        }
      }

      return await fn(conn);
    } finally {
      if (conn) {
        try {
          conn.closeSync();
        } catch {
          // ensure queryChain release even if closeSync throws
        }
      }
      release();
    }
  }

  async function close() {
    const prev = queryChain;
    let release;
    queryChain = new Promise((resolve) => {
      release = resolve;
    });
    await prev;
    try {
      if (instancePromise) {
        const instance = await instancePromise;
        if (typeof instance.closeSync === 'function') {
          instance.closeSync();
        } else if (typeof instance.close === 'function') {
          await instance.close();
        }
      }
    } finally {
      instancePromise = null;
      httpfsReady = false;
      activeSecretToken = '';
      activeSecretScope = '';
      release();
    }
  }

  return {
    getAuthToken,
    getHttpScope,
    listGcsDatasetObjects,
    withDuckDb,
    close,
  };
}
