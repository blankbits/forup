import fs from 'node:fs';
import { DATE_PATH_RE, sqlString } from './utils.js';

const TOKEN_REFRESH_BUFFER_MS = 60 * 1000;
const TOKEN_FALLBACK_TTL_MS = 30 * 60 * 1000;
const DEFAULT_GCS_SCOPE = 'https://storage.googleapis.com';
const DEFAULT_LIST_TIMEOUT_MS = 15_000;
const DEFAULT_DUCKDB_TEMP_DIR = '/tmp/duckdb_tmp';

function createAbortError(signal) {
  if (signal?.reason instanceof Error) return signal.reason;
  const err = new Error('Operation aborted');
  err.name = 'AbortError';
  return err;
}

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
 *   duckdbTempDir?: string;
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
  duckdbTempDir = process.env.DUCKDB_TEMP_DIR || DEFAULT_DUCKDB_TEMP_DIR,
  fetchImpl = globalThis.fetch,
  listTimeoutMs = DEFAULT_LIST_TIMEOUT_MS,
}) {
  if (!DuckDBInstance || typeof DuckDBInstance.create !== 'function') {
    throw new Error('createDuckDbLakeClient requires DuckDBInstance with a create() method.');
  }

  let auth = null;
  let cachedToken = '';
  let cachedTokenExpiryMs = 0;
  let tokenGeneration = 0;
  let tokenPromise = null;

  let instancePromise = null;
  let httpfsReady = false;
  let activeSecretToken = '';
  let activeSecretScope = '';
  let closed = false;
  let queryChain = Promise.resolve();

  function invalidateAuthToken() {
    tokenGeneration += 1;
    auth = null;
    cachedToken = '';
    cachedTokenExpiryMs = 0;
    tokenPromise = null;
    activeSecretToken = '';
    activeSecretScope = '';
  }

  function isUnauthorizedError(err) {
    const msg = String(err?.message || err || '');
    return /\b401\b|unauthorized/i.test(msg);
  }

  function getAuthToken() {
    if (cachedToken && Date.now() + TOKEN_REFRESH_BUFFER_MS < cachedTokenExpiryMs) {
      return Promise.resolve(cachedToken);
    }
    if (tokenPromise) {
      return tokenPromise;
    }

    const gen = tokenGeneration;
    const p = (async () => {
      if (getBearerToken) {
        const res = await getBearerToken();
        const token = String(res?.token || '').trim();
        if (!token) {
          throw new Error('Bearer token provider returned an empty token');
        }
        const expiryMs =
          typeof res?.expiryMs === 'number' && Number.isFinite(res.expiryMs)
            ? res.expiryMs
            : Date.now() + TOKEN_FALLBACK_TTL_MS;
        if (gen === tokenGeneration) {
          cachedToken = token;
          cachedTokenExpiryMs = expiryMs;
        }
        return token;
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
      const credExpiry = client.credentials?.expiry_date;
      const expiryMs =
        typeof credExpiry === 'number' && Number.isFinite(credExpiry)
          ? credExpiry
          : Date.now() + TOKEN_FALLBACK_TTL_MS;
      if (gen === tokenGeneration) {
        cachedToken = token;
        cachedTokenExpiryMs = expiryMs;
      }
      return token;
    })();

    const wrapped = p.finally(() => {
      if (tokenPromise === wrapped) {
        tokenPromise = null;
      }
    });
    tokenPromise = wrapped;
    return wrapped;
  }

  function getHttpScope() {
    if (httpBaseUrl) {
      return httpBaseUrl.replace(/\/+$/, '');
    }
    return DEFAULT_GCS_SCOPE;
  }

  async function applyHttpSecret(conn) {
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
    let token = await getAuthToken();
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

      let resp;
      for (let attempt = 0; attempt < 2; attempt++) {
        const fetchOpts = {
          headers: { Authorization: `Bearer ${token}` },
        };
        if (typeof AbortSignal?.timeout === 'function' && listTimeoutMs > 0) {
          fetchOpts.signal = AbortSignal.timeout(listTimeoutMs);
        }
        resp = await fetchImpl(url, fetchOpts);
        if (resp.status === 401 && attempt === 0) {
          invalidateAuthToken();
          token = await getAuthToken();
          continue;
        }
        break;
      }
      if (!resp || !resp.ok) {
        throw new Error(`GCS list failed for ${dataset} (HTTP ${resp ? resp.status : 'unknown'})`);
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
      if (duckdbTempDir) {
        fs.mkdirSync(duckdbTempDir, { recursive: true });
      }
      instancePromise = DuckDBInstance.create(':memory:').catch((err) => {
        instancePromise = null;
        throw err;
      });
    }
    return instancePromise;
  }

  async function withDuckDb(fn, { signal } = {}) {
    if (closed) {
      throw new Error('DuckDB lake client is closed');
    }
    if (signal?.aborted) {
      throw createAbortError(signal);
    }

    const prev = queryChain;
    let release;
    queryChain = new Promise((resolve) => {
      release = resolve;
    });
    await prev;

    if (closed) {
      release();
      throw new Error('DuckDB lake client is closed');
    }
    if (signal?.aborted) {
      release();
      throw createAbortError(signal);
    }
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
      if (duckdbTempDir) {
        await conn.run(`SET temp_directory = ${sqlString(duckdbTempDir)};`);
      }
      await conn.run(`SET memory_limit = ${sqlString(memoryLimit)};`);
      await conn.run(`SET threads = ${threads};`);

      if (isRemoteHttp) {
        await applyHttpSecret(conn);
      }

      if (signal?.aborted) {
        throw createAbortError(signal);
      }

      try {
        return await fn(conn);
      } catch (err) {
        if (isRemoteHttp && isUnauthorizedError(err)) {
          if (signal?.aborted) {
            throw createAbortError(signal);
          }
          invalidateAuthToken();
          await applyHttpSecret(conn);
          if (signal?.aborted) {
            throw createAbortError(signal);
          }
          return await fn(conn);
        }
        throw err;
      }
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
    closed = true;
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
      invalidateAuthToken();
      release();
    }
  }

  return {
    getAuthToken,
    invalidateAuthToken,
    getHttpScope,
    listGcsDatasetObjects,
    withDuckDb,
    close,
  };
}
