import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, it } from 'node:test';
import {
  DATE_PATH_RE,
  DEFAULT_LAKE_URI,
  FORBIDDEN_ROOT_SUFFIXES,
  NS_PER_MS,
  createDuckDbLakeClient,
  encodeObjectPath,
  nsToMs,
  parseGsUri,
  parseYearMonthDay,
  resolveLakeDomainUri,
  scanLocalParquetDates,
  sqlString,
  sqlStringList,
  toBigIntOrNull,
  toNum,
} from '../src/index.js';

const ORIGINAL_FORUP_STORAGE_URI = process.env.FORUP_STORAGE_URI;

afterEach(() => {
  if (ORIGINAL_FORUP_STORAGE_URI === undefined) {
    delete process.env.FORUP_STORAGE_URI;
  } else {
    process.env.FORUP_STORAGE_URI = ORIGINAL_FORUP_STORAGE_URI;
  }
});

describe('forup-node-lake utils', () => {
  it('exposes expected constants', () => {
    assert.equal(DEFAULT_LAKE_URI, './data');
    assert.equal(NS_PER_MS, 1_000_000n);
    assert.deepEqual(FORBIDDEN_ROOT_SUFFIXES, [
      '/massive',
      '/refdata',
      '/derived',
      '/signals',
      '/experiments',
    ]);
    assert.ok(DATE_PATH_RE.test('massive/silver/ds/year=2024/month=01/date=2024-01-02/part-000.parquet'));
  });

  it('resolveLakeDomainUri resolves override, env root, and fallback', () => {
    delete process.env.FORUP_STORAGE_URI;
    assert.equal(
      resolveLakeDomainUri('massive', 'gs://override-bucket/custom///', './fallback'),
      'gs://override-bucket/custom'
    );
    assert.equal(resolveLakeDomainUri('massive', '', './fallback'), './fallback');

    process.env.FORUP_STORAGE_URI = 'gs://example-lake///';
    assert.equal(resolveLakeDomainUri('massive', '', './fallback'), 'gs://example-lake/massive');
    assert.equal(resolveLakeDomainUri('refdata', undefined, './fallback'), 'gs://example-lake/refdata');

    process.env.FORUP_STORAGE_URI = '/tmp/local-lake/';
    assert.equal(resolveLakeDomainUri('derived', '', './fallback'), '/tmp/local-lake/derived');
  });

  it('resolveLakeDomainUri rejects all 5 forbidden domain suffixes', () => {
    for (const suffix of ['/massive', '/refdata', '/derived', '/signals', '/experiments']) {
      process.env.FORUP_STORAGE_URI = `gs://example-lake${suffix}`;
      assert.throws(
        () => resolveLakeDomainUri('massive', '', './fallback'),
        /FORUP_STORAGE_URI must point to the lake root/
      );
    }
  });

  it('escapes SQL strings and lists', () => {
    assert.equal(sqlString("O'Reilly"), "'O''Reilly'");
    assert.equal(sqlStringList(['a', "b'c"]), "['a', 'b''c']");
  });

  it('encodes object paths per segment', () => {
    assert.equal(encodeObjectPath('silver/date=2024-01-02/part 0.parquet'), 'silver/date%3D2024-01-02/part%200.parquet');
  });

  it('parses gs:// URIs', () => {
    assert.deepEqual(parseGsUri('gs://my-bucket/prefix/sub/'), {
      bucket: 'my-bucket',
      prefix: 'prefix/sub',
    });
    assert.deepEqual(parseGsUri('gs://my-bucket'), { bucket: 'my-bucket', prefix: '' });
    assert.equal(parseGsUri('/local/path'), null);
  });

  it('converts numbers, bigints, timestamps, and dates', () => {
    assert.equal(toBigIntOrNull(123n), 123n);
    assert.equal(toBigIntOrNull(42.9), 42n);
    assert.equal(toBigIntOrNull('9001'), 9001n);
    assert.equal(toBigIntOrNull('bad'), null);
    assert.equal(toBigIntOrNull(Number.NaN), null);
    assert.equal(toNum('12.5', 0), 12.5);
    assert.equal(toNum(null, 7), 7);
    assert.equal(toNum(Number.POSITIVE_INFINITY, 3), 3);
    assert.equal(nsToMs(1_700_000_000_123_456_789n), 1_700_000_000_123);
    assert.deepEqual(parseYearMonthDay('2024-06-14'), { year: '2024', month: '06' });
  });

  it('scans local hive-partitioned parquet dates', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'forup-node-lake-test-'));
    try {
      const p1 = path.join(tmp, 'year=2024', 'month=01', 'date=2024-01-02', 'part-000.parquet');
      const p2 = path.join(tmp, 'year=2024', 'month=01', 'date=2024-01-03', 'data.parquet');
      const pIgnored = path.join(tmp, 'notes.txt');
      fs.mkdirSync(path.dirname(p1), { recursive: true });
      fs.mkdirSync(path.dirname(p2), { recursive: true });
      fs.writeFileSync(p1, 'x');
      fs.writeFileSync(p2, 'x');
      fs.writeFileSync(pIgnored, 'x');

      const map = scanLocalParquetDates(tmp);
      assert.equal(map.size, 2);
      assert.equal(map.get('2024-01-02'), p1);
      assert.equal(map.get('2024-01-03'), p2);
      assert.equal(scanLocalParquetDates(path.join(tmp, 'missing')).size, 0);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

describe('createDuckDbLakeClient', () => {
  function makeMockDuckDb() {
    const sqlLog = [];
    let closedConnections = 0;
    let closedInstances = 0;
    let createdCount = 0;
    const DuckDBInstance = {
      async create() {
        createdCount += 1;
        return {
          async connect() {
            return {
              async run(sql) {
                sqlLog.push(sql);
              },
              closeSync() {
                closedConnections += 1;
              },
            };
          },
          closeSync() {
            closedInstances += 1;
          },
        };
      },
    };
    return {
      DuckDBInstance,
      sqlLog,
      getStats: () => ({ createdCount, closedConnections, closedInstances }),
    };
  }

  it('caches bearer tokens and refreshes after expiry buffer', async () => {
    const mockDb = makeMockDuckDb();
    let tokenCalls = 0;
    let expiryMs = Date.now() + 10 * 60 * 1000;
    const client = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      isRemoteHttp: true,
      getBearerToken: async () => {
        tokenCalls += 1;
        return { token: `tok-${tokenCalls}`, expiryMs };
      },
    });

    assert.equal(await client.getAuthToken(), 'tok-1');
    assert.equal(await client.getAuthToken(), 'tok-1');
    assert.equal(tokenCalls, 1);

    // Trigger refresh when within the 60s buffer
    expiryMs = Date.now() + 10_000;
    const clientExpiring = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      getBearerToken: async () => {
        tokenCalls += 1;
        return { token: `tok-${tokenCalls}`, expiryMs };
      },
    });
    assert.equal(await clientExpiring.getAuthToken(), 'tok-2');
    assert.equal(await clientExpiring.getAuthToken(), 'tok-3');
  });

  it('supports GoogleAuth fallback token acquisition', async () => {
    const mockDb = makeMockDuckDb();
    let scopesSeen = null;
    class MockGoogleAuth {
      constructor(opts) {
        scopesSeen = opts.scopes;
      }
      async getClient() {
        return {
          credentials: { expiry_date: Date.now() + 600_000 },
          async getAccessToken() {
            return { token: 'ga-token' };
          },
        };
      }
    }
    const client = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      GoogleAuth: MockGoogleAuth,
    });
    assert.equal(await client.getAuthToken(), 'ga-token');
    assert.deepEqual(scopesSeen, ['https://www.googleapis.com/auth/devstorage.read_only']);
  });

  it('re-initializes GoogleAuth after invalidateAuthToken (NL-1)', async () => {
    const mockDb = makeMockDuckDb();
    let ctorCalls = 0;
    class MockGoogleAuth {
      constructor() {
        ctorCalls += 1;
      }
      async getClient() {
        return {
          credentials: { expiry_date: Date.now() + 600_000 },
          async getAccessToken() {
            return { token: `tok-${ctorCalls}` };
          },
        };
      }
    }
    const client = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      GoogleAuth: MockGoogleAuth,
    });
    assert.equal(await client.getAuthToken(), 'tok-1');
    assert.equal(ctorCalls, 1);
    client.invalidateAuthToken();
    assert.equal(await client.getAuthToken(), 'tok-2');
    assert.equal(ctorCalls, 2);
  });

  it('paginates listGcsDatasetObjects with Bearer auth', async () => {
    const mockDb = makeMockDuckDb();
    const seenUrls = [];
    const seenAuth = [];
    const pages = [
      {
        items: [
          { name: 'massive/silver/us_stocks_sip/day_aggs_v1/year=2024/month=01/date=2024-01-02/part-000.parquet' },
          { name: 'massive/silver/us_stocks_sip/day_aggs_v1/README.md' },
        ],
        nextPageToken: 'page-2',
      },
      {
        items: [
          { name: 'massive/silver/us_stocks_sip/day_aggs_v1/year=2024/month=01/date=2024-01-03/part-000.parquet' },
        ],
      },
    ];
    let pageIdx = 0;
    const client = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      getBearerToken: async () => ({ token: 'list-tok', expiryMs: Date.now() + 600_000 }),
      fetchImpl: async (url, opts) => {
        seenUrls.push(url);
        seenAuth.push(opts.headers.Authorization);
        return {
          ok: true,
          async json() {
            return pages[pageIdx++];
          },
        };
      },
    });

    const result = await client.listGcsDatasetObjects(
      { bucket: 'test-bucket', prefix: 'massive' },
      'us_stocks_sip/day_aggs_v1'
    );
    assert.equal(result.size, 2);
    assert.equal(
      result.get('2024-01-02'),
      'massive/silver/us_stocks_sip/day_aggs_v1/year=2024/month=01/date=2024-01-02/part-000.parquet'
    );
    assert.equal(
      result.get('2024-01-03'),
      'massive/silver/us_stocks_sip/day_aggs_v1/year=2024/month=01/date=2024-01-03/part-000.parquet'
    );
    assert.equal(seenUrls.length, 2);
    assert.ok(seenUrls[1].includes('pageToken=page-2'));
    assert.deepEqual(seenAuth, ['Bearer list-tok', 'Bearer list-tok']);
  });

  it('serializes withDuckDb, continues after errors, and rotates gcs_http secret only on change', async () => {
    const mockDb = makeMockDuckDb();
    let tok = 'alpha';
    const client = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      isRemoteHttp: true,
      httpBaseUrl: 'http://127.0.0.1:9999///',
      memoryLimit: '384MB',
      threads: 4,
      getBearerToken: async () => ({ token: tok, expiryMs: Date.now() - 1000 }),
    });

    assert.equal(client.getHttpScope(), 'http://127.0.0.1:9999');

    const order = [];
    const p1 = client.withDuckDb(async () => {
      order.push('start-1');
      await new Promise((r) => setTimeout(r, 25));
      order.push('end-1');
      throw new Error('boom');
    });
    const p2 = client.withDuckDb(async () => {
      order.push('start-2');
      order.push('end-2');
      return 'ok-2';
    });
    const p3 = client.withDuckDb(async () => {
      order.push('start-3');
      return 'ok-3';
    });

    await assert.rejects(p1, /boom/);
    assert.equal(await p2, 'ok-2');

    tok = 'beta';
    assert.equal(await p3, 'ok-3');

    assert.deepEqual(order, ['start-1', 'end-1', 'start-2', 'end-2', 'start-3']);

    const secretStatements = mockDb.sqlLog.filter((s) => s.startsWith('CREATE OR REPLACE SECRET gcs_http'));
    assert.equal(secretStatements.length, 2);
    assert.ok(secretStatements[0].includes('Bearer alpha'));
    assert.ok(secretStatements[0].includes("SCOPE 'http://127.0.0.1:9999'"));
    assert.ok(secretStatements[1].includes('Bearer beta'));

    assert.equal(mockDb.sqlLog.filter((s) => s === 'LOAD httpfs;').length, 1);

    await client.close();
    await client.close();
    assert.deepEqual(mockDb.getStats(), {
      createdCount: 1,
      closedConnections: 3,
      closedInstances: 1,
    });
  });

  it('dedupes concurrent token fetches and retries once on HTTP 401', async () => {
    const mockDb = makeMockDuckDb();
    let tokCalls = 0;
    const client = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      isRemoteHttp: true,
      getBearerToken: async () => {
        tokCalls += 1;
        await new Promise((r) => setTimeout(r, 10));
        return { token: `tok-${tokCalls}`, expiryMs: Date.now() + 600_000 };
      },
      fetchImpl: async () => {
        if (tokCalls === 1) {
          return { ok: false, status: 401, async json() { return {}; } };
        }
        return {
          ok: true,
          status: 200,
          async json() {
            return { items: [] };
          },
        };
      },
    });

    const [t1, t2] = await Promise.all([client.getAuthToken(), client.getAuthToken()]);
    assert.equal(t1, 'tok-1');
    assert.equal(t2, 'tok-1');
    assert.equal(tokCalls, 1);

    await client.listGcsDatasetObjects({ bucket: 'b', prefix: 'p' }, 'd');
    assert.equal(tokCalls, 2);

    let dbAttempts = 0;
    const res = await client.withDuckDb(async () => {
      dbAttempts += 1;
      if (dbAttempts === 1) {
        throw new Error('HTTP Error: HTTP GET error on url (HTTP 401)');
      }
      return 'retried-ok';
    });
    assert.equal(res, 'retried-ok');
    assert.equal(dbAttempts, 2);
    assert.equal(tokCalls, 3);
  });

  it('prevents invalidated in-flight token fetch from overwriting fresh token', async () => {
    const mockDb = makeMockDuckDb();
    /** @type {Array<(v: { token: string; expiryMs: number }) => void>} */
    const resolvers = [];
    const client = createDuckDbLakeClient({
      DuckDBInstance: mockDb.DuckDBInstance,
      getBearerToken: () =>
        new Promise((resolve) => {
          resolvers.push(resolve);
        }),
    });

    const p1 = client.getAuthToken();
    client.invalidateAuthToken();
    const p2 = client.getAuthToken();
    resolvers[1]({ token: 'fresh-tok', expiryMs: Date.now() + 600_000 });
    assert.equal(await p2, 'fresh-tok');
    resolvers[0]({ token: 'stale-tok', expiryMs: Date.now() + 600_000 });
    assert.equal(await p1, 'stale-tok');
    assert.equal(await client.getAuthToken(), 'fresh-tok');
  });

  it('sets temp_directory, honors AbortSignal, and rejects post-close calls', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'fnl-tmp-'));
    const tempDir = path.join(tmpDir, 'duckdb_spill');
    try {
      const mockDb = makeMockDuckDb();
      const client = createDuckDbLakeClient({
        DuckDBInstance: mockDb.DuckDBInstance,
        duckdbTempDir: tempDir,
      });

      await client.withDuckDb(async () => 'ok');
      assert.ok(fs.existsSync(tempDir));
      assert.ok(mockDb.sqlLog.some((q) => q.includes(`SET temp_directory = '${tempDir}';`)));

      const ac = new AbortController();
      ac.abort(new Error('client gone'));
      let ran = false;
      await assert.rejects(
        () =>
          client.withDuckDb(
            async () => {
              ran = true;
            },
            { signal: ac.signal }
          ),
        /client gone/
      );
      assert.equal(ran, false);

      await client.close();
      await assert.rejects(() => client.withDuckDb(async () => 'nope'), /closed/i);

      // Remote 401 must not trigger token refresh/retry if caller aborted.
      let tokenCalls = 0;
      let attempts = 0;
      const remoteClient = createDuckDbLakeClient({
        DuckDBInstance: mockDb.DuckDBInstance,
        isRemoteHttp: true,
        getBearerToken: async () => {
          tokenCalls += 1;
          return { token: `tok-${tokenCalls}`, expiryMs: Date.now() + 60_000 };
        },
      });
      const ac2 = new AbortController();
      await assert.rejects(
        () =>
          remoteClient.withDuckDb(
            async () => {
              attempts += 1;
              ac2.abort(new Error('gone mid-query'));
              throw new Error('HTTP 401 Unauthorized');
            },
            { signal: ac2.signal }
          ),
        /gone mid-query/
      );
      assert.equal(attempts, 1);
      assert.equal(tokenCalls, 1);
      await remoteClient.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
