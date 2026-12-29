import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { describe, it } from 'node:test';
import {
  MIME_TYPES,
  createUpstreamHubFactory,
  hashKey,
  installGracefulShutdown,
  normalizeTopicKey,
  parseRequestUrl,
  parseTopicList,
  sendJson,
  serveStaticFile,
} from '../src/httpServer.js';
import {
  DEFAULT_TIME_ZONE,
  TIME_ZONE_OPTIONS,
  classifyConnectionError,
  computeReconnectDelayMs,
  formatAlertTime,
  formatCompactNumber,
  getNyDateString,
  isValidTimeZone,
  shouldPauseForIdle,
} from '../src/browser.js';
import { formatLakeObjectUri, resolveEnvDuckDbOptions } from '../src/index.js';

function makeMockRes(method = 'GET') {
  let status = null;
  let headers = {};
  let body = '';
  return {
    req: { method },
    writeHead(s, h = {}) {
      status = s;
      headers = h;
    },
    end(chunk) {
      if (chunk !== undefined) body += Buffer.isBuffer(chunk) ? chunk.toString('utf8') : String(chunk);
    },
    getStatus: () => status,
    getHeaders: () => headers,
    getBody: () => body,
  };
}

describe('forup-node-lake/server', () => {
  it('provides MIME types and topic helpers', () => {
    assert.equal(MIME_TYPES['.svg'], 'image/svg+xml');
    assert.equal(hashKey('abc').length, 16);
    assert.deepEqual(parseTopicList('T.SPY, AM.QQQ , '), ['T.SPY', 'AM.QQQ']);
    assert.equal(normalizeTopicKey('am.spy'), 'AM.SPY');
  });

  it('sendJson sets nosniff and no-store and omits body on HEAD', () => {
    const res = makeMockRes('GET');
    sendJson(res, 201, { ok: true });
    assert.equal(res.getStatus(), 201);
    assert.equal(res.getHeaders()['X-Content-Type-Options'], 'nosniff');
    assert.equal(res.getHeaders()['Cache-Control'], 'no-store');
    assert.deepEqual(JSON.parse(res.getBody()), { ok: true });

    const headRes = makeMockRes('HEAD');
    sendJson(headRes, 200, { ok: true });
    assert.equal(headRes.getStatus(), 200);
    assert.equal(headRes.getBody(), '');
  });

  it('serveStaticFile enforces 405, blocks traversal & null bytes, and handles HEAD', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'forup-static-'));
    const dist = path.join(tmp, 'dist');
    const sibling = path.join(tmp, 'dist-secret');
    fs.mkdirSync(dist);
    fs.mkdirSync(sibling);
    fs.writeFileSync(path.join(dist, 'index.html'), '<h1>ok</h1>');
    fs.writeFileSync(path.join(sibling, 'secret.txt'), 'nope');
    try {
      const postRes = makeMockRes('POST');
      await serveStaticFile({ method: 'POST', url: '/' }, postRes, dist);
      assert.equal(postRes.getStatus(), 405);
      assert.equal(postRes.getHeaders().Allow, 'GET, HEAD');

      const nullRes = makeMockRes('GET');
      await serveStaticFile({ method: 'GET', url: '/index.html%00.js' }, nullRes, dist);
      assert.equal(nullRes.getStatus(), 400);

      const travRes = makeMockRes('GET');
      await serveStaticFile({ method: 'GET', url: '/%2e%2e%2fdist-secret%2fsecret.txt' }, travRes, dist);
      assert.equal(travRes.getStatus(), 403);

      const getRes = makeMockRes('GET');
      await serveStaticFile({ method: 'GET', url: '/' }, getRes, dist);
      assert.equal(getRes.getStatus(), 200);
      assert.equal(getRes.getHeaders()['X-Content-Type-Options'], 'nosniff');
      assert.equal(getRes.getBody(), '<h1>ok</h1>');

      const headRes = makeMockRes('HEAD');
      await serveStaticFile({ method: 'HEAD', url: '/' }, headRes, dist);
      assert.equal(headRes.getStatus(), 200);
      assert.equal(headRes.getBody(), '');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

describe('forup-node-lake/browser', () => {
  it('provides timezone, formatting, and idle helpers', () => {
    assert.equal(DEFAULT_TIME_ZONE, 'America/New_York');
    assert.ok(TIME_ZONE_OPTIONS.length >= 4);
    assert.equal(isValidTimeZone('America/New_York'), true);
    assert.equal(isValidTimeZone('Mars/Olympus'), false);
    assert.equal(getNyDateString(Date.UTC(2024, 5, 14, 15, 0)), '2024-06-14');
    assert.equal(formatCompactNumber(1500), '1.50K');
    assert.equal(formatCompactNumber(2_500_000), '2.50M');
    assert.equal(
      shouldPauseForIdle({ isHidden: true, hiddenSinceMs: 0, lastActivityMs: 0, nowMs: 31_000 }),
      'hidden'
    );
    assert.equal(
      shouldPauseForIdle({ isHidden: false, hiddenSinceMs: null, lastActivityMs: 0, nowMs: 11 * 60_000 }),
      'inactive'
    );
    assert.equal(
      shouldPauseForIdle({ isHidden: false, hiddenSinceMs: null, lastActivityMs: 0, nowMs: 1000 }),
      null
    );
  });

  it('provides connection alert formatting, classification, and reconnect backoff', () => {
    const formatted = formatAlertTime(Date.UTC(2024, 0, 2, 14, 42, 18), 'America/New_York');
    assert.equal(formatted, '09:42:18 EST');

    assert.deepEqual(
      classifyConnectionError({ source: 'MASSIVE', status: 429, message: 'Error: Rate limit exceeded' }),
      { source: 'MASSIVE', severity: 'warn', message: 'Rate limit exceeded' }
    );
    assert.deepEqual(
      classifyConnectionError({ source: 'GCP', message: 'NetworkError: GCS bucket unreachable' }),
      { source: 'GCP', severity: 'error', message: 'GCS bucket unreachable' }
    );
    assert.deepEqual(
      classifyConnectionError({ source: 'GCP', message: 'Massive API returned 503' }),
      { source: 'MASSIVE', severity: 'error', message: 'Massive API returned 503' }
    );

    assert.equal(computeReconnectDelayMs(0), 1000);
    assert.equal(computeReconnectDelayMs(1), 1800);
    assert.equal(computeReconnectDelayMs(10), 15_000);
  });
});

describe('forup-node-lake extra helpers', () => {
  it('resolveEnvDuckDbOptions and formatLakeObjectUri', () => {
    const prevMem = process.env.FORUP_DUCKDB_MEMORY_LIMIT;
    const prevThr = process.env.FORUP_DUCKDB_THREADS;
    process.env.FORUP_DUCKDB_MEMORY_LIMIT = '512MB';
    process.env.FORUP_DUCKDB_THREADS = '4';
    try {
      assert.deepEqual(resolveEnvDuckDbOptions('256MB', 2), { memoryLimit: '512MB', threads: 4 });
    } finally {
      if (prevMem === undefined) delete process.env.FORUP_DUCKDB_MEMORY_LIMIT;
      else process.env.FORUP_DUCKDB_MEMORY_LIMIT = prevMem;
      if (prevThr === undefined) delete process.env.FORUP_DUCKDB_THREADS;
      else process.env.FORUP_DUCKDB_THREADS = prevThr;
    }

    assert.equal(
      formatLakeObjectUri({ bucket: 'bkt', prefix: 'massive' }, 'massive/silver/a=1/f.parquet', '', null),
      'https://storage.googleapis.com/bkt/massive/silver/a%3D1/f.parquet'
    );
    assert.equal(
      formatLakeObjectUri(null, '/root/silver/a=1/f.parquet', '/root', 'http://127.0.0.1:9999/'),
      'http://127.0.0.1:9999/silver/a%3D1/f.parquet'
    );
  });

  it('preserves GCP source on 429, converts NY wall clock, handles malformed URI & DuckDB errors', async () => {
    const { nyWallClockToUtcMs } = await import('../src/browser.js');
    const { createDuckDbLakeClient } = await import('../src/duckdbClient.js');

    assert.deepEqual(
      classifyConnectionError({ source: 'GCP', status: 429, message: 'HTTP 429 Too Many Requests' }),
      { source: 'GCP', severity: 'warn', message: 'HTTP 429 Too Many Requests' }
    );

    // 2024-01-15 09:30:00 ET (EST = UTC-5) -> 14:30:00Z
    assert.equal(nyWallClockToUtcMs('2024-01-15', 9, 30, 0), Date.UTC(2024, 0, 15, 14, 30, 0));
    // 2024-07-15 09:30:00 ET (EDT = UTC-4) -> 13:30:00Z
    assert.equal(nyWallClockToUtcMs('2024-07-15', 9, 30, 0), Date.UTC(2024, 6, 15, 13, 30, 0));

    // Malformed percent-encoding returns 400 instead of throwing URIError.
    let statusCode = 0;
    let body = '';
    const fakeRes = {
      writeHead(code) {
        statusCode = code;
      },
      end(chunk) {
        body = String(chunk || '');
      },
    };
    await serveStaticFile({ method: 'GET', url: '/%ZZ' }, fakeRes, '/tmp');
    assert.equal(statusCode, 400);
    assert.equal(body, 'Bad Request');

    // ensureDuckDb clears rejected promise; closeSync throw does not deadlock queryChain.
    let createCalls = 0;
    let throwOnClose = true;
    const fakeDb = {
      async connect() {
        return {
          async run() {},
          closeSync() {
            if (throwOnClose) {
              throwOnClose = false;
              throw new Error('close boom');
            }
          },
        };
      },
      closeSync() {},
    };
    const fakeDuckDb = {
      async create() {
        createCalls += 1;
        if (createCalls === 1) throw new Error('transient init failure');
        return fakeDb;
      },
    };
    const client = createDuckDbLakeClient({
      DuckDBInstance: fakeDuckDb,
      isRemoteHttp: false,
      getHttpScope: () => '',
      getAuthToken: async () => null,
    });
    await assert.rejects(() => client.withDuckDb(async () => 1), /transient init failure/);
    const r1 = await client.withDuckDb(async () => 'first-ok');
    const r2 = await client.withDuckDb(async () => 'second-ok');
    assert.equal(r1, 'first-ok');
    assert.equal(r2, 'second-ok');
    assert.equal(createCalls, 2);
  });

  it('parseRequestUrl and UpstreamHub handle auth_failed, reconnectTimer cleanup, and maxTopicsPerClient', () => {
    const parsed = parseRequestUrl({
      headers: { host: 'example.test:8080' },
      url: '/api/bars?symbol=SPY',
    });
    assert.equal(parsed.origin, 'http://example.test:8080');
    assert.equal(parsed.pathname, '/api/bars');
    assert.equal(parsed.searchParams.get('symbol'), 'SPY');

    const createdSockets = [];
    class FakeWebSocket {
      static OPEN = 1;
      constructor(url) {
        this.url = url;
        this.readyState = 1;
        this.handlers = new Map();
        this.sent = [];
        this.closed = false;
        createdSockets.push(this);
      }
      on(ev, fn) {
        this.handlers.set(ev, fn);
      }
      emit(ev, ...args) {
        const fn = this.handlers.get(ev);
        if (fn) fn(...args);
      }
      send(data) {
        this.sent.push(JSON.parse(data));
      }
      close() {
        this.closed = true;
      }
    }

    const factory = createUpstreamHubFactory({
      WebSocket: FakeWebSocket,
      idleCloseMs: 60_000,
      authTimeoutMs: 60_000,
      maxTopicsPerClient: 2,
      getEventTopicKeys: (msg) => (msg.sym ? [`T.${msg.sym}`] : []),
    });

    const clientMessages = [];
    const client = {
      readyState: 1,
      send(raw) {
        clientMessages.push(JSON.parse(raw));
      },
    };
    const hub = factory.getOrCreateHub('wss://upstream.test', 'key-1');
    hub.addClient(client);
    assert.equal(createdSockets.length, 1);
    const up = createdSockets[0];
    up.emit('open');
    up.emit('message', JSON.stringify([{ ev: 'status', status: 'auth_success' }]));
    hub.subscribe(client, 'T.AAPL,T.MSFT,T.NVDA');
    assert.equal(hub.clientTopics.get(client).size, 2);
    assert.deepEqual(Array.from(hub.clientTopics.get(client)), ['T.AAPL', 'T.MSFT']);

    // auth_failed marks hub non-retriable and clears any pending reconnect timer.
    hub.reconnectTimer = setTimeout(() => {}, 60_000);
    up.emit('message', JSON.stringify([{ ev: 'status', status: 'auth_failed' }]));
    assert.equal(hub.authFailed, true);
    assert.equal(hub.reconnectTimer, null);

    // Closing upstream after auth_failed must NOT schedule a reconnect timer.
    up.emit('close');
    assert.equal(hub.reconnectTimer, null);

    // Subsequent client receives auth_failed immediately without creating a new upstream socket.
    const client2Messages = [];
    hub.addClient({
      readyState: 1,
      send(raw) {
        client2Messages.push(JSON.parse(raw));
      },
    });
    assert.equal(createdSockets.length, 1);
    assert.equal(client2Messages[0][0].status, 'auth_failed');

    factory.destroyAllHubs();
  });

  it('rejects traversal in formatLakeObjectUri, exposes getIsoMondayDate, treats authTimeout as retryable, and enforces WS Origin', async () => {
    const { EventEmitter } = await import('node:events');
    const { getIsoMondayDate } = await import('../src/browser.js');
    const { attachRelayWebSocketServer } = await import('../src/httpServer.js');

    assert.equal(getIsoMondayDate('2024-06-14'), '2024-06-10'); // Friday -> Monday
    assert.equal(getIsoMondayDate('2024-06-16'), '2024-06-10'); // Sunday -> Monday
    assert.equal(getIsoMondayDate('2024-06-10'), '2024-06-10'); // Monday -> Monday

    assert.throws(
      () => formatLakeObjectUri(null, '/root/../secret/data.parquet', '/root', 'http://127.0.0.1:9999/'),
      /escapes/i
    );

    // authTimeout must NOT set permanent hub.authFailed = true
    class TimeoutSocket {
      static OPEN = 1;
      constructor() {
        this.readyState = 1;
        this.handlers = new Map();
      }
      on(ev, fn) {
        this.handlers.set(ev, fn);
      }
      emit(ev, ...args) {
        const fn = this.handlers.get(ev);
        if (fn) fn(...args);
      }
      send() {}
      close() {}
    }
    const factory = createUpstreamHubFactory({
      WebSocket: TimeoutSocket,
      idleCloseMs: 60_000,
      authTimeoutMs: 25,
      getEventTopicKeys: () => [],
    });
    const received = [];
    const hub = factory.getOrCreateHub('wss://upstream.test', 'key-timeout');
    hub.addClient({
      readyState: 1,
      send(raw) {
        received.push(JSON.parse(raw));
      },
    });
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(hub.authFailed, false);
    assert.equal(received[0]?.[0]?.status, 'error');
    factory.destroyAllHubs();

    // attachRelayWebSocketServer rejects mismatched Origin with 403
    const server = new EventEmitter();
    const wss = { handleUpgrade() { throw new Error('should not upgrade'); }, emit() {} };
    attachRelayWebSocketServer({
      server,
      wss,
      WebSocket: TimeoutSocket,
      resolveUpstreamUrl: () => 'wss://socket.massive.com/stocks',
      getOrCreateHub: () => { throw new Error('should not connect'); },
      serverApiKey: 'test',
      authTimeoutMs: 1000,
    });
    const writes = [];
    let destroyed = false;
    const socket = {
      write(chunk) {
        writes.push(chunk);
      },
      destroy() {
        destroyed = true;
      },
    };
    server.emit(
      'upgrade',
      { url: '/ws/feed', headers: { host: 'localhost:8080', origin: 'https://evil.example' } },
      socket,
      Buffer.alloc(0)
    );
    assert.equal(destroyed, true);
    assert.match(writes.join(''), /^HTTP\/1\.1 403 /);
  });

  it('normalizes internal .. in formatLakeObjectUri, enforces maxHubs, and resets reconnectAttempts on auth_success', async () => {
    const { formatLakeObjectUri } = await import('../src/utils.js');
    assert.throws(
      () => formatLakeObjectUri(null, 'a/../../etc/passwd', '/tmp/lake', 'http://localhost:8080'),
      /escapes local storage base/
    );
    assert.equal(
      formatLakeObjectUri(null, 'silver/a/../b/data.parquet', '/tmp/lake', 'http://localhost:8080'),
      'http://localhost:8080/silver/b/data.parquet'
    );

    const { EventEmitter } = await import('node:events');
    class FakeWs extends EventEmitter {
      constructor() {
        super();
        this.readyState = 1;
        this.sent = [];
      }
      send(msg) {
        this.sent.push(JSON.parse(msg));
      }
      close() {
        this.readyState = 3;
        this.emit('close');
      }
    }
    const created = [];
    class StubUpstream extends FakeWs {
      constructor(url) {
        super();
        this.url = url;
        created.push(this);
      }
    }
    const factory = createUpstreamHubFactory({
      WebSocket: StubUpstream,
      maxHubs: 1,
      idleCloseMs: 60_000,
      authTimeoutMs: 60_000,
      getEventTopicKeys: () => [],
    });
    const h1 = factory.getOrCreateHub('wss://example.test/a', 'key-1');
    assert.ok(h1);
    assert.equal(factory.getOrCreateHub('wss://example.test/b', 'key-2'), null);
    h1.addClient(new FakeWs());
    created[0].emit('open');
    assert.equal(h1.reconnectAttempts, 0);
    // Simulate a failed attempt before auth_success; open alone must NOT reset reconnectAttempts.
    h1.reconnectAttempts = 3;
    created[0].emit('open');
    assert.equal(h1.reconnectAttempts, 3);
    created[0].emit('message', Buffer.from(JSON.stringify([{ ev: 'status', status: 'auth_success' }])));
    assert.equal(h1.reconnectAttempts, 0);
    factory.destroyAllHubs();
  });

  it('calls terminate() on CONNECTING upstream sockets during destroy()', () => {
    const events = [];
    class ConnectingWs extends EventEmitter {
      constructor() {
        super();
        this.readyState = 0; // CONNECTING
      }
      terminate() {
        events.push('terminate');
        this.readyState = 3;
      }
      close() {
        events.push('close');
        this.readyState = 3;
      }
    }
    ConnectingWs.CONNECTING = 0;
    ConnectingWs.OPEN = 1;
    const factory = createUpstreamHubFactory({
      WebSocket: ConnectingWs,
      idleCloseMs: 60_000,
      authTimeoutMs: 60_000,
      getEventTopicKeys: () => [],
    });
    const hub = factory.getOrCreateHub('wss://example.test/c', 'k');
    assert.ok(hub);
    hub.addClient({ readyState: 1, send() {}, close() {} });
    factory.destroyAllHubs();
    assert.deepEqual(events, ['terminate']);
  });

  it('drains HTTP server before running onCleanup on SIGTERM', async () => {
    const order = [];
    const origOn = process.on.bind(process);
    const origExit = process.exit;
    /** @type {(() => void) | null} */
    let sigtermHandler = null;
    process.on = (ev, fn) => {
      if (ev === 'SIGTERM') {
        sigtermHandler = fn;
        return process;
      }
      if (ev === 'SIGINT') {
        return process;
      }
      return origOn(ev, fn);
    };
    let exitCode = null;
    /** @type {() => void} */
    let resolveExit;
    const exited = new Promise((r) => {
      resolveExit = r;
    });
    process.exit = (code) => {
      exitCode = code;
      order.push('exit');
      resolveExit();
    };
    const fakeServer = {
      close(cb) {
        order.push('server.close');
        setTimeout(() => {
          order.push('server.closed');
          cb();
        }, 10);
      },
      closeIdleConnections() {
        order.push('closeIdleConnections');
      },
    };
    const fakeWss = {
      clients: [
        {
          close() {
            order.push('ws.close');
          },
        },
      ],
    };
    try {
      installGracefulShutdown({
        server: fakeServer,
        wss: fakeWss,
        onCleanup: async () => {
          order.push('onCleanup');
        },
        label: 'test',
      });
      assert.ok(sigtermHandler);
      sigtermHandler();
      await exited;
      assert.equal(exitCode, 0);
      assert.deepEqual(order, [
        'server.close',
        'ws.close',
        'closeIdleConnections',
        'server.closed',
        'onCleanup',
        'exit',
      ]);
    } finally {
      process.on = origOn;
      process.exit = origExit;
    }
  });
});
