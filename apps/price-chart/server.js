import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import {
  AUTH_TIMEOUT_MS,
  attachRelayWebSocketServer,
  createUpstreamHubFactory,
  installGracefulShutdown,
  parseRequestUrl,
  sendJson,
  serveStaticFile,
  startWsHeartbeat,
} from 'forup-node-lake/server';
import { createHistoricalStore } from './historicalStore.js';
import { createMassiveClient } from './massiveClient.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const DIST_DIR = path.join(__dirname, 'dist');

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.K_SERVICE ? '0.0.0.0' : '127.0.0.1';
const SERVER_MASSIVE_API_KEY = (process.env.MASSIVE_API_KEY || '').trim();
const MASSIVE_API_BASE_URL = (process.env.MASSIVE_API_BASE_URL || '').trim();
const UPSTREAM_STOCKS_WS_URL = (
  process.env.MASSIVE_WS_BASE_URL || 'wss://socket.massive.com/stocks'
)
  .trim()
  .replace(/\/+$/, '');

const massiveClient = createMassiveClient({
  apiKey: SERVER_MASSIVE_API_KEY,
  ...(MASSIVE_API_BASE_URL ? { baseUrl: MASSIVE_API_BASE_URL } : {}),
});
const historicalStore = createHistoricalStore();

function getEventTopicKeys(msg) {
  const ev = typeof msg.ev === 'string' ? msg.ev.toUpperCase() : '';
  if (!ev) return [];
  const rawSym = String(msg.sym ?? msg.symbol ?? '').toUpperCase();
  if (!rawSym) return [];
  return [`${ev}.${rawSym}`];
}

const CHART_TOPIC_RE = /^(T|AM)\.[A-Z0-9.:/_-]{1,20}$/;

const { getOrCreateHub, destroyAllHubs } = createUpstreamHubFactory({
  WebSocket,
  getEventTopicKeys,
  // Only allow specific minute agg (AM) and trade (T) channels (no wildcards).
  allowTopic: (key) => CHART_TOPIC_RE.test(key),
});

const server = http.createServer(async (req, res) => {
  const url = parseRequestUrl(req);
  if (!url) {
    sendJson(res, 400, { ok: false, message: 'Bad Request' });
    return;
  }

  if (url.pathname === '/api/health') {
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET, HEAD' });
      return;
    }
    sendJson(res, 200, {
      ok: true,
      status: 'ok',
      service: 'price-chart',
      providers: {
        massive: massiveClient.hasApiKey,
      },
      historical: {
        configured: Boolean(historicalStore.storageUri),
        storageBackend: String(historicalStore.storageUri || '').startsWith('gs://')
          ? 'gcs'
          : 'local',
        refdataConfigured: Boolean(historicalStore.refdataUri),
      },
    });
    return;
  }

  if (url.pathname === '/api/live/bars') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    const abortCtrl = new AbortController();
    res.on('close', () => {
      if (!res.writableEnded) abortCtrl.abort();
    });
    try {
      const result = await massiveClient.fetchLiveBars({
        symbol: url.searchParams.get('symbol') || '',
        preset: url.searchParams.get('preset') || '60td',
        barSize: url.searchParams.get('barSize') || '',
        from: url.searchParams.get('from') || '',
        to: url.searchParams.get('to') || '',
        adjusted: url.searchParams.get('adjusted') !== '0',
        extendedHours: url.searchParams.get('extended') === '1',
        signal: abortCtrl.signal,
      });
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      sendJson(res, result.ok ? 200 : result.status || 400, result);
    } catch (err) {
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      console.error('[live] bars error:', err?.message || err);
      sendJson(res, 502, {
        ok: false,
        message: 'Unable to load live bars right now.',
      });
    }
    return;
  }

  if (url.pathname === '/api/historical/availability') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    const abortCtrl = new AbortController();
    res.on('close', () => {
      if (!res.writableEnded) abortCtrl.abort();
    });
    try {
      const refresh = url.searchParams.get('refresh') === '1';
      const data = await historicalStore.getAvailability(refresh);
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      sendJson(res, 200, data);
    } catch (err) {
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      console.error('[historical] availability error:', err?.message || err);
      sendJson(res, 502, {
        ok: false,
        message: 'Unable to load historical availability right now.',
      });
    }
    return;
  }

  if (url.pathname === '/api/historical/bars') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    const abortCtrl = new AbortController();
    res.on('close', () => {
      if (!res.writableEnded) abortCtrl.abort();
    });
    try {
      const result = await historicalStore.getBars({
        symbol: url.searchParams.get('symbol') || '',
        preset: url.searchParams.get('preset') || '60td',
        barSize: url.searchParams.get('barSize') || '',
        asOf: url.searchParams.get('asOf') || '',
        from: url.searchParams.get('from') || '',
        to: url.searchParams.get('to') || '',
        adjusted: url.searchParams.get('adjusted') !== '0',
        extendedHours: url.searchParams.get('extended') === '1',
        signal: abortCtrl.signal,
      });
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      sendJson(res, result.ok ? 200 : result.status || 400, result);
    } catch (err) {
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      console.error('[historical] bars error:', err?.message || err);
      sendJson(res, 502, {
        ok: false,
        message: 'Unable to load historical bars right now.',
      });
    }
    return;
  }

  if (url.pathname.startsWith('/api/')) {
    sendJson(res, 404, { ok: false, message: `Unknown API route: ${url.pathname}` });
    return;
  }

  void serveStaticFile(req, res, DIST_DIR, { buildHint: 'Run bun run build first.' }).catch(
    (err) => {
      console.error('[price-chart] static serve error:', err);
      if (!res.headersSent) {
        res.writeHead(500, { 'X-Content-Type-Options': 'nosniff' });
        res.end('Internal Server Error');
      }
    }
  );
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
const heartbeatInterval = startWsHeartbeat(wss);

attachRelayWebSocketServer({
  server,
  wss,
  WebSocket,
  resolveUpstreamUrl: (rawUrl) => {
    let parsed;
    try {
      parsed = new URL(rawUrl || '/', 'http://localhost');
    } catch {
      return null;
    }
    return parsed.pathname === '/ws/live' ? UPSTREAM_STOCKS_WS_URL : null;
  },
  getOrCreateHub,
  serverApiKey: SERVER_MASSIVE_API_KEY,
  authTimeoutMs: AUTH_TIMEOUT_MS,
  connectedMessage: 'Connected to live relay',
  missingKeyMessage: 'Missing Massive API key on server',
});

installGracefulShutdown({
  server,
  wss,
  heartbeatInterval,
  onCleanup: () => {
    destroyAllHubs();
    return historicalStore.close();
  },
  label: 'price-chart',
});

server.listen(PORT, HOST, () => {
  console.log(`Price Chart listening at http://${HOST}:${PORT}`);
});
