import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import {
  AUTH_TIMEOUT_MS,
  attachRelayWebSocketServer,
  createUpstreamHubFactory,
  installGracefulShutdown,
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
  return [`${ev}.${rawSym}`, `${ev}.*`];
}

const { getOrCreateHub, destroyAllHubs } = createUpstreamHubFactory({
  WebSocket,
  getEventTopicKeys,
  // Only allow minute agg (AM) and trade (T) channels for price chart updates
  allowTopic: (key) => key.startsWith('T.') || key.startsWith('AM.'),
});

function parseRequestUrl(req) {
  const host = typeof req.headers.host === 'string' && req.headers.host.trim() ? req.headers.host.trim() : 'localhost';
  try {
    return new URL(req.url || '/', `http://${host}`);
  } catch {
    try {
      return new URL(req.url || '/', 'http://localhost');
    } catch {
      return null;
    }
  }
}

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
        storageUri: historicalStore.storageUri,
        refdataUri: historicalStore.refdataUri,
      },
    });
    return;
  }

  if (url.pathname === '/api/live/bars') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    try {
      const rawHeaderKey = req.headers['x-feed-api-key'];
      const apiKeyOverride = typeof rawHeaderKey === 'string' ? rawHeaderKey.trim() : '';
      const result = await massiveClient.fetchLiveBars({
        symbol: url.searchParams.get('symbol') || '',
        preset: url.searchParams.get('preset') || '60td',
        barSize: url.searchParams.get('barSize') || '',
        from: url.searchParams.get('from') || '',
        to: url.searchParams.get('to') || '',
        adjusted: url.searchParams.get('adjusted') !== '0',
        extendedHours: url.searchParams.get('extended') === '1',
        apiKeyOverride,
      });
      sendJson(res, result.ok ? 200 : result.status || 400, result);
    } catch (err) {
      console.error('[live] bars error:', err?.message || err);
      sendJson(res, 502, {
        ok: false,
        message: `Live bars error: ${err?.message || String(err)}`,
      });
    }
    return;
  }

  if (url.pathname === '/api/historical/availability') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    try {
      const refresh = url.searchParams.get('refresh') === '1';
      const data = await historicalStore.getAvailability(refresh);
      sendJson(res, 200, data);
    } catch (err) {
      console.error('[historical] availability error:', err?.message || err);
      sendJson(res, 502, {
        ok: false,
        message: `Historical availability error: ${err?.message || String(err)}`,
      });
    }
    return;
  }

  if (url.pathname === '/api/historical/bars') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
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
      });
      sendJson(res, result.ok ? 200 : result.status || 400, result);
    } catch (err) {
      console.error('[historical] bars error:', err?.message || err);
      sendJson(res, 502, {
        ok: false,
        message: `Historical bars error: ${err?.message || String(err)}`,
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

const wss = new WebSocketServer({ noServer: true });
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
    historicalStore.close();
  },
  label: 'price-chart',
});

server.listen(PORT, HOST, () => {
  console.log(`Price Chart listening at http://${HOST}:${PORT}`);
});
