import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import {
  AUTH_TIMEOUT_MS,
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

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);

  if (url.pathname === '/api/health' && (req.method === 'GET' || req.method === 'HEAD')) {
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

  if (url.pathname === '/api/live/bars' && req.method === 'GET') {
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

  if (url.pathname === '/api/historical/availability' && req.method === 'GET') {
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

  if (url.pathname === '/api/historical/bars' && req.method === 'GET') {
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

  serveStaticFile(req, res, DIST_DIR, { buildHint: 'Run bun run build first.' });
});

const wss = new WebSocketServer({ noServer: true });
const heartbeatInterval = startWsHeartbeat(wss);

server.on('upgrade', (request, socket, head) => {
  const url = new URL(request.url || '/', 'http://localhost');
  if (url.pathname !== '/ws/live') {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(request, socket, head, (clientWs) => {
    /** @type {ReturnType<typeof getOrCreateHub> | null} */
    let attachedHub = null;
    clientWs.isAlive = true;
    clientWs.on('pong', () => {
      clientWs.isAlive = true;
    });

    const authTimer = setTimeout(() => {
      if (!attachedHub && clientWs.readyState === WebSocket.OPEN) {
        clientWs.close(1008, 'Authentication timeout');
      }
    }, AUTH_TIMEOUT_MS);

    clientWs.send(
      JSON.stringify([{ ev: 'status', status: 'connected', message: 'Connected to live relay' }])
    );

    clientWs.on('message', (data) => {
      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch {
        return;
      }
      if (!msg || typeof msg !== 'object') return;

      if (msg.action === 'auth') {
        const providedKey = typeof msg.params === 'string' ? msg.params.trim() : '';
        const effectiveKey = providedKey || SERVER_MASSIVE_API_KEY;
        if (!effectiveKey) {
          clientWs.send(
            JSON.stringify([
              {
                ev: 'status',
                status: 'auth_failed',
                message: 'Missing Massive API key on server',
              },
            ])
          );
          return;
        }

        clearTimeout(authTimer);
        const nextHub = getOrCreateHub(UPSTREAM_STOCKS_WS_URL, effectiveKey);
        if (attachedHub && attachedHub !== nextHub) {
          attachedHub.removeClient(clientWs);
          attachedHub = null;
        }

        if (!attachedHub) {
          attachedHub = nextHub;
          attachedHub.addClient(clientWs);
        }
        return;
      }

      if (!attachedHub) return;

      if (msg.action === 'subscribe') {
        attachedHub.subscribe(clientWs, msg.params);
      } else if (msg.action === 'unsubscribe') {
        attachedHub.unsubscribe(clientWs, msg.params);
      }
    });

    clientWs.on('close', () => {
      clearTimeout(authTimer);
      if (attachedHub) {
        const hub = attachedHub;
        attachedHub = null;
        hub.removeClient(clientWs);
      }
    });
  });
});

installGracefulShutdown({
  server,
  wss,
  heartbeatInterval,
  onCleanup: destroyAllHubs,
  label: 'price-chart',
});

server.listen(PORT, HOST, () => {
  console.log(`Price Chart listening at http://${HOST}:${PORT}`);
});
