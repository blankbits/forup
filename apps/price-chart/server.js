import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import { createHistoricalStore } from './historicalStore.js';
import { createMassiveClient } from './massiveClient.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const DIST_DIR = path.join(__dirname, 'dist');

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.K_SERVICE ? '0.0.0.0' : '127.0.0.1';
const SERVER_MASSIVE_API_KEY = (process.env.MASSIVE_API_KEY || '').trim();
const UPSTREAM_STOCKS_WS_URL = 'wss://socket.massive.com/stocks';

const massiveClient = createMassiveClient({ apiKey: SERVER_MASSIVE_API_KEY });
const historicalStore = createHistoricalStore();

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.woff2': 'font/woff2',
};

const IDLE_CLOSE_MS = 15_000;
const WS_HEARTBEAT_MS = 30_000;
const AUTH_TIMEOUT_MS = 15_000;

function hashKey(key) {
  return crypto.createHash('sha256').update(key).digest('hex').slice(0, 16);
}

function parseTopicList(params) {
  if (typeof params !== 'string') return [];
  return params
    .split(',')
    .map((t) => t.trim())
    .filter(Boolean);
}

function normalizeTopicKey(topic) {
  const dotIdx = topic.indexOf('.');
  if (dotIdx === -1) return topic.toUpperCase();
  const channel = topic.slice(0, dotIdx).toUpperCase();
  const sym = topic.slice(dotIdx + 1).toUpperCase();
  return `${channel}.${sym}`;
}

function getEventTopicKeys(msg) {
  const ev = typeof msg.ev === 'string' ? msg.ev.toUpperCase() : '';
  if (!ev) return [];
  const rawSym = String(msg.sym ?? msg.symbol ?? '').toUpperCase();
  if (!rawSym) return [];
  return [`${ev}.${rawSym}`, `${ev}.*`];
}

/**
 * Multiplexed upstream Massive WebSocket relay shared across browser clients
 * for the same API key, honoring Cloud Run scale-to-zero idle close hygiene.
 */
class UpstreamHub {
  constructor(hubKey, upstreamUrl, apiKey) {
    this.hubKey = hubKey;
    this.upstreamUrl = upstreamUrl;
    this.apiKey = apiKey;
    this.ws = null;
    this.authenticated = false;
    this.authenticating = false;
    this.clients = new Set();
    /** @type {Map<string, Set<WebSocket>>} */
    this.topicClients = new Map();
    this.idleTimer = null;
    this.reconnectTimer = null;
    this.backoffMs = 1000;
    this.closed = false;
    this.connect();
  }

  connect() {
    if (this.closed) return;
    if (
      this.ws &&
      (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)
    ) {
      return;
    }

    const ws = new WebSocket(this.upstreamUrl);
    this.ws = ws;
    this.authenticated = false;
    this.authenticating = false;

    ws.on('open', () => {
      this.backoffMs = 1000;
      if (!this.authenticating && !this.authenticated) {
        this.authenticating = true;
        ws.send(JSON.stringify({ action: 'auth', params: this.apiKey }));
      }
    });

    ws.on('message', (data, isBinary) => {
      if (isBinary) return;
      let parsed;
      try {
        parsed = JSON.parse(data.toString());
      } catch {
        return;
      }
      const items = Array.isArray(parsed) ? parsed : [parsed];

      /** @type {Map<WebSocket, Array<object>>} */
      const buckets = new Map();
      const pushTo = (client, item) => {
        if (client.readyState !== WebSocket.OPEN) return;
        let list = buckets.get(client);
        if (!list) {
          list = [];
          buckets.set(client, list);
        }
        list.push(item);
      };

      for (let i = 0; i < items.length; i++) {
        const msg = items[i];
        if (!msg || typeof msg !== 'object') continue;
        if (msg.ev === 'status') {
          if (msg.status === 'connected') {
            if (!this.authenticating && !this.authenticated && ws.readyState === WebSocket.OPEN) {
              this.authenticating = true;
              ws.send(JSON.stringify({ action: 'auth', params: this.apiKey }));
            }
            continue;
          }
          if (msg.status === 'auth_success') {
            this.authenticated = true;
            this.authenticating = false;
            this.resubscribeAll();
          } else if (msg.status === 'auth_failed') {
            this.authenticated = false;
            this.authenticating = false;
          }
          for (const c of this.clients) pushTo(c, msg);
          continue;
        }

        const topicKeys = getEventTopicKeys(msg);
        if (topicKeys.length === 0) continue;

        /** @type {Set<WebSocket> | null} */
        let delivered = null;
        for (let k = 0; k < topicKeys.length; k++) {
          const subs = this.topicClients.get(topicKeys[k]);
          if (!subs) continue;
          for (const client of subs) {
            if (!delivered) delivered = new Set();
            if (!delivered.has(client)) {
              delivered.add(client);
              pushTo(client, msg);
            }
          }
        }
      }

      for (const [client, list] of buckets.entries()) {
        if (client.readyState === WebSocket.OPEN && list.length > 0) {
          client.send(JSON.stringify(list));
        }
      }
    });

    ws.on('error', (err) => {
      const payload = JSON.stringify([
        {
          ev: 'status',
          status: 'error',
          message: `Upstream Massive relay error: ${err.message}`,
        },
      ]);
      for (const c of this.clients) {
        if (c.readyState === WebSocket.OPEN) c.send(payload);
      }
    });

    ws.on('close', (code, reason) => {
      this.ws = null;
      this.authenticated = false;
      this.authenticating = false;
      if (this.closed || this.clients.size === 0) return;

      const payload = JSON.stringify([
        {
          ev: 'status',
          status: 'disconnected',
          message: reason?.toString() || `Upstream closed (code ${code}) — reconnecting…`,
        },
      ]);
      for (const c of this.clients) {
        if (c.readyState === WebSocket.OPEN) c.send(payload);
      }

      const delay = this.backoffMs;
      this.backoffMs = Math.min(15_000, Math.round(this.backoffMs * 1.8));
      this.reconnectTimer = setTimeout(() => {
        this.reconnectTimer = null;
        if (!this.closed && this.clients.size > 0) {
          this.connect();
        }
      }, delay);
    });
  }

  addClient(clientWs) {
    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = null;
    }
    this.clients.add(clientWs);
    if (this.authenticated && clientWs.readyState === WebSocket.OPEN) {
      clientWs.send(
        JSON.stringify([{ ev: 'status', status: 'auth_success', message: 'authenticated' }])
      );
    } else if (!this.ws && !this.reconnectTimer) {
      this.connect();
    }
  }

  removeClient(clientWs, onEmpty) {
    this.clients.delete(clientWs);
    const toUnsub = [];
    for (const [topic, set] of this.topicClients.entries()) {
      if (set.delete(clientWs) && set.size === 0) {
        this.topicClients.delete(topic);
        toUnsub.push(topic);
      }
    }
    if (
      toUnsub.length > 0 &&
      this.ws &&
      this.ws.readyState === WebSocket.OPEN &&
      this.authenticated
    ) {
      this.ws.send(JSON.stringify({ action: 'unsubscribe', params: toUnsub.join(',') }));
    }
    if (this.clients.size === 0 && !this.idleTimer) {
      this.idleTimer = setTimeout(() => {
        this.idleTimer = null;
        if (this.clients.size === 0) {
          this.destroy();
          onEmpty();
        }
      }, IDLE_CLOSE_MS);
    }
  }

  subscribe(clientWs, params) {
    const rawTopics = parseTopicList(params);
    const toUpstream = [];
    for (const raw of rawTopics) {
      const key = normalizeTopicKey(raw);
      // Only allow minute agg (AM) and trade (T) channels for price chart updates
      if (!key.startsWith('T.') && !key.startsWith('AM.')) continue;
      let set = this.topicClients.get(key);
      if (!set) {
        set = new Set();
        this.topicClients.set(key, set);
        toUpstream.push(key);
      }
      set.add(clientWs);
    }
    if (
      toUpstream.length > 0 &&
      this.ws &&
      this.ws.readyState === WebSocket.OPEN &&
      this.authenticated
    ) {
      this.ws.send(JSON.stringify({ action: 'subscribe', params: toUpstream.join(',') }));
    }
  }

  unsubscribe(clientWs, params) {
    const rawTopics = parseTopicList(params);
    const toUpstream = [];
    for (const raw of rawTopics) {
      const key = normalizeTopicKey(raw);
      const set = this.topicClients.get(key);
      if (set && set.delete(clientWs) && set.size === 0) {
        this.topicClients.delete(key);
        toUpstream.push(key);
      }
    }
    if (
      toUpstream.length > 0 &&
      this.ws &&
      this.ws.readyState === WebSocket.OPEN &&
      this.authenticated
    ) {
      this.ws.send(JSON.stringify({ action: 'unsubscribe', params: toUpstream.join(',') }));
    }
  }

  resubscribeAll() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN || !this.authenticated) return;
    const topics = Array.from(this.topicClients.keys());
    if (topics.length > 0) {
      this.ws.send(JSON.stringify({ action: 'subscribe', params: topics.join(',') }));
    }
  }

  destroy() {
    this.closed = true;
    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = null;
    }
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      this.ws.removeAllListeners();
      try {
        this.ws.close();
      } catch {
        // ignore close errors
      }
      this.ws = null;
    }
  }
}

/** @type {Map<string, UpstreamHub>} */
const upstreamHubs = new Map();

function sendJson(res, statusCode, payload) {
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(payload));
}

function serveStaticFile(reqPath, res) {
  const cleanPath = path.normalize(reqPath).replace(/^(\.\.[/\\])+/, '');
  let filePath = path.join(DIST_DIR, cleanPath === '/' ? 'index.html' : cleanPath);

  if (!filePath.startsWith(DIST_DIR)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
    filePath = path.join(DIST_DIR, 'index.html');
  }

  if (!fs.existsSync(filePath)) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Build assets not found. Run npm run build first.');
    return;
  }

  const ext = path.extname(filePath).toLowerCase();
  const contentType = MIME_TYPES[ext] || 'application/octet-stream';
  const cacheControl =
    ext === '.html' ? 'no-cache' : 'public, max-age=31536000, immutable';

  res.writeHead(200, {
    'Content-Type': contentType,
    'Cache-Control': cacheControl,
  });
  fs.createReadStream(filePath).pipe(res);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);

  if (url.pathname === '/api/health' && req.method === 'GET') {
    sendJson(res, 200, {
      ok: true,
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

  if (req.method !== 'GET' && req.method !== 'HEAD') {
    sendJson(res, 405, { ok: false, message: 'Method not allowed' });
    return;
  }

  serveStaticFile(url.pathname, res);
});

const wss = new WebSocketServer({ noServer: true });

const heartbeatInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try {
      ws.ping();
    } catch {
      ws.terminate();
    }
  }
}, WS_HEARTBEAT_MS);
heartbeatInterval.unref();

server.on('upgrade', (request, socket, head) => {
  const url = new URL(request.url || '/', 'http://localhost');
  if (url.pathname !== '/ws/live') {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(request, socket, head, (clientWs) => {
    /** @type {UpstreamHub | null} */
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
        const hubKey = `${UPSTREAM_STOCKS_WS_URL}::${hashKey(effectiveKey)}`;
        if (attachedHub && attachedHub.hubKey !== hubKey) {
          const oldHub = attachedHub;
          oldHub.removeClient(clientWs, () => upstreamHubs.delete(oldHub.hubKey));
          attachedHub = null;
        }

        if (!attachedHub) {
          let hub = upstreamHubs.get(hubKey);
          if (!hub) {
            hub = new UpstreamHub(hubKey, UPSTREAM_STOCKS_WS_URL, effectiveKey);
            upstreamHubs.set(hubKey, hub);
          }
          attachedHub = hub;
          hub.addClient(clientWs);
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
        hub.removeClient(clientWs, () => upstreamHubs.delete(hub.hubKey));
      }
    });
  });
});

let shuttingDown = false;
function gracefulShutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`Received ${signal}; shutting down gracefully`);
  clearInterval(heartbeatInterval);

  for (const hub of upstreamHubs.values()) {
    hub.destroy();
  }
  upstreamHubs.clear();

  for (const ws of wss.clients) {
    try {
      ws.close(1001, 'Server shutting down');
    } catch {
      ws.terminate();
    }
  }

  server.close(() => {
    process.exit(0);
  });
  setTimeout(() => {
    process.exit(0);
  }, 5000).unref();
}

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));

server.listen(PORT, HOST, () => {
  console.log(`Price Chart listening at http://${HOST}:${PORT}`);
});
