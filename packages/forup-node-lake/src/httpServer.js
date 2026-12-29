import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

export function parseRequestUrl(req) {
  const host =
    typeof req.headers?.host === 'string' && req.headers.host.trim()
      ? req.headers.host.trim()
      : 'localhost';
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

function safeSend(ws, raw, openState = 1) {
  if (!ws || ws.readyState !== openState) return;
  try {
    ws.send(raw);
  } catch {
    // ignore send errors on closing/disconnected sockets
  }
}

export const IDLE_CLOSE_MS = 15_000;
export const WS_HEARTBEAT_MS = 30_000;
export const AUTH_TIMEOUT_MS = 15_000;

export const MIME_TYPES = {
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

export function hashKey(key) {
  return crypto.createHash('sha256').update(key).digest('hex').slice(0, 16);
}

export function parseTopicList(params) {
  if (typeof params !== 'string') return [];
  return params
    .split(',')
    .map((t) => t.trim())
    .filter(Boolean);
}

export function normalizeTopicKey(topic) {
  const dotIdx = topic.indexOf('.');
  if (dotIdx === -1) return topic.toUpperCase();
  const channel = topic.slice(0, dotIdx).toUpperCase();
  const sym = topic.slice(dotIdx + 1).toUpperCase();
  return `${channel}.${sym}`;
}

export function sendJson(res, status, payload, extraHeaders = {}) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    ...extraHeaders,
  });
  if (res.req?.method === 'HEAD') {
    res.end();
  } else {
    res.end(body);
  }
}

export async function serveStaticFile(req, res, distDir, options = {}) {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    sendJson(
      res,
      405,
      { ok: false, message: 'Method not allowed', error: 'Method not allowed' },
      { Allow: 'GET, HEAD' }
    );
    return;
  }

  const buildHint = options.buildHint || 'Run bun run build first.';
  let reqUrl;
  let safePath;
  try {
    reqUrl = new URL(req.url || '/', 'http://localhost');
    safePath = decodeURIComponent(reqUrl.pathname).replace(/^\/+/, '');
  } catch {
    res.writeHead(400, { 'X-Content-Type-Options': 'nosniff' });
    res.end('Bad Request');
    return;
  }
  if (safePath.includes('\0')) {
    res.writeHead(400, { 'X-Content-Type-Options': 'nosniff' });
    res.end('Bad Request');
    return;
  }
  const resolvedDist = path.resolve(distDir);
  let filePath = path.resolve(resolvedDist, safePath || 'index.html');

  if (filePath !== resolvedDist && !filePath.startsWith(resolvedDist + path.sep)) {
    res.writeHead(403, { 'X-Content-Type-Options': 'nosniff' });
    res.end('Forbidden');
    return;
  }

  const isReadableFile = async (candidate) => {
    try {
      const st = await fs.promises.stat(candidate);
      return st.isFile();
    } catch {
      return false;
    }
  };

  if (!(await isReadableFile(filePath))) {
    if (path.extname(safePath)) {
      res.writeHead(404, { 'X-Content-Type-Options': 'nosniff' });
      res.end('Not found');
      return;
    }
    filePath = path.join(resolvedDist, 'index.html');
  }

  if (!(await isReadableFile(filePath))) {
    res.writeHead(503, {
      'Content-Type': 'text/plain; charset=utf-8',
      'X-Content-Type-Options': 'nosniff',
    });
    res.end(`Frontend bundle not found. ${buildHint}`);
    return;
  }

  const ext = path.extname(filePath).toLowerCase();
  const contentType = MIME_TYPES[ext] || 'application/octet-stream';
  const relServed = path.relative(resolvedDist, filePath).split(path.sep).join('/');
  const cacheControl =
    relServed.startsWith('assets/') && ext !== '.html'
      ? 'public, max-age=31536000, immutable'
      : 'no-cache';

  let content;
  try {
    content = await fs.promises.readFile(filePath);
  } catch {
    res.writeHead(404, { 'X-Content-Type-Options': 'nosniff' });
    res.end('Not found');
    return;
  }
  res.writeHead(200, {
    'Content-Type': contentType,
    'Content-Length': String(content.length),
    'Cache-Control': cacheControl,
    'X-Content-Type-Options': 'nosniff',
  });
  if (req.method === 'HEAD') {
    res.end();
  } else {
    res.end(content);
  }
}

/**
 * Create a factory for multiplexed upstream WebSocket hubs with auth timeout,
 * reference-counted topic subscriptions, idle close, and exponential reconnect.
 *
 * `WebSocket` and `OPEN` are injected so `forup-node-lake` stays zero-dependency.
 */
export function createUpstreamHubFactory({
  WebSocket,
  idleCloseMs = IDLE_CLOSE_MS,
  authTimeoutMs = AUTH_TIMEOUT_MS,
  getEventTopicKeys,
  normalizeIncoming = (msg) => msg,
  allowTopic = () => true,
  maxTopicsPerClient = 64,
  maxHubs = 16,
  sendJsonToClient = (ws, payload) => {
    safeSend(ws, JSON.stringify(payload), WebSocket.OPEN);
  },
}) {
  const hubs = new Map();

  class UpstreamHub {
    constructor(hubKey, upstreamUrl, apiKey) {
      this.hubKey = hubKey;
      this.upstreamUrl = upstreamUrl;
      this.apiKey = apiKey;
      this.upstream = null;
      this.authenticated = false;
      this.authFailed = false;
      this.connecting = false;
      this.destroyed = false;
      this.reconnectAttempts = 0;
      this.reconnectTimer = null;
      this.idleTimer = null;
      this.authTimer = null;
      /** @type {Set<any>} */
      this.clients = new Set();
      /** @type {Map<string, Set<any>>} */
      this.topicClients = new Map();
      /** @type {Map<any, Set<string>>} */
      this.clientTopics = new Map();
      /** @type {Map<string, string>} */
      this.topicWire = new Map();
    }

    addClient(ws) {
      this.clients.add(ws);
      if (!this.clientTopics.has(ws)) {
        this.clientTopics.set(ws, new Set());
      }
      this.clearIdleTimer();
      if (this.authenticated) {
        sendJsonToClient(ws, [{ ev: 'status', status: 'auth_success', message: 'authenticated' }]);
      } else if (this.authFailed) {
        sendJsonToClient(ws, [
          { ev: 'status', status: 'auth_failed', message: 'Upstream authentication failed' },
        ]);
      } else {
        this.ensureConnected();
      }
    }

    removeClient(ws) {
      this.clients.delete(ws);
      this.clientTopics.delete(ws);
      const removedTopics = [];
      for (const [key, set] of this.topicClients.entries()) {
        if (set.delete(ws) && set.size === 0) {
          this.topicClients.delete(key);
          const wire = this.topicWire.get(key) || key;
          this.topicWire.delete(key);
          removedTopics.push(wire);
        }
      }
      if (removedTopics.length > 0 && this.authenticated) {
        this.sendUpstream({ action: 'unsubscribe', params: removedTopics.join(',') });
      }
      if (this.clients.size === 0) {
        this.scheduleIdleClose();
      }
    }

    subscribe(ws, rawParams) {
      const toSend = [];
      let owned = this.clientTopics.get(ws);
      if (!owned) {
        owned = new Set();
        this.clientTopics.set(ws, owned);
      }
      for (const raw of parseTopicList(rawParams)) {
        const key = normalizeTopicKey(raw);
        if (!allowTopic(key, raw)) continue;
        if (!owned.has(key) && owned.size >= maxTopicsPerClient) continue;
        owned.add(key);
        let set = this.topicClients.get(key);
        if (!set) {
          set = new Set();
          this.topicClients.set(key, set);
          this.topicWire.set(key, raw);
          toSend.push(raw);
        }
        set.add(ws);
      }
      if (toSend.length > 0 && this.authenticated) {
        this.sendUpstream({ action: 'subscribe', params: toSend.join(',') });
      }
    }

    unsubscribe(ws, rawParams) {
      const toSend = [];
      const owned = this.clientTopics.get(ws);
      for (const raw of parseTopicList(rawParams)) {
        const key = normalizeTopicKey(raw);
        if (owned) owned.delete(key);
        const set = this.topicClients.get(key);
        if (!set) continue;
        if (set.delete(ws) && set.size === 0) {
          this.topicClients.delete(key);
          const wire = this.topicWire.get(key) || raw;
          this.topicWire.delete(key);
          toSend.push(wire);
        }
      }
      if (toSend.length > 0 && this.authenticated) {
        this.sendUpstream({ action: 'unsubscribe', params: toSend.join(',') });
      }
    }

    broadcastAll(payload) {
      const raw = typeof payload === 'string' ? payload : JSON.stringify(payload);
      for (const client of this.clients) {
        safeSend(client, raw, WebSocket.OPEN);
      }
    }

    sendUpstream(payload) {
      safeSend(this.upstream, JSON.stringify(payload), WebSocket.OPEN);
    }

    clearIdleTimer() {
      if (this.idleTimer) {
        clearTimeout(this.idleTimer);
        this.idleTimer = null;
      }
    }

    clearAuthTimer() {
      if (this.authTimer) {
        clearTimeout(this.authTimer);
        this.authTimer = null;
      }
    }

    clearReconnectTimer() {
      if (this.reconnectTimer) {
        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
      }
    }

    scheduleIdleClose() {
      this.clearIdleTimer();
      this.idleTimer = setTimeout(() => {
        this.destroy();
      }, idleCloseMs);
    }

    ensureConnected() {
      if (this.destroyed || this.connecting || this.upstream || this.authFailed) return;
      this.clearReconnectTimer();
      this.connecting = true;
      this.authenticated = false;

      let ws;
      try {
        ws = new WebSocket(this.upstreamUrl);
      } catch (err) {
        this.connecting = false;
        this.broadcastAll([
          { ev: 'status', status: 'error', message: String(err?.message || 'Upstream connect error') },
        ]);
        if (!this.destroyed && this.clients.size > 0 && !this.authFailed) {
          this.clearReconnectTimer();
          const delay = Math.min(15_000, 1000 * 2 ** Math.min(this.reconnectAttempts, 4));
          this.reconnectAttempts += 1;
          this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null;
            if (!this.destroyed && this.clients.size > 0 && !this.authFailed) {
              this.ensureConnected();
            }
          }, delay);
        }
        return;
      }
      this.upstream = ws;

      this.authTimer = setTimeout(() => {
        if (!this.authenticated && this.upstream === ws) {
          this.broadcastAll([
            { ev: 'status', status: 'error', message: 'Upstream auth timed out' },
          ]);
          ws.close();
        }
      }, authTimeoutMs);

      ws.on('open', () => {
        if (this.upstream !== ws || this.destroyed) {
          ws.close();
          return;
        }
        this.connecting = false;
        this.sendUpstream({ action: 'auth', params: this.apiKey });
      });

      ws.on('message', (data) => {
        if (this.upstream !== ws || this.destroyed) return;
        let parsed;
        try {
          parsed = JSON.parse(data.toString());
        } catch {
          return;
        }
        const items = Array.isArray(parsed) ? parsed : [parsed];
        const statusItems = [];
        /** @type {Map<any, any[]>} */
        const perClient = new Map();

        for (const rawMsg of items) {
          const msg = normalizeIncoming(rawMsg);
          if (!msg || typeof msg !== 'object') continue;
          if (msg.ev === 'status') {
            statusItems.push(msg);
            if (msg.status === 'auth_success') {
              this.authenticated = true;
              this.authFailed = false;
              this.reconnectAttempts = 0;
              this.clearAuthTimer();
              const allTopics = Array.from(this.topicWire.values());
              if (allTopics.length > 0) {
                this.sendUpstream({ action: 'subscribe', params: allTopics.join(',') });
              }
            } else if (msg.status === 'auth_failed') {
              this.authFailed = true;
              this.clearAuthTimer();
              this.clearReconnectTimer();
            }
            continue;
          }

          const keys = typeof getEventTopicKeys === 'function' ? getEventTopicKeys(msg) : [];
          if (keys.length === 0) {
            for (const client of this.clients) {
              let arr = perClient.get(client);
              if (!arr) {
                arr = [];
                perClient.set(client, arr);
              }
              arr.push(msg);
            }
            continue;
          }
          const delivered = new Set();
          for (const k of keys) {
            const set = this.topicClients.get(k);
            if (!set) continue;
            for (const client of set) {
              if (delivered.has(client)) continue;
              delivered.add(client);
              let arr = perClient.get(client);
              if (!arr) {
                arr = [];
                perClient.set(client, arr);
              }
              arr.push(msg);
            }
          }
        }

        if (statusItems.length > 0) {
          this.broadcastAll(statusItems);
        }
        for (const [client, batch] of perClient.entries()) {
          sendJsonToClient(client, batch);
        }
      });

      ws.on('error', (err) => {
        if (this.upstream !== ws || this.destroyed) return;
        this.broadcastAll([
          { ev: 'status', status: 'error', message: String(err?.message || 'Upstream error') },
        ]);
      });

      ws.on('close', () => {
        if (this.upstream !== ws) return;
        this.clearAuthTimer();
        this.upstream = null;
        this.connecting = false;
        this.authenticated = false;
        if (this.destroyed || this.clients.size === 0 || this.authFailed) return;

        this.clearReconnectTimer();
        const delay = Math.min(15_000, 1000 * 2 ** Math.min(this.reconnectAttempts, 4));
        this.reconnectAttempts += 1;
        this.reconnectTimer = setTimeout(() => {
          this.reconnectTimer = null;
          if (!this.destroyed && this.clients.size > 0 && !this.authFailed) {
            this.ensureConnected();
          }
        }, delay);
      });
    }

    destroy() {
      if (this.destroyed) return;
      this.destroyed = true;
      this.clearIdleTimer();
      this.clearAuthTimer();
      if (this.reconnectTimer) {
        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
      }
      if (this.upstream) {
        const ws = this.upstream;
        this.upstream = null;
        try {
          if (ws.readyState === WebSocket.CONNECTING && typeof ws.terminate === 'function') {
            ws.terminate();
          } else {
            ws.close();
          }
        } catch {
          // ignore close errors
        }
      }
      hubs.delete(this.hubKey);
    }
  }

  function getOrCreateHub(upstreamUrl, apiKey) {
    const hubKey = `${upstreamUrl}|${hashKey(apiKey)}`;
    let hub = hubs.get(hubKey);
    if (!hub) {
      if (hubs.size >= maxHubs) {
        return null;
      }
      hub = new UpstreamHub(hubKey, upstreamUrl, apiKey);
      hubs.set(hubKey, hub);
    }
    return hub;
  }

  function destroyAllHubs() {
    for (const hub of Array.from(hubs.values())) {
      hub.destroy();
    }
  }

  return { hubs, getOrCreateHub, destroyAllHubs };
}

export function startWsHeartbeat(wss, intervalMs = WS_HEARTBEAT_MS) {
  const timer = setInterval(() => {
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
  }, intervalMs);
  if (typeof timer.unref === 'function') timer.unref();
  return timer;
}

export function installGracefulShutdown({
  server,
  wss,
  heartbeatInterval,
  onCleanup,
  label = 'server',
}) {
  let shuttingDown = false;
  const shutdown = async (sig) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[${label}] Received ${sig}, shutting down...`);
    if (heartbeatInterval) clearInterval(heartbeatInterval);

    let resolveClosed;
    const serverClosed = new Promise((resolve) => {
      resolveClosed = resolve;
    });
    try {
      server.close(() => resolveClosed());
    } catch {
      resolveClosed();
    }

    if (wss) {
      for (const client of wss.clients) {
        try {
          client.close(1001, 'Server shutting down');
        } catch {
          // ignore
        }
      }
    }
    if (typeof server.closeIdleConnections === 'function') {
      server.closeIdleConnections();
    }

    const forceTimer = setTimeout(() => {
      if (typeof server.closeAllConnections === 'function') {
        server.closeAllConnections();
      }
      resolveClosed();
    }, 5_000);
    if (typeof forceTimer.unref === 'function') forceTimer.unref();

    await serverClosed;
    clearTimeout(forceTimer);

    if (typeof onCleanup === 'function') {
      try {
        await Promise.resolve(onCleanup());
      } catch {
        // ignore cleanup errors
      }
    }
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

export function attachRelayWebSocketServer({
  server,
  wss,
  WebSocket,
  resolveUpstreamUrl,
  getOrCreateHub,
  serverApiKey = '',
  authTimeoutMs = 15_000,
  connectedMessage = 'Connected to relay',
  missingKeyMessage = 'Missing market data API key',
  allowedOrigins = null,
  allowClientApiKey = false,
}) {
  server.on('upgrade', (request, socket, head) => {
    const originHeader = request.headers?.origin;
    if (typeof originHeader === 'string' && originHeader.trim()) {
      let originOk = false;
      try {
        const originHost = new URL(originHeader.trim()).host.toLowerCase();
        const reqHost =
          typeof request.headers?.host === 'string'
            ? request.headers.host.trim().toLowerCase()
            : '';
        if (allowedOrigins && allowedOrigins.has(originHeader.trim().toLowerCase())) {
          originOk = true;
        } else if (reqHost && originHost === reqHost) {
          originOk = true;
        }
      } catch {
        originOk = false;
      }
      if (!originOk) {
        socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
        socket.destroy();
        return;
      }
    }

    const upstreamUrl = resolveUpstreamUrl(request.url || '/');
    if (!upstreamUrl) {
      socket.destroy();
      return;
    }

    wss.handleUpgrade(request, socket, head, (clientWs) => {
      let attachedHub = null;
      clientWs.isAlive = true;
      clientWs.on('error', () => {});
      clientWs.on('pong', () => {
        clientWs.isAlive = true;
      });

      const authTimer = setTimeout(() => {
        if (!attachedHub && clientWs.readyState === WebSocket.OPEN) {
          clientWs.close(1008, 'Authentication timeout');
        }
      }, authTimeoutMs);

      safeSend(
        clientWs,
        JSON.stringify([{ ev: 'status', status: 'connected', message: connectedMessage }]),
        WebSocket.OPEN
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
          const effectiveKey = allowClientApiKey && providedKey ? providedKey : serverApiKey;
          if (!effectiveKey) {
            safeSend(
              clientWs,
              JSON.stringify([
                {
                  ev: 'status',
                  status: 'auth_failed',
                  message: missingKeyMessage,
                },
              ]),
              WebSocket.OPEN
            );
            return;
          }

          const nextHub = getOrCreateHub(upstreamUrl, effectiveKey);
          if (!nextHub) {
            safeSend(
              clientWs,
              JSON.stringify([
                {
                  ev: 'status',
                  status: 'error',
                  message: 'Relay upstream connection capacity reached',
                },
              ]),
              WebSocket.OPEN
            );
            clientWs.close(1013, 'Relay upstream connection capacity reached');
            return;
          }
          clearTimeout(authTimer);
          if (attachedHub && attachedHub !== nextHub) {
            attachedHub.removeClient(clientWs);
            attachedHub = null;
          }
          if (!attachedHub) {
            attachedHub = nextHub;
            attachedHub.addClient(clientWs);
          } else if (attachedHub.authenticated) {
            safeSend(
              clientWs,
              JSON.stringify([
                { ev: 'status', status: 'auth_success', message: 'Authenticated' },
              ]),
              WebSocket.OPEN
            );
          } else if (attachedHub.authFailed) {
            safeSend(
              clientWs,
              JSON.stringify([
                { ev: 'status', status: 'auth_failed', message: 'Upstream authentication failed' },
              ]),
              WebSocket.OPEN
            );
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
}

