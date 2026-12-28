import crypto from 'node:crypto';
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import { createHistoricalStore } from './historicalStore.js';
import { computeSessionStartNs, createLiveVapBackfiller } from './liveVapBackfill.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const DIST_DIR = path.join(__dirname, 'dist');

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.K_SERVICE ? '0.0.0.0' : '127.0.0.1';
const SERVER_MASSIVE_API_KEY = (process.env.MASSIVE_API_KEY || '').trim();
const historicalStore = createHistoricalStore();
const liveVapBackfiller = createLiveVapBackfiller();

const ALLOWED_CLASSES = new Set(['stocks', 'futures', 'options', 'crypto', 'forex']);
const ALLOWED_EXCHANGES = new Set(['', 'cme', 'cbot', 'comex', 'nymex']);
const SYMBOL_RE = /^[A-Z0-9.:/_-]{1,32}$/;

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

function resolveUpstreamUrl(reqUrl) {
  const parsed = new URL(reqUrl, 'http://localhost');
  const assetClass = parsed.searchParams.get('assetClass') || 'stocks';
  const feed = parsed.searchParams.get('feed') === 'delayed' ? 'delayed' : 'realtime';
  const exchange = (parsed.searchParams.get('exchange') || '').toLowerCase();

  if (!ALLOWED_CLASSES.has(assetClass)) return null;
  if (!ALLOWED_EXCHANGES.has(exchange)) return null;

  const host =
    feed === 'delayed' ? 'wss://delayed.massive.com' : 'wss://socket.massive.com';
  if (assetClass === 'futures' && exchange) {
    return `${host}/${exchange}/${assetClass}`;
  }
  return `${host}/${assetClass}`;
}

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

/**
 * Determine which subscription topic keys match an incoming Massive event object.
 */
function getEventTopicKeys(msg) {
  const ev = typeof msg.ev === 'string' ? msg.ev.toUpperCase() : '';
  if (!ev) return [];
  const rawSym = String(msg.sym ?? msg.pair ?? msg.p ?? msg.symbol ?? '').toUpperCase();
  if (!rawSym) return [];
  const keys = [`${ev}.${rawSym}`, `${ev}.*`];
  if (rawSym.includes('/')) {
    keys.push(`${ev}.${rawSym.replace('/', '-')}`);
  } else if (rawSym.includes('-')) {
    keys.push(`${ev}.${rawSym.replace('-', '/')}`);
  }
  return keys;
}

/**
 * Multiplexed upstream Massive WebSocket connection shared across browser tabs/clients
 * for the same (upstreamUrl, API key) pair — honoring Massive's 1-connection-per-cluster
 * default limit and preventing reconnect churn during refreshes.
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
    if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) {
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
      if (isBinary) {
        for (const c of this.clients) {
          if (c.readyState === WebSocket.OPEN) c.send(data);
        }
        return;
      }

      const raw = data.toString();
      let parsed;
      try {
        parsed = JSON.parse(raw);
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
        const ev = msg.ev;

        if (ev === 'status') {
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
            // Replay active union of topics after connect/reconnect
            this.resubscribeAll();
          } else if (msg.status === 'auth_failed') {
            this.authenticated = false;
            this.authenticating = false;
          }
          for (const c of this.clients) {
            pushTo(c, msg);
          }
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
          message: reason?.toString() || `Upstream closed (code ${code}) — reconnecting...`,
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

    if (toUnsub.length > 0 && this.ws && this.ws.readyState === WebSocket.OPEN && this.authenticated) {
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
      let set = this.topicClients.get(key);
      if (!set) {
        set = new Set();
        this.topicClients.set(key, set);
        toUpstream.push(raw);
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
        toUpstream.push(raw);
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

function toEpochNs(ts) {
  if (ts === null || ts === undefined) return null;
  if (typeof ts === 'bigint') return ts > 0n ? ts : null;
  const s = typeof ts === 'string' ? ts.trim() : String(Math.trunc(Number(ts)));
  if (!/^\d+$/.test(s)) return null;
  const n = BigInt(s);
  if (n <= 0n) return null;
  if (n > 100_000_000_000_000n) return n; // already nanoseconds
  if (n > 100_000_000_000n) return n * 1_000_000n; // milliseconds -> ns
  return n * 1_000_000_000n; // seconds -> ns
}

function toEpochMs(ts) {
  const n = Number(ts);
  if (!Number.isFinite(n) || n <= 0) return Date.now();
  // Massive v3 sip_timestamp is nanoseconds; normalize to milliseconds
  if (n > 1e14) return Math.floor(n / 1e6);
  if (n > 1e11) return Math.floor(n);
  return Math.floor(n * 1000);
}

async function fetchMassiveJson(url, apiKey) {
  const res = await fetch(url, {
    headers: {
      Authorization: `Bearer ${apiKey}`,
      Accept: 'application/json',
    },
    signal: AbortSignal.timeout(6000),
  });
  let body = null;
  try {
    body = await res.json();
  } catch {
    body = null;
  }
  return { ok: res.ok, status: res.status, body };
}

async function handleBootstrap(req, res, url) {
  const rawSymbol = (url.searchParams.get('symbol') || '').trim().toUpperCase();
  const assetClass = (url.searchParams.get('assetClass') || 'stocks').trim().toLowerCase();

  if (!SYMBOL_RE.test(rawSymbol) || !ALLOWED_CLASSES.has(assetClass)) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: false, status: 400, message: 'Invalid symbol or assetClass' }));
    return;
  }

  const rawHeaderKey = req.headers['x-feed-api-key'];
  const headerKey = typeof rawHeaderKey === 'string' ? rawHeaderKey.trim() : '';
  const apiKey = headerKey || SERVER_MASSIVE_API_KEY;
  if (!apiKey) {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        ok: false,
        status: 401,
        message: 'No market data API key configured on server or provided by client.',
      })
    );
    return;
  }

  const encSym = encodeURIComponent(rawSymbol);

  try {
    if (assetClass === 'stocks') {
      const [snapRes, quoteRes, tradeRes] = await Promise.all([
        fetchMassiveJson(
          `https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers/${encSym}`,
          apiKey
        ),
        fetchMassiveJson(
          `https://api.massive.com/v3/quotes/${encSym}?limit=1&order=desc`,
          apiKey
        ),
        fetchMassiveJson(
          `https://api.massive.com/v3/trades/${encSym}?limit=100&order=desc`,
          apiKey
        ),
      ]);

      // Surface auth/entitlement errors clearly
      if (snapRes.status === 401 || quoteRes.status === 401 || tradeRes.status === 401) {
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(
          JSON.stringify({
            ok: false,
            status: 401,
            message: 'Massive API key unauthorized (401). Check your key.',
          })
        );
        return;
      }

      const ticker = snapRes.ok && snapRes.body?.ticker ? snapRes.body.ticker : null;
      const day = ticker?.day || null;
      const hasSessionValues = Boolean(
        day &&
          (Number(day.o) > 0 ||
            Number(day.h) > 0 ||
            Number(day.l) > 0 ||
            Number(day.v) > 0)
      );
      const session = hasSessionValues
        ? {
            open: Number(day.o) || 0,
            high: Number(day.h) || 0,
            low: Number(day.l) || 0,
            close: Number(day.c) || 0,
            volume: Number(day.v) || 0,
            vwap: Number(day.vw) || 0,
          }
        : null;
      const sessionComplete = hasSessionValues;

      let quote = null;
      const qRow = quoteRes.ok && Array.isArray(quoteRes.body?.results) ? quoteRes.body.results[0] : null;
      if (qRow && (qRow.bid_price > 0 || qRow.ask_price > 0)) {
        quote = {
          bidPrice: Number(qRow.bid_price) > 0 ? Number(qRow.bid_price) : null,
          bidSize: Number(qRow.bid_size) || 0,
          askPrice: Number(qRow.ask_price) > 0 ? Number(qRow.ask_price) : null,
          askSize: Number(qRow.ask_size) || 0,
          bidExchange: Number(qRow.bid_exchange) || 0,
          askExchange: Number(qRow.ask_exchange) || 0,
          timestampMs: toEpochMs(qRow.sip_timestamp || qRow.participant_timestamp),
        };
      } else if (ticker?.lastQuote && (ticker.lastQuote.p > 0 || ticker.lastQuote.P > 0)) {
        // Snapshot lastQuote sizes are reported in round lots (100 shares)
        quote = {
          bidPrice: Number(ticker.lastQuote.p) > 0 ? Number(ticker.lastQuote.p) : null,
          bidSize: (Number(ticker.lastQuote.s) || 0) * 100,
          askPrice: Number(ticker.lastQuote.P) > 0 ? Number(ticker.lastQuote.P) : null,
          askSize: (Number(ticker.lastQuote.S) || 0) * 100,
          bidExchange: 0,
          askExchange: 0,
          timestampMs: toEpochMs(ticker.lastQuote.t),
        };
      }

      const normalizeConditions = (raw) => {
        if (!Array.isArray(raw) || raw.length === 0) return undefined;
        const clean = [];
        for (let j = 0; j < raw.length; j++) {
          const item = raw[j];
          if (typeof item === 'number' && Number.isFinite(item)) {
            clean.push(item);
          } else if (typeof item === 'string' && item.trim()) {
            const s = item.trim();
            if (/^-?\d+$/.test(s)) clean.push(Number(s));
            else clean.push(s.toUpperCase());
          }
        }
        return clean.length > 0 ? clean : undefined;
      };

      const toBootstrapTrade = ({ price, size, exchange, timestampMs, conditions }) =>
        conditions
          ? { price, size, exchange, timestampMs, conditions }
          : { price, size, exchange, timestampMs };

      const rawResults =
        tradeRes.ok && Array.isArray(tradeRes.body?.results) ? tradeRes.body.results : [];
      /** @type {Array<{ price: number; size: number; exchange: number; timestampMs: number; tsNs: bigint; conditions?: Array<number | string> }>} */
      const parsedTrades = [];
      let latestRawTsNs = null;
      for (let i = 0; i < rawResults.length; i++) {
        const t = rawResults[i];
        if (!t) continue;
        const tsNs = toEpochNs(t.sip_timestamp ?? t.participant_timestamp);
        if (tsNs !== null && (latestRawTsNs === null || tsNs > latestRawTsNs)) {
          latestRawTsNs = tsNs;
        }
        if (t.correction !== null && t.correction !== undefined && t.correction !== 0) continue;
        const price = Number(t.price) || 0;
        const size = Number(t.size) || 0;
        if (price <= 0 || size <= 0 || tsNs === null) continue;
        const conditions = normalizeConditions(t.conditions);
        parsedTrades.push({
          price,
          size,
          exchange: Number(t.exchange) || 0,
          timestampMs: Number(tsNs / 1_000_000n),
          tsNs,
          ...(conditions ? { conditions } : {}),
        });
      }

      const anchorNs = latestRawTsNs ?? BigInt(Date.now()) * 1_000_000n;
      const sessionStartNs = computeSessionStartNs(anchorNs);

      // Keep only trades belonging to the active trading session so prior-day prints never leak into VAP
      const allRawWereInSession =
        rawResults.length > 0 &&
        rawResults.every((t) => {
          const tsNs = toEpochNs(t?.sip_timestamp ?? t?.participant_timestamp);
          return tsNs === null || tsNs >= sessionStartNs;
        });

      const sessionTrades = parsedTrades
        .filter((t) => t.tsNs >= sessionStartNs)
        .reverse(); // Oldest first so VAP / lastPrice / Time & Sales replay accurately

      let trades = [];
      let vapBackfillNeeded = false;
      let vapUntilNs = null;

      if (sessionTrades.length > 0) {
        const firstTradeNs = sessionTrades[0].tsNs;
        const lastTradeNs = sessionTrades[sessionTrades.length - 1].tsNs;
        const hasEarlierTrades =
          rawResults.length >= 100 && allRawWereInSession && firstTradeNs > sessionStartNs;

        if (hasEarlierTrades) {
          vapBackfillNeeded = true;
          if (firstTradeNs < lastTradeNs) {
            // Backfill covers [sessionStartNs, firstTradeNs] inclusive; bootstrap.trades covers (firstTradeNs, lastTradeNs] strictly
            vapUntilNs = (firstTradeNs + 1n).toString();
            let trimIdx = 0;
            while (trimIdx < sessionTrades.length && sessionTrades[trimIdx].tsNs === firstTradeNs) {
              trimIdx++;
            }
            trades = sessionTrades.slice(trimIdx).map(toBootstrapTrade);
          } else {
            // All 100 trades share the exact same nanosecond; backfill strictly before it
            vapUntilNs = firstTradeNs.toString();
            trades = sessionTrades.map(toBootstrapTrade);
          }
        } else {
          trades = sessionTrades.map(toBootstrapTrade);
        }
      } else if (ticker?.lastTrade && ticker.lastTrade.p > 0 && ticker.lastTrade.s > 0) {
        const ltNs = toEpochNs(ticker.lastTrade.t);
        if (ltNs === null || ltNs >= sessionStartNs) {
          const conditions = normalizeConditions(ticker.lastTrade.c);
          trades = [
            toBootstrapTrade({
              price: Number(ticker.lastTrade.p),
              size: Number(ticker.lastTrade.s),
              exchange: Number(ticker.lastTrade.x) || 0,
              timestampMs: toEpochMs(ticker.lastTrade.t),
              conditions,
            }),
          ];
        }
      }

      if (!session && !quote && trades.length === 0) {
        const msg =
          snapRes.body?.message ||
          quoteRes.body?.message ||
          tradeRes.body?.message ||
          `No data returned for ${rawSymbol} (HTTP ${snapRes.status})`;
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ ok: false, status: snapRes.status, message: msg }));
        return;
      }

      const lastTradeMs = trades.length > 0 ? trades[trades.length - 1].timestampMs : 0;

      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          ok: true,
          symbol: rawSymbol,
          assetClass,
          quote,
          trades,
          session,
          sessionComplete,
          vapBackfillNeeded,
          vapComplete: !vapBackfillNeeded,
          vapSessionStartNs: vapBackfillNeeded ? sessionStartNs.toString() : null,
          vapUntilNs: vapBackfillNeeded ? vapUntilNs : null,
          lastTradeMs,
        })
      );
      return;
    }

    if (assetClass === 'futures') {
      const [quoteRes, tradeRes] = await Promise.all([
        fetchMassiveJson(
          `https://api.massive.com/futures/v1/quotes/${encSym}?limit=1&order=desc`,
          apiKey
        ),
        fetchMassiveJson(
          `https://api.massive.com/futures/v1/trades/${encSym}?limit=100&order=desc`,
          apiKey
        ),
      ]);

      if (quoteRes.status === 403 || tradeRes.status === 403) {
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(
          JSON.stringify({
            ok: false,
            status: 403,
            message:
              'Massive plan does not include Futures data (403). Use US equities or upgrade plan.',
          })
        );
        return;
      }

      const qRow = quoteRes.ok && Array.isArray(quoteRes.body?.results) ? quoteRes.body.results[0] : null;
      const quote =
        qRow && (qRow.bid_price > 0 || qRow.ask_price > 0)
          ? {
              bidPrice: Number(qRow.bid_price) > 0 ? Number(qRow.bid_price) : null,
              bidSize: Number(qRow.bid_size) || 0,
              askPrice: Number(qRow.ask_price) > 0 ? Number(qRow.ask_price) : null,
              askSize: Number(qRow.ask_size) || 0,
              bidExchange: 0,
              askExchange: 0,
              timestampMs: toEpochMs(qRow.timestamp || qRow.sip_timestamp),
            }
          : null;

      const trades =
        tradeRes.ok && Array.isArray(tradeRes.body?.results)
          ? tradeRes.body.results
              .map((t) => {
                const rawCond = t.conditions ?? t.condition;
                const conditions = Array.isArray(rawCond)
                  ? rawCond.filter((v) => v !== null && v !== undefined && String(v).trim() !== '')
                  : typeof rawCond === 'string' && rawCond.trim()
                    ? [rawCond.trim()]
                    : undefined;
                const tr = {
                  price: Number(t.price) || 0,
                  size: Number(t.size) || 0,
                  exchange: 0,
                  timestampMs: toEpochMs(t.timestamp || t.sip_timestamp),
                };
                if (conditions && conditions.length > 0) tr.conditions = conditions;
                return tr;
              })
              .filter((t) => t.price > 0 && t.size > 0)
              .reverse()
          : [];

      if (!quote && trades.length === 0) {
        const msg =
          quoteRes.body?.message ||
          tradeRes.body?.message ||
          `No Futures bootstrap data for ${rawSymbol} (HTTP ${quoteRes.status})`;
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ ok: false, status: quoteRes.status, message: msg }));
        return;
      }

      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          ok: true,
          symbol: rawSymbol,
          assetClass,
          quote,
          trades,
          session: null,
          sessionComplete: false,
        })
      );
      return;
    }

    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        ok: false,
        status: 400,
        message: `REST bootstrap not implemented for ${assetClass}; waiting for live stream.`,
      })
    );
  } catch (err) {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        ok: false,
        status: 502,
        message: `Bootstrap request failed: ${err?.message || String(err)}`,
      })
    );
  }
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

function sendJson(res, statusCode, payload) {
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(payload));
}

async function handleHistoricalRequest(url, res) {
  try {
    if (url.pathname === '/api/historical/availability') {
      const refresh = url.searchParams.get('refresh') === '1';
      const data = await historicalStore.getAvailability(refresh);
      sendJson(res, 200, data);
      return;
    }

    if (url.pathname === '/api/historical/validate') {
      const data = await historicalStore.validate({
        symbol: url.searchParams.get('symbol') || '',
        date: url.searchParams.get('date') || '',
        startTimeMs: url.searchParams.get('startTimeMs'),
        assetClass: url.searchParams.get('assetClass') || 'stocks',
      });
      sendJson(res, 200, data);
      return;
    }

    if (url.pathname === '/api/historical/session') {
      const windowSec = Number(url.searchParams.get('windowSec') || '60');
      const data = await historicalStore.getSession({
        symbol: url.searchParams.get('symbol') || '',
        date: url.searchParams.get('date') || '',
        startTimeMs: url.searchParams.get('startTimeMs'),
        assetClass: url.searchParams.get('assetClass') || 'stocks',
        windowSec: Number.isFinite(windowSec) ? windowSec : 60,
      });
      sendJson(res, 200, data);
      return;
    }

    if (url.pathname === '/api/historical/chunk') {
      const windowSec = Number(url.searchParams.get('windowSec') || '60');
      const data = await historicalStore.getChunk({
        symbol: url.searchParams.get('symbol') || '',
        date: url.searchParams.get('date') || '',
        fromNs: url.searchParams.get('fromNs'),
        windowSec: Number.isFinite(windowSec) ? windowSec : 60,
      });
      sendJson(res, data.ok ? 200 : data.status || 400, data);
      return;
    }

    sendJson(res, 404, { ok: false, message: 'Unknown historical endpoint' });
  } catch (err) {
    console.error('[historical]', url.pathname, err?.message || err);
    sendJson(res, 502, {
      ok: false,
      message: `Historical data error: ${err?.message || String(err)}`,
    });
  }
}

async function handleVapBackfill(req, res, url) {
  const rawSymbol = (url.searchParams.get('symbol') || '').trim().toUpperCase();
  const assetClass = (url.searchParams.get('assetClass') || 'stocks').trim().toLowerCase();
  const sessionStartNs = url.searchParams.get('sessionStartNs') || '';
  const untilNs = url.searchParams.get('untilNs') || '';

  if (!SYMBOL_RE.test(rawSymbol) || assetClass !== 'stocks') {
    sendJson(res, 400, {
      ok: false,
      status: 400,
      message: 'Live VAP backfill supports valid US equity symbols only.',
    });
    return;
  }

  let startNs;
  let endNs;
  try {
    startNs = BigInt(sessionStartNs);
    endNs = BigInt(untilNs);
  } catch {
    sendJson(res, 400, { ok: false, status: 400, message: 'Invalid sessionStartNs or untilNs.' });
    return;
  }
  if (endNs <= startNs) {
    sendJson(res, 400, { ok: false, status: 400, message: 'untilNs must be greater than sessionStartNs.' });
    return;
  }

  const rawHeaderKey = req.headers['x-feed-api-key'];
  const headerKey = typeof rawHeaderKey === 'string' ? rawHeaderKey.trim() : '';
  const apiKey = headerKey || SERVER_MASSIVE_API_KEY;
  if (!apiKey) {
    sendJson(res, 200, {
      ok: false,
      status: 401,
      message: 'No market data API key configured on server or provided by client.',
    });
    return;
  }

  const abortCtrl = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) {
      abortCtrl.abort();
    }
  });

  try {
    const result = await liveVapBackfiller.backfill({
      symbol: rawSymbol,
      apiKey,
      sessionStartNs: startNs,
      untilNs: endNs,
      signal: abortCtrl.signal,
    });
    if (abortCtrl.signal.aborted || res.writableEnded) return;
    sendJson(res, result.ok ? 200 : result.status === 401 || result.status === 403 ? 200 : 502, result);
  } catch (err) {
    if (abortCtrl.signal.aborted || res.writableEnded) return;
    console.error('[vap-backfill]', rawSymbol, err?.message || err);
    sendJson(res, 502, {
      ok: false,
      status: 502,
      message: `Live VAP backfill failed: ${err?.message || String(err)}`,
    });
  }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);

  if (url.pathname === '/api/health') {
    sendJson(res, 200, {
      ok: true,
      providers: {
        massive: Boolean(SERVER_MASSIVE_API_KEY),
      },
      historical: {
        configured: Boolean(historicalStore.storageUri),
        storageUri: historicalStore.storageUri,
      },
    });
    return;
  }

  if (url.pathname === '/api/bootstrap' && req.method === 'GET') {
    void handleBootstrap(req, res, url);
    return;
  }

  if (url.pathname === '/api/vap-backfill' && req.method === 'GET') {
    void handleVapBackfill(req, res, url);
    return;
  }

  if (url.pathname.startsWith('/api/historical/') && req.method === 'GET') {
    void handleHistoricalRequest(url, res);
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
  if (url.pathname !== '/ws/feed') {
    socket.destroy();
    return;
  }

  const provider = (url.searchParams.get('provider') || 'massive').toLowerCase();
  if (provider !== 'massive') {
    socket.destroy();
    return;
  }

  const upstreamUrl = resolveUpstreamUrl(request.url || '/ws/feed');
  if (!upstreamUrl) {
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

    // Immediately inform browser that the relay socket is open
    clientWs.send(
      JSON.stringify([{ ev: 'status', status: 'connected', message: 'Connected to relay' }])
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
                message: 'Missing market data API key',
              },
            ])
          );
          return;
        }

        clearTimeout(authTimer);
        const hubKey = `${upstreamUrl}::${hashKey(effectiveKey)}`;
        if (attachedHub && attachedHub.hubKey !== hubKey) {
          const oldHub = attachedHub;
          oldHub.removeClient(clientWs, () => upstreamHubs.delete(oldHub.hubKey));
          attachedHub = null;
        }

        if (!attachedHub) {
          let hub = upstreamHubs.get(hubKey);
          if (!hub) {
            hub = new UpstreamHub(hubKey, upstreamUrl, effectiveKey);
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
  console.log(`Price Ladder Viewer listening at http://localhost:${PORT}`);
});
