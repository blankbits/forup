import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import {
  AUTH_TIMEOUT_MS,
  IDLE_CLOSE_MS,
  WS_HEARTBEAT_MS,
  attachRelayWebSocketServer,
  createUpstreamHubFactory,
  installGracefulShutdown,
  parseRequestUrl,
  sendJson,
  serveStaticFile,
  startWsHeartbeat,
} from 'forup-node-lake/server';
import { createHistoricalStore } from './historicalStore.js';
import {
  MAX_VAP_BACKFILL_SPAN_NS,
  computeSessionStartNs,
  createLiveVapBackfiller,
} from './liveVapBackfill.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const DIST_DIR = path.join(__dirname, 'dist');

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.K_SERVICE ? '0.0.0.0' : '127.0.0.1';
const SERVER_MASSIVE_API_KEY = (process.env.MASSIVE_API_KEY || '').trim();
const MASSIVE_API_BASE_URL = (process.env.MASSIVE_API_BASE_URL || 'https://api.massive.com').replace(
  /\/+$/,
  ''
);
const MASSIVE_WS_BASE_URL = (process.env.MASSIVE_WS_BASE_URL || '').replace(/\/+$/, '');
const BASE_EXCLUDED_TRADE_CONDITIONS = new Set([15, 16, 38, 42, 43, 44, 46, 48, 49, 50, 51, 54]);
const NBBO_EXCLUDED_QUOTE_CONDITIONS = new Set([
  -1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15, 18, 19, 20, 21, 22, 23, 25, 26, 27, 28, 29, 30,
  31, 32, 35, 36, 37, 38, 39, 43, 71, 80, 84, 89, 90, 91, 92,
]);
const US_EQUITY_ROUND_LOT_SIZE = 100;
const historicalStore = createHistoricalStore();
const liveVapBackfiller = createLiveVapBackfiller();

const ALLOWED_CLASSES = new Set(['stocks', 'futures', 'options', 'crypto', 'forex']);
const UNSUPPORTED_FEED_CLASSES = new Set(['bonds', 'indices']);
const ALLOWED_EXCHANGES = new Set(['', 'cme', 'cbot', 'comex', 'nymex']);
const SYMBOL_RE = /^[A-Z0-9.:/_-]{1,32}$/;

function resolveUpstreamUrl(reqUrl) {
  const parsed = new URL(reqUrl, 'http://localhost');
  const assetClass = (parsed.searchParams.get('assetClass') || 'stocks').trim().toLowerCase();
  const feed = parsed.searchParams.get('feed') === 'delayed' ? 'delayed' : 'realtime';
  const exchange = (parsed.searchParams.get('exchange') || '').toLowerCase();

  if (!ALLOWED_CLASSES.has(assetClass)) return null;
  if (!ALLOWED_EXCHANGES.has(exchange)) return null;

  const host =
    MASSIVE_WS_BASE_URL ||
    (feed === 'delayed' ? 'wss://delayed.massive.com' : 'wss://socket.massive.com');
  if (assetClass === 'futures' && exchange) {
    return `${host}/${exchange}/${assetClass}`;
  }
  return `${host}/${assetClass}`;
}

/**
 * Determine which subscription topic keys match an incoming Massive event object.
 */
function getEventTopicKeys(msg) {
  const ev = typeof msg.ev === 'string' ? msg.ev.toUpperCase() : '';
  if (!ev) return [];
  const rawSym = String(
    msg.sym ?? msg.pair ?? (typeof msg.p === 'string' ? msg.p : null) ?? msg.symbol ?? ''
  ).toUpperCase();
  if (!rawSym) return [];
  const keys = [`${ev}.${rawSym}`, `${ev}.*`];
  if (rawSym.includes('/')) {
    keys.push(`${ev}.${rawSym.replace('/', '-')}`);
  } else if (rawSym.includes('-')) {
    keys.push(`${ev}.${rawSym.replace('-', '/')}`);
  }
  return keys;
}

const LADDER_TOPIC_RE = /^(Q|T|XQ|XT|C)\.[A-Z0-9.:/_-]{1,32}$/;

const { getOrCreateHub, destroyAllHubs } = createUpstreamHubFactory({
  WebSocket,
  idleCloseMs: IDLE_CLOSE_MS,
  authTimeoutMs: AUTH_TIMEOUT_MS,
  getEventTopicKeys,
  allowTopic: (key) => LADDER_TOPIC_RE.test(key),
});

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
  if (typeof ts === 'string' && /^\d+$/.test(ts.trim())) {
    const s = ts.trim();
    if (s.length >= 16) return Number(BigInt(s) / 1_000_000n);
  }
  const n = Number(ts);
  if (!Number.isFinite(n) || n <= 0) return Date.now();
  // Massive v3 sip_timestamp is nanoseconds; normalize to milliseconds
  if (n > 1e14) return Math.floor(n / 1e6);
  if (n > 1e11) return Math.floor(n);
  return Math.floor(n * 1000);
}

const EXACT_INT_TIMESTAMP_KEYS = new Set(['sip_timestamp', 'participant_timestamp', 't']);

async function fetchMassiveJson(url, apiKey, signal) {
  const timeoutSig = AbortSignal.timeout(6000);
  const fetchSignal = signal ? AbortSignal.any([signal, timeoutSig]) : timeoutSig;
  const res = await fetch(url, {
    headers: {
      Authorization: `Bearer ${apiKey}`,
      Accept: 'application/json',
    },
    signal: fetchSignal,
  });
  let body = null;
  try {
    const raw = await res.text();
    body = JSON.parse(raw, (key, value, ctx) => {
      if (
        typeof value === 'number' &&
        EXACT_INT_TIMESTAMP_KEYS.has(key) &&
        ctx?.source &&
        /^\d{16,}$/.test(ctx.source)
      ) {
        return ctx.source;
      }
      return value;
    });
  } catch {
    body = null;
  }
  return { ok: res.ok, status: res.status, body };
}

function normalizeConditions(raw) {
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
}

async function handleBootstrap(req, res, url) {
  const rawSymbol = (url.searchParams.get('symbol') || '').trim().toUpperCase();
  const assetClass = (url.searchParams.get('assetClass') || 'stocks').trim().toLowerCase();

  if (UNSUPPORTED_FEED_CLASSES.has(assetClass)) {
    sendJson(res, 400, {
      ok: false,
      status: 400,
      message: 'Bonds and Indices are not supported on the Massive live feed.',
    });
    return;
  }

  if (!SYMBOL_RE.test(rawSymbol) || !ALLOWED_CLASSES.has(assetClass)) {
    sendJson(res, 400, { ok: false, status: 400, message: 'Invalid symbol or assetClass' });
    return;
  }

  if (assetClass === 'options' || assetClass === 'crypto' || assetClass === 'forex') {
    sendJson(res, 200, {
      ok: true,
      supported: false,
      symbol: rawSymbol,
      assetClass,
      message:
        'Live REST bootstrap is not available for this asset class; streaming live WebSocket ticks.',
    });
    return;
  }

  const apiKey = SERVER_MASSIVE_API_KEY;
  if (!apiKey) {
    sendJson(res, 401, {
      ok: false,
      status: 401,
      message: 'MASSIVE_API_KEY is not configured on the server.',
    });
    return;
  }

  const abortCtrl = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) abortCtrl.abort();
  });

  const encSym = encodeURIComponent(rawSymbol);

  try {
    if (assetClass === 'stocks') {
      const [snapRes, quoteRes, tradeRes] = await Promise.all([
        fetchMassiveJson(
          `${MASSIVE_API_BASE_URL}/v2/snapshot/locale/us/markets/stocks/tickers/${encSym}`,
          apiKey,
          abortCtrl.signal
        ),
        fetchMassiveJson(
          `${MASSIVE_API_BASE_URL}/v3/quotes/${encSym}?limit=1&order=desc`,
          apiKey,
          abortCtrl.signal
        ),
        fetchMassiveJson(
          `${MASSIVE_API_BASE_URL}/v3/trades/${encSym}?limit=100&order=desc`,
          apiKey,
          abortCtrl.signal
        ),
      ]);
      if (abortCtrl.signal.aborted || res.writableEnded) return;

      const statuses = [snapRes.status, quoteRes.status, tradeRes.status];
      if (statuses.includes(401)) {
        sendJson(res, 401, {
          ok: false,
          status: 401,
          message: 'Massive API key unauthorized (401). Check your key.',
        });
        return;
      }
      if (statuses.includes(403)) {
        sendJson(res, 403, {
          ok: false,
          status: 403,
          message: 'Massive plan does not permit access to this US equities endpoint (403).',
        });
        return;
      }
      if (statuses.includes(429)) {
        sendJson(res, 429, {
          ok: false,
          status: 429,
          message: 'Massive API rate limit exceeded (429). Please retry shortly.',
        });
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
      const qResults =
        quoteRes.ok && Array.isArray(quoteRes.body?.results) ? quoteRes.body.results : null;
      const qRow = qResults && qResults.length > 0 ? qResults[0] : null;
      if (qRow) {
        const bp = Number(qRow.bid_price);
        const ap = Number(qRow.ask_price);
        const qCondExcluded =
          Array.isArray(qRow.conditions) &&
          qRow.conditions.some((c) => NBBO_EXCLUDED_QUOTE_CONDITIONS.has(Number(c)));
        const crossed = Number.isFinite(bp) && Number.isFinite(ap) && bp > 0 && ap > 0 && bp > ap;
        if (!qCondExcluded && !crossed && (bp > 0 || ap > 0)) {
          // US equities SIP quotes report sizes in round lots (100 shares); trades are exact shares.
          quote = {
            bidPrice: Number.isFinite(bp) && bp > 0 ? bp : null,
            bidSize: (Number(qRow.bid_size) || 0) * US_EQUITY_ROUND_LOT_SIZE,
            askPrice: Number.isFinite(ap) && ap > 0 ? ap : null,
            askSize: (Number(qRow.ask_size) || 0) * US_EQUITY_ROUND_LOT_SIZE,
            bidExchange: Number(qRow.bid_exchange) || 0,
            askExchange: Number(qRow.ask_exchange) || 0,
            timestampMs: toEpochMs(qRow.sip_timestamp || qRow.participant_timestamp),
          };
        }
      } else if (ticker?.lastQuote && (ticker.lastQuote.p > 0 || ticker.lastQuote.P > 0)) {
        const bp = Number(ticker.lastQuote.p);
        const ap = Number(ticker.lastQuote.P);
        const crossed = Number.isFinite(bp) && Number.isFinite(ap) && bp > 0 && ap > 0 && bp > ap;
        if (!crossed) {
          quote = {
            bidPrice: Number.isFinite(bp) && bp > 0 ? bp : null,
            bidSize: (Number(ticker.lastQuote.s) || 0) * US_EQUITY_ROUND_LOT_SIZE,
            askPrice: Number.isFinite(ap) && ap > 0 ? ap : null,
            askSize: (Number(ticker.lastQuote.S) || 0) * US_EQUITY_ROUND_LOT_SIZE,
            bidExchange: 0,
            askExchange: 0,
            timestampMs: toEpochMs(ticker.lastQuote.t),
          };
        }
      }

      const toBootstrapTrade = ({ price, size, exchange, timestampMs, conditions }) =>
        conditions
          ? { price, size, exchange, timestampMs, conditions }
          : { price, size, exchange, timestampMs };

      const rawResults =
        tradeRes.ok && Array.isArray(tradeRes.body?.results) ? tradeRes.body.results : [];
      const parsedTrades = [];
      let latestRawTsNs = null;
      for (let i = 0; i < rawResults.length; i++) {
        const t = rawResults[i];
        if (!t) continue;
        const tsNs = toEpochNs(t.sip_timestamp ?? t.participant_timestamp);
        if (tsNs !== null && (latestRawTsNs === null || tsNs > latestRawTsNs)) {
          latestRawTsNs = tsNs;
        }
        if (
          t.correction !== null &&
          t.correction !== undefined &&
          t.correction !== 0 &&
          t.correction !== 1
        ) {
          continue;
        }
        const conditions = normalizeConditions(t.conditions);
        if (conditions && conditions.some((c) => BASE_EXCLUDED_TRADE_CONDITIONS.has(Number(c)))) {
          continue;
        }
        const price = Number(t.price) || 0;
        const size = Number(t.size) || 0;
        if (!Number.isFinite(price) || !Number.isFinite(size) || price <= 0 || size <= 0 || tsNs === null) continue;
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

      const allRawWereInSession =
        rawResults.length > 0 &&
        rawResults.every((t) => {
          const tsNs = toEpochNs(t?.sip_timestamp ?? t?.participant_timestamp);
          return tsNs === null || tsNs >= sessionStartNs;
        });

      const sessionTrades = parsedTrades
        .filter((t) => t.tsNs >= sessionStartNs)
        .reverse();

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
            vapUntilNs = (firstTradeNs + 1n).toString();
            let trimIdx = 0;
            while (trimIdx < sessionTrades.length && sessionTrades[trimIdx].tsNs === firstTradeNs) {
              trimIdx++;
            }
            trades = sessionTrades.slice(trimIdx).map(toBootstrapTrade);
          } else {
            vapUntilNs = firstTradeNs.toString();
            trades = sessionTrades.map(toBootstrapTrade);
          }
        } else {
          trades = sessionTrades.map(toBootstrapTrade);
        }
      } else if (ticker?.lastTrade && ticker.lastTrade.p > 0 && ticker.lastTrade.s > 0) {
        const ltNs = toEpochNs(ticker.lastTrade.t);
        const conditions = normalizeConditions(ticker.lastTrade.c);
        const ltExcluded =
          conditions && conditions.some((c) => BASE_EXCLUDED_TRADE_CONDITIONS.has(Number(c)));
        if (!ltExcluded && (ltNs === null || ltNs >= sessionStartNs)) {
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
        const upstreamStatus = snapRes.status >= 400 ? snapRes.status : 404;
        const msg =
          snapRes.body?.message ||
          quoteRes.body?.message ||
          tradeRes.body?.message ||
          `No data returned for ${rawSymbol} (HTTP ${snapRes.status})`;
        sendJson(res, upstreamStatus, { ok: false, status: snapRes.status, message: msg });
        return;
      }

      const lastTradeMs = trades.length > 0 ? trades[trades.length - 1].timestampMs : 0;

      sendJson(res, 200, {
        ok: true,
        symbol: rawSymbol,
        assetClass,
        quote,
        trades,
        session,
        sessionComplete,
        vapBackfillNeeded,
        vapComplete: Boolean(tradeRes.ok && !vapBackfillNeeded),
        vapSessionStartNs: vapBackfillNeeded ? sessionStartNs.toString() : null,
        vapUntilNs: vapBackfillNeeded ? vapUntilNs : null,
        lastTradeMs,
      });
      return;
    }

    if (assetClass === 'futures') {
      const [quoteRes, tradeRes] = await Promise.all([
        fetchMassiveJson(
          `${MASSIVE_API_BASE_URL}/futures/v1/quotes/${encSym}?limit=1&order=desc`,
          apiKey,
          abortCtrl.signal
        ),
        fetchMassiveJson(
          `${MASSIVE_API_BASE_URL}/futures/v1/trades/${encSym}?limit=100&order=desc`,
          apiKey,
          abortCtrl.signal
        ),
      ]);
      if (abortCtrl.signal.aborted || res.writableEnded) return;

      const futStatuses = [quoteRes.status, tradeRes.status];
      if (futStatuses.includes(401)) {
        sendJson(res, 401, {
          ok: false,
          status: 401,
          message: 'Massive API key unauthorized (401). Check your key.',
        });
        return;
      }
      if (futStatuses.includes(403)) {
        sendJson(res, 403, {
          ok: false,
          status: 403,
          message:
            'Massive plan does not include Futures data (403). Use US equities or upgrade plan.',
        });
        return;
      }
      if (futStatuses.includes(429)) {
        sendJson(res, 429, {
          ok: false,
          status: 429,
          message: 'Massive API rate limit exceeded (429). Please retry shortly.',
        });
        return;
      }

      const qRow =
        quoteRes.ok && Array.isArray(quoteRes.body?.results) ? quoteRes.body.results[0] : null;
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
        const upstreamStatus = quoteRes.status >= 400 ? quoteRes.status : 404;
        const msg =
          quoteRes.body?.message ||
          tradeRes.body?.message ||
          `No Futures bootstrap data for ${rawSymbol} (HTTP ${quoteRes.status})`;
        sendJson(res, upstreamStatus, { ok: false, status: quoteRes.status, message: msg });
        return;
      }

      sendJson(res, 200, {
        ok: true,
        symbol: rawSymbol,
        assetClass,
        quote,
        trades,
        session: null,
        sessionComplete: false,
      });
      return;
    }

    sendJson(res, 400, {
      ok: false,
      status: 400,
      message: `REST bootstrap not implemented for ${assetClass}.`,
    });
  } catch (err) {
    if (abortCtrl.signal.aborted || res.writableEnded) return;
    console.error('[bootstrap]', rawSymbol, err?.message || err);
    sendJson(res, 502, {
      ok: false,
      status: 502,
      message: 'Bootstrap request failed due to an upstream error.',
    });
  }
}

async function handleHistoricalRequest(url, res) {
  const abortCtrl = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) abortCtrl.abort();
  });
  try {
    if (url.pathname === '/api/historical/availability') {
      const refresh = url.searchParams.get('refresh') === '1';
      const data = await historicalStore.getAvailability(refresh);
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      sendJson(res, 200, data);
      return;
    }

    if (url.pathname === '/api/historical/validate') {
      const data = await historicalStore.validate({
        symbol: url.searchParams.get('symbol') || '',
        date: url.searchParams.get('date') || '',
        startTimeMs: url.searchParams.get('startTimeMs'),
        assetClass: url.searchParams.get('assetClass') || 'stocks',
        signal: abortCtrl.signal,
      });
      if (abortCtrl.signal.aborted || res.writableEnded) return;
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
        signal: abortCtrl.signal,
      });
      if (abortCtrl.signal.aborted || res.writableEnded) return;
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
        signal: abortCtrl.signal,
      });
      if (abortCtrl.signal.aborted || res.writableEnded) return;
      sendJson(res, data.ok ? 200 : data.status || 400, data);
      return;
    }

    sendJson(res, 404, { ok: false, message: 'Unknown historical endpoint' });
  } catch (err) {
    if (abortCtrl.signal.aborted || res.writableEnded) return;
    console.error('[historical]', url.pathname, err?.message || err);
    sendJson(res, 502, {
      ok: false,
      message: 'Historical data service error.',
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
    sendJson(res, 400, {
      ok: false,
      status: 400,
      message: 'untilNs must be greater than sessionStartNs.',
    });
    return;
  }
  if (endNs - startNs > MAX_VAP_BACKFILL_SPAN_NS) {
    sendJson(res, 400, {
      ok: false,
      status: 400,
      message: 'Live VAP backfill window exceeds maximum 36 hours.',
    });
    return;
  }

  const apiKey = SERVER_MASSIVE_API_KEY;
  if (!apiKey) {
    sendJson(res, 401, {
      ok: false,
      status: 401,
      message: 'MASSIVE_API_KEY is not configured on the server.',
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
    sendJson(
      res,
      result.ok
        ? 200
        : result.status === 400 ||
            result.status === 401 ||
            result.status === 403 ||
            result.status === 429
          ? result.status
          : 502,
      result
    );
  } catch (err) {
    if (abortCtrl.signal.aborted || res.writableEnded) return;
    console.error('[vap-backfill]', rawSymbol, err?.message || err);
    sendJson(res, 502, {
      ok: false,
      status: 502,
      message: 'Live VAP backfill failed due to an upstream error.',
    });
  }
}

const server = http.createServer((req, res) => {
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
      service: 'price-ladder-viewer',
      providers: {
        massive: Boolean(SERVER_MASSIVE_API_KEY),
      },
      historical: {
        configured: Boolean(historicalStore.storageUri),
        storageBackend: String(historicalStore.storageUri || '').startsWith('gs://')
          ? 'gcs'
          : 'local',
      },
    });
    return;
  }

  if (url.pathname === '/api/bootstrap') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    void handleBootstrap(req, res, url);
    return;
  }

  if (url.pathname === '/api/vap-backfill') {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    void handleVapBackfill(req, res, url);
    return;
  }

  if (url.pathname.startsWith('/api/historical/')) {
    if (req.method !== 'GET') {
      sendJson(res, 405, { ok: false, message: 'Method not allowed' }, { Allow: 'GET' });
      return;
    }
    void handleHistoricalRequest(url, res);
    return;
  }

  if (url.pathname.startsWith('/api/')) {
    sendJson(res, 404, { ok: false, message: `Unknown API route: ${url.pathname}` });
    return;
  }

  void serveStaticFile(req, res, DIST_DIR).catch((err) => {
    console.error('[price-ladder-viewer] static serve error:', err);
    if (!res.headersSent) {
      res.writeHead(500, { 'X-Content-Type-Options': 'nosniff' });
      res.end('Internal Server Error');
    }
  });
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
const heartbeatInterval = startWsHeartbeat(wss, WS_HEARTBEAT_MS);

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
    if (parsed.pathname !== '/ws/feed') return null;
    const provider = (parsed.searchParams.get('provider') || 'massive').toLowerCase();
    if (provider !== 'massive') return null;
    return resolveUpstreamUrl(rawUrl || '/ws/feed');
  },
  getOrCreateHub,
  serverApiKey: SERVER_MASSIVE_API_KEY,
  authTimeoutMs: AUTH_TIMEOUT_MS,
});

installGracefulShutdown({
  server,
  wss,
  heartbeatInterval,
  onCleanup: () => {
    destroyAllHubs();
    return historicalStore.close();
  },
  label: 'price-ladder-viewer',
});

server.listen(PORT, HOST, () => {
  console.log(`Price Ladder Viewer listening at http://${HOST}:${PORT}`);
});
