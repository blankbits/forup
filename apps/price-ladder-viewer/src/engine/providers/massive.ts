import type {
  AssetClass,
  FeedSourceMode,
  NormalizedDepthLevel,
  NormalizedMarketEvent,
} from '../../types/market';
import { isCrossedOrStubQuote } from '../quoteSanitizer';
import { parseConditionList } from '../tradeConditions';

const BASE_EXCLUDED_TRADE_CONDITIONS = new Set([15, 16, 38, 42, 43, 44, 46, 48, 49, 50, 51, 54]);
const NBBO_EXCLUDED_QUOTE_CONDITIONS = new Set([
  -1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15, 18, 19, 20, 21, 22, 23, 25, 26, 27, 28, 29, 30,
  31, 32, 35, 36, 37, 38, 39, 43, 71, 80, 84, 89, 90, 91, 92,
]);

export function getMassiveWsUrl(
  assetClass: AssetClass,
  mode: FeedSourceMode,
  customWsUrl = '',
  futuresExchange: '' | 'cme' | 'cbot' | 'comex' | 'nymex' = ''
): string {
  if (mode === 'custom-ws' && customWsUrl.trim()) {
    return customWsUrl.trim();
  }
  const host =
    mode === 'massive-delayed' ? 'wss://delayed.massive.com' : 'wss://socket.massive.com';
  const cluster = assetClass === 'stocks' ? 'stocks' : assetClass;
  if (assetClass === 'futures' && futuresExchange) {
    return `${host}/${futuresExchange}/${cluster}`;
  }
  return `${host}/${cluster}`;
}

export function buildMassiveSubscribeParams(assetClass: AssetClass, symbols: string[]): string {
  const unique = Array.from(new Set(symbols.map((s) => s.trim().toUpperCase()).filter(Boolean)));
  const topics: string[] = [];
  for (const sym of unique) {
    switch (assetClass) {
      case 'stocks':
      case 'futures':
      case 'options':
        topics.push(`Q.${sym}`, `T.${sym}`);
        break;
      case 'crypto':
        topics.push(`XQ.${sym}`, `XT.${sym}`);
        break;
      case 'forex': {
        const fxSym = sym.includes('/') ? sym : sym.replace('-', '/');
        topics.push(`C.${fxSym}`);
        break;
      }
      default:
        topics.push(`Q.${sym}`, `T.${sym}`);
        break;
    }
  }
  return topics.join(',');
}

function toFiniteNumber(v: unknown): number | null {
  if (typeof v === 'number' && Number.isFinite(v)) return v;
  return null;
}

function normalizeLevels(raw: unknown): NormalizedDepthLevel[] {
  if (!Array.isArray(raw)) return [];
  const out: NormalizedDepthLevel[] = [];
  for (let i = 0; i < raw.length; i++) {
    const entry = raw[i];
    if (Array.isArray(entry) && entry.length >= 2) {
      const price = Number(entry[0]);
      const size = Number(entry[1]);
      if (Number.isFinite(price) && Number.isFinite(size)) {
        out.push({
          price,
          size,
          orderCount: entry.length >= 3 ? Number(entry[2]) || undefined : undefined,
        });
      }
    } else if (entry && typeof entry === 'object') {
      const obj = entry as Record<string, unknown>;
      const price = Number(obj.price ?? obj.p);
      const size = Number(obj.size ?? obj.s ?? obj.q);
      if (Number.isFinite(price) && Number.isFinite(size)) {
        out.push({
          price,
          size,
          orderCount: obj.count != null ? Number(obj.count) : undefined,
        });
      }
    }
  }
  return out;
}

/**
 * Parse a raw Massive WebSocket JSON string (array of messages or single object)
 * into asset-class-agnostic normalized market events.
 */
export function parseMassivePayload(
  rawText: string,
  receivedAtMs: number,
  assetClass?: AssetClass
): NormalizedMarketEvent[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText);
  } catch {
    return [];
  }

  const items = Array.isArray(parsed) ? parsed : [parsed];
  const out: NormalizedMarketEvent[] = [];
  // US equities SIP quotes report sizes in round lots (100 shares); trades are exact shares.
  const quoteLotMultiplier = assetClass === 'stocks' ? 100 : 1;

  for (let i = 0; i < items.length; i++) {
    const msg = items[i] as Record<string, unknown> | null;
    if (!msg || typeof msg !== 'object') continue;
    const ev = msg.ev;
    if (typeof ev !== 'string') continue;

    if (ev === 'status') {
      out.push({
        kind: 'status',
        status: String(msg.status ?? ''),
        message: String(msg.message ?? ''),
      });
      continue;
    }

    // Stocks, Futures, Options NBBO/BBO Quote
    if (ev === 'Q') {
      const sym = String(msg.sym ?? '').toUpperCase();
      if (!sym) continue;
      const bp = toFiniteNumber(msg.bp);
      const ap = toFiniteNumber(msg.ap);
      const bs = (toFiniteNumber(msg.bs) ?? 0) * quoteLotMultiplier;
      const as = (toFiniteNumber(msg.as) ?? 0) * quoteLotMultiplier;
      const t = toFiniteNumber(msg.t) ?? receivedAtMs;
      const pt = toFiniteNumber(msg.pt) ?? toFiniteNumber(msg.bt) ?? toFiniteNumber(msg.at) ?? t;
      const rawQConds = parseConditionList(msg.c ?? msg.conditions);
      const qExcluded =
        assetClass === 'stocks' &&
        Boolean(rawQConds?.some((c) => NBBO_EXCLUDED_QUOTE_CONDITIONS.has(Number(c))));
      const crossedOrStub = isCrossedOrStubQuote(bp, ap);
      if (qExcluded || crossedOrStub) {
        out.push({
          kind: 'quote',
          symbol: sym,
          bidPrice: null,
          bidSize: 0,
          askPrice: null,
          askSize: 0,
          bidExchange: 0,
          askExchange: 0,
          timestampMs: t,
          exchangeTimestampMs: pt,
          receivedAtMs,
        });
        continue;
      }
      out.push({
        kind: 'quote',
        symbol: sym,
        bidPrice: bp !== null && bp > 0 ? bp : null,
        bidSize: bp !== null && bp > 0 ? bs : 0,
        askPrice: ap !== null && ap > 0 ? ap : null,
        askSize: ap !== null && ap > 0 ? as : 0,
        bidExchange: toFiniteNumber(msg.bx) ?? 0,
        askExchange: toFiniteNumber(msg.ax) ?? 0,
        timestampMs: t,
        exchangeTimestampMs: pt,
        receivedAtMs,
      });
      continue;
    }

    // Crypto Quote
    if (ev === 'XQ') {
      const sym = String(msg.pair ?? msg.sym ?? '').toUpperCase();
      if (!sym) continue;
      const bp = toFiniteNumber(msg.bp);
      const ap = toFiniteNumber(msg.ap);
      const t = toFiniteNumber(msg.t) ?? receivedAtMs;
      if (isCrossedOrStubQuote(bp, ap)) continue;
      out.push({
        kind: 'quote',
        symbol: sym,
        bidPrice: bp !== null && bp > 0 ? bp : null,
        bidSize: toFiniteNumber(msg.bs) ?? 0,
        askPrice: ap !== null && ap > 0 ? ap : null,
        askSize: toFiniteNumber(msg.as) ?? 0,
        bidExchange: toFiniteNumber(msg.x) ?? 0,
        askExchange: toFiniteNumber(msg.x) ?? 0,
        timestampMs: t,
        exchangeTimestampMs: t,
        receivedAtMs,
      });
      continue;
    }

    // Forex Quote (Massive C events omit quote size; do not fabricate depth)
    if (ev === 'C') {
      const rawPair = String(msg.p ?? msg.pair ?? '').toUpperCase();
      if (!rawPair) continue;
      const sym = rawPair.replace('/', '-');
      const bp = toFiniteNumber(msg.b);
      const ap = toFiniteNumber(msg.a);
      const t = toFiniteNumber(msg.t) ?? receivedAtMs;
      if (isCrossedOrStubQuote(bp, ap)) continue;
      out.push({
        kind: 'quote',
        symbol: sym,
        bidPrice: bp !== null && bp > 0 ? bp : null,
        bidSize: 0,
        askPrice: ap !== null && ap > 0 ? ap : null,
        askSize: 0,
        bidExchange: toFiniteNumber(msg.x) ?? 0,
        askExchange: toFiniteNumber(msg.x) ?? 0,
        timestampMs: t,
        exchangeTimestampMs: t,
        receivedAtMs,
      });
      continue;
    }

    // Stocks, Futures, Options Trade
    if (ev === 'T') {
      const sym = String(msg.sym ?? '').toUpperCase();
      const price = toFiniteNumber(msg.p);
      const size = toFiniteNumber(msg.s);
      if (!sym || price === null || size === null || price <= 0 || size <= 0) continue;
      const conditions = parseConditionList(msg.c);
      if (
        assetClass === 'stocks' &&
        conditions?.some((c) => BASE_EXCLUDED_TRADE_CONDITIONS.has(Number(c)))
      ) {
        continue;
      }
      const t = toFiniteNumber(msg.t) ?? receivedAtMs;
      const pt = toFiniteNumber(msg.pt) ?? t;
      out.push({
        kind: 'trade',
        symbol: sym,
        price,
        size,
        exchange: toFiniteNumber(msg.x) ?? 0,
        sideHint: 0,
        ...(conditions ? { conditions } : {}),
        timestampMs: t,
        exchangeTimestampMs: pt,
        receivedAtMs,
      });
      continue;
    }

    // Crypto Trade
    if (ev === 'XT') {
      const sym = String(msg.pair ?? msg.sym ?? '').toUpperCase();
      const price = toFiniteNumber(msg.p);
      const size = toFiniteNumber(msg.s);
      if (!sym || price === null || size === null || price <= 0 || size <= 0) continue;
      let sideHint: -1 | 0 | 1 = 0;
      if (Array.isArray(msg.c)) {
        if (msg.c.includes(2)) sideHint = 1;
        else if (msg.c.includes(1)) sideHint = -1;
      }
      const t = toFiniteNumber(msg.t) ?? receivedAtMs;
      out.push({
        kind: 'trade',
        symbol: sym,
        price,
        size,
        exchange: toFiniteNumber(msg.x) ?? 0,
        sideHint,
        timestampMs: t,
        exchangeTimestampMs: t,
        receivedAtMs,
      });
      continue;
    }

    // Optional L2 / Market-by-Price extension for custom WebSocket relays or future L2 feeds
    if (ev === 'L2' || ev === 'book' || ev === 'depth') {
      const sym = String(msg.sym ?? msg.symbol ?? msg.pair ?? '').toUpperCase();
      if (!sym) continue;
      const t = toFiniteNumber(msg.t) ?? receivedAtMs;
      out.push({
        kind: 'depth',
        symbol: sym,
        snapshot: Boolean(msg.snapshot ?? msg.type === 'snapshot'),
        bids: normalizeLevels(msg.bids ?? msg.b),
        asks: normalizeLevels(msg.asks ?? msg.a),
        timestampMs: t,
        receivedAtMs,
      });
    }
  }

  return out;
}
