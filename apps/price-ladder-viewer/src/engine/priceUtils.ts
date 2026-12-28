import {
  DEFAULT_TIME_ZONE,
  formatCompactNumber,
  isValidTimeZone,
} from 'forup-node-lake/browser';
import type {
  AssetClass,
  FeedSourceMode,
  InstrumentSpec,
  KnownAssetClass,
  PriceFormat,
} from '../types/market';

export { DEFAULT_TIME_ZONE, formatCompactNumber, isValidTimeZone };

export const ASSET_CLASS_OPTIONS: ReadonlyArray<{
  value: KnownAssetClass;
  shortLabel: string;
  label: string;
}> = [
  { value: 'stocks', shortLabel: 'Eq', label: 'Equities' },
  { value: 'futures', shortLabel: 'Fut', label: 'Futures' },
  { value: 'options', shortLabel: 'Opt', label: 'Options' },
  { value: 'crypto', shortLabel: 'Cry', label: 'Crypto' },
  { value: 'forex', shortLabel: 'FX', label: 'Forex' },
  { value: 'bonds', shortLabel: 'Bond', label: 'Bonds' },
  { value: 'indices', shortLabel: 'Idx', label: 'Indices' },
];

export function getSupportedAssetClassOptions(
  appMode: 'live' | 'historical',
  feedMode: FeedSourceMode
): ReadonlyArray<{ value: KnownAssetClass; shortLabel: string; label: string }> {
  if (appMode === 'live' && feedMode === 'custom-ws') {
    return ASSET_CLASS_OPTIONS;
  }
  return ASSET_CLASS_OPTIONS.filter((opt) => opt.value === 'stocks');
}

export const INSTRUMENT_CATALOG: InstrumentSpec[] = [
  // Futures
  {
    symbol: 'ESH7',
    displayName: 'E-mini S&P 500',
    assetClass: 'futures',
    tickSize: 0.25,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 50,
    exchange: 'CME',
    lotUnit: 'ct',
    referencePrice: 6042.5,
    avgLevelSize: 48,
  },
  {
    symbol: 'NQH7',
    displayName: 'E-mini Nasdaq-100',
    assetClass: 'futures',
    tickSize: 0.25,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 20,
    exchange: 'CME',
    lotUnit: 'ct',
    referencePrice: 21485.25,
    avgLevelSize: 16,
  },
  {
    symbol: 'ZNH7',
    displayName: '10-Year T-Note',
    assetClass: 'futures',
    tickSize: 0.015625, // 1/64 = half-32nd
    decimals: 6,
    priceFormat: 'treasury32_half',
    multiplier: 1000,
    exchange: 'CBOT',
    lotUnit: 'ct',
    referencePrice: 110.5,
    avgLevelSize: 420,
  },
  {
    symbol: 'CLG7',
    displayName: 'WTI Crude Oil',
    assetClass: 'futures',
    tickSize: 0.01,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1000,
    exchange: 'NYMEX',
    lotUnit: 'ct',
    referencePrice: 71.45,
    avgLevelSize: 28,
  },
  {
    symbol: 'GCG7',
    displayName: 'COMEX Gold',
    assetClass: 'futures',
    tickSize: 0.1,
    decimals: 1,
    priceFormat: 'decimal',
    multiplier: 100,
    exchange: 'COMEX',
    lotUnit: 'ct',
    referencePrice: 2684.4,
    avgLevelSize: 19,
  },
  // Equities
  {
    symbol: 'NVDA',
    displayName: 'NVIDIA Corp.',
    assetClass: 'stocks',
    tickSize: 0.01,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1,
    exchange: 'US SIP',
    lotUnit: 'sh',
    referencePrice: 138.42,
    avgLevelSize: 1400,
  },
  {
    symbol: 'SPY',
    displayName: 'SPDR S&P 500 ETF',
    assetClass: 'stocks',
    tickSize: 0.01,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1,
    exchange: 'US SIP',
    lotUnit: 'sh',
    referencePrice: 601.18,
    avgLevelSize: 2200,
  },
  {
    symbol: 'AAPL',
    displayName: 'Apple Inc.',
    assetClass: 'stocks',
    tickSize: 0.01,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1,
    exchange: 'US SIP',
    lotUnit: 'sh',
    referencePrice: 248.65,
    avgLevelSize: 950,
  },
  {
    symbol: 'TSLA',
    displayName: 'Tesla Inc.',
    assetClass: 'stocks',
    tickSize: 0.01,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1,
    exchange: 'US SIP',
    lotUnit: 'sh',
    referencePrice: 418.9,
    avgLevelSize: 640,
  },
  {
    symbol: 'QQQ',
    displayName: 'Invesco QQQ Trust',
    assetClass: 'stocks',
    tickSize: 0.01,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1,
    exchange: 'US SIP',
    lotUnit: 'sh',
    referencePrice: 521.34,
    avgLevelSize: 1650,
  },
  // Crypto & Forex
  {
    symbol: 'BTC-USD',
    displayName: 'Bitcoin / USD',
    assetClass: 'crypto',
    tickSize: 0.5,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1,
    exchange: 'CRYPTO',
    lotUnit: 'btc',
    referencePrice: 96420.5,
    avgLevelSize: 4,
  },
  {
    symbol: 'EUR-USD',
    displayName: 'Euro / US Dollar',
    assetClass: 'forex',
    tickSize: 0.0001,
    decimals: 4,
    priceFormat: 'decimal',
    multiplier: 100000,
    exchange: 'FX',
    lotUnit: 'k',
    referencePrice: 1.0485,
    avgLevelSize: 250,
  },
];

export const SIP_EXCHANGE_CODES: Record<number, string> = {
  1: 'AMEX',
  2: 'XBX',
  3: 'NSX',
  4: 'TRF',
  7: 'EDGA',
  8: 'EDGX',
  9: 'CHX',
  10: 'NYSE',
  11: 'ARCA',
  12: 'XNAS',
  14: 'LTSE',
  15: 'IEX',
  16: 'CBOE',
  17: 'PSX',
  18: 'BATY',
  19: 'MEMX',
  20: 'MIAX',
  21: 'EPRL',
  62: 'OTC',
};

export function getExchangeLabel(id: number | string, assetClass: AssetClass): string {
  if (typeof id === 'string') {
    return id.trim().toUpperCase();
  }
  if (id <= 0) {
    if (assetClass === 'futures') return 'CME';
    if (assetClass === 'crypto') return 'AGG';
    if (assetClass === 'forex') return 'FX';
    if (assetClass === 'bonds') return 'UST';
    if (assetClass === 'indices') return 'IDX';
    return '';
  }
  if (assetClass === 'stocks' || assetClass === 'options') {
    return SIP_EXCHANGE_CODES[id] ?? `X${id}`;
  }
  return `V${id}`;
}

/** Format a tick increment cleanly without scientific notation (e.g. 0.015625 -> 1/64). */
export function formatTickSize(tickSize: number): string {
  if (!Number.isFinite(tickSize) || tickSize <= 0) return String(tickSize);
  if (Math.abs(tickSize - 0.015625) < 1e-9) return '1/64';
  if (Math.abs(tickSize - 0.03125) < 1e-9) return '1/32';
  if (Math.abs(tickSize - 0.0078125) < 1e-9) return '1/128';
  const decimals = Math.max(0, Math.min(10, Math.ceil(-Math.log10(tickSize))));
  const fixed = tickSize.toFixed(Math.max(decimals, tickSize < 1 ? 2 : 0));
  return fixed.replace(/(\.\d*?[1-9])0+$/, '$1').replace(/\.0+$/, '');
}

export const TIME_ZONE_OPTIONS: ReadonlyArray<{ value: string; label: string }> = [
  { value: 'America/Los_Angeles', label: 'Los Angeles' },
  { value: 'America/Chicago', label: 'Chicago' },
  { value: 'America/New_York', label: 'New York' },
  { value: 'UTC', label: 'UTC' },
  { value: 'Europe/London', label: 'London' },
  { value: 'Europe/Berlin', label: 'Frankfurt' },
  { value: 'Asia/Hong_Kong', label: 'Hong Kong' },
  { value: 'Asia/Tokyo', label: 'Tokyo' },
  { value: 'Australia/Sydney', label: 'Sydney' },
];

const timestampFormatters = new Map<string, Intl.DateTimeFormat>();

function getTimestampFormatter(timeZone: string): Intl.DateTimeFormat {
  let fmt = timestampFormatters.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone,
      hourCycle: 'h23',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      fractionalSecondDigits: 3,
    });
    timestampFormatters.set(timeZone, fmt);
  }
  return fmt;
}

/** Format an epoch millisecond timestamp as HH:MM:SS.mmm in the selected IANA time zone. */
export function formatTimestampMs(
  timestampMs: number,
  timeZone: string = DEFAULT_TIME_ZONE
): string {
  if (!Number.isFinite(timestampMs) || timestampMs <= 0) return '—';
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const formatted = getTimestampFormatter(safeTz).format(new Date(timestampMs));
  return formatted.startsWith('24:') ? `00:${formatted.slice(3)}` : formatted;
}

const shortTimeFormatters = new Map<string, Intl.DateTimeFormat>();
const zonedPartsFormatters = new Map<string, Intl.DateTimeFormat>();

function getShortTimeFormatter(timeZone: string): Intl.DateTimeFormat {
  let fmt = shortTimeFormatters.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone,
      hourCycle: 'h23',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    });
    shortTimeFormatters.set(timeZone, fmt);
  }
  return fmt;
}

function getZonedPartsFormatter(timeZone: string): Intl.DateTimeFormat {
  let fmt = zonedPartsFormatters.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone,
      hourCycle: 'h23',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      timeZoneName: 'short',
    });
    zonedPartsFormatters.set(timeZone, fmt);
  }
  return fmt;
}

function extractZonedParts(epochMs: number, timeZone: string) {
  const parts = getZonedPartsFormatter(timeZone).formatToParts(new Date(epochMs));
  let year = 1970;
  let month = 1;
  let day = 1;
  let hour = 0;
  let minute = 0;
  let second = 0;
  let tzAbbr = '';
  for (const part of parts) {
    if (part.type === 'year') year = Number(part.value);
    else if (part.type === 'month') month = Number(part.value);
    else if (part.type === 'day') day = Number(part.value);
    else if (part.type === 'hour') hour = part.value === '24' ? 0 : Number(part.value);
    else if (part.type === 'minute') minute = Number(part.value);
    else if (part.type === 'second') second = Number(part.value);
    else if (part.type === 'timeZoneName') tzAbbr = part.value;
  }
  return { year, month, day, hour, minute, second, tzAbbr };
}

function pad2(n: number): string {
  return n < 10 ? `0${n}` : `${n}`;
}

/** Format an epoch millisecond timestamp as HH:MM:SS in the selected IANA time zone. */
export function formatShortTimeInZone(
  timestampMs: number,
  timeZone: string = DEFAULT_TIME_ZONE
): string {
  if (!Number.isFinite(timestampMs) || timestampMs <= 0) return '—';
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const formatted = getShortTimeFormatter(safeTz).format(new Date(timestampMs));
  return formatted.startsWith('24:') ? `00:${formatted.slice(3)}` : formatted;
}

/** Convert epoch ms to `{ date: 'YYYY-MM-DD', time: 'HH:MM:SS', tzAbbr }` in the selected IANA time zone. */
export function epochMsToZonedDateTime(
  epochMs: number,
  timeZone: string = DEFAULT_TIME_ZONE
): { date: string; time: string; tzAbbr: string } {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const p = extractZonedParts(epochMs, safeTz);
  return {
    date: `${p.year}-${pad2(p.month)}-${pad2(p.day)}`,
    time: `${pad2(p.hour)}:${pad2(p.minute)}:${pad2(p.second)}`,
    tzAbbr: p.tzAbbr,
  };
}

/** Compute the US equities SIP trading date (`YYYY-MM-DD` in America/New_York) for an epoch ms. */
export function tradingDateForEpochMs(epochMs: number): string {
  return epochMsToZonedDateTime(epochMs, DEFAULT_TIME_ZONE).date;
}

/** Return the short timezone abbreviation (e.g. EST, EDT, JST) for an epoch ms in `timeZone`. */
export function getTimeZoneAbbrAt(epochMs: number, timeZone: string = DEFAULT_TIME_ZONE): string {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  return extractZonedParts(epochMs, safeTz).tzAbbr;
}

/**
 * Convert a wall-clock date (`YYYY-MM-DD`) and time (`HH:MM` or `HH:MM:SS`) in an IANA time zone
 * to UTC epoch milliseconds, adjusting iteratively across DST transitions.
 */
export function zonedDateTimeToEpochMs(
  dateStr: string,
  timeStr: string,
  timeZone: string = DEFAULT_TIME_ZONE
): number | null {
  const dm = /^(\d{4})-(\d{2})-(\d{2})$/.exec((dateStr || '').trim());
  const tm = /^(\d{2}):(\d{2})(?::(\d{2}))?$/.exec((timeStr || '').trim());
  if (!dm || !tm) return null;

  const year = Number(dm[1]);
  const month = Number(dm[2]);
  const day = Number(dm[3]);
  const hour = Number(tm[1]);
  const minute = Number(tm[2]);
  const second = tm[3] ? Number(tm[3]) : 0;

  if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) {
    return null;
  }

  // Validate calendar date rollover (e.g. reject 2025-02-30)
  const checkUtc = new Date(Date.UTC(year, month - 1, day, hour, minute, second));
  if (
    checkUtc.getUTCFullYear() !== year ||
    checkUtc.getUTCMonth() !== month - 1 ||
    checkUtc.getUTCDate() !== day
  ) {
    return null;
  }

  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const targetUtcMs = checkUtc.getTime();
  let guessMs = targetUtcMs;

  // Two-pass offset refinement handles DST transitions cleanly
  for (let i = 0; i < 3; i++) {
    const p = extractZonedParts(guessMs, safeTz);
    const asUtcMs = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second);
    const diffMs = targetUtcMs - asUtcMs;
    if (diffMs === 0) break;
    guessMs += diffMs;
  }

  return guessMs;
}

/** Convert floating-point price to exact integer tick index. */
export function priceToTick(price: number, tickSize: number): number {
  return Math.round(price / tickSize);
}

/** Convert integer tick index back to floating-point price without drift. */
export function tickToPrice(tick: number, tickSize: number): number {
  // Use precision rounding for decimal ticks to eliminate 0.30000000000000004 artifacts
  const raw = tick * tickSize;
  return Math.round(raw * 1e10) / 1e10;
}

/** Snap a raw tick index to an aggregated group tick (floor for bids, ceil for asks, nearest for center). */
export function groupTickFloor(tick: number, groupMult: number): number {
  if (groupMult <= 1) return tick;
  return Math.floor(tick / groupMult) * groupMult;
}

export function groupTickCeil(tick: number, groupMult: number): number {
  if (groupMult <= 1) return tick;
  return Math.ceil(tick / groupMult) * groupMult;
}

export function groupTickNearest(tick: number, groupMult: number): number {
  if (groupMult <= 1) return tick;
  return Math.round(tick / groupMult) * groupMult;
}

/**
 * Format a price using decimal or CME Treasury 32nd notation (e.g. 110'165).
 */
export function formatPrice(price: number, decimals: number, format: PriceFormat = 'decimal'): string {
  if (!Number.isFinite(price)) return '—';
  if (format === 'decimal') {
    return price.toFixed(decimals);
  }
  const sign = price < 0 ? '-' : '';
  const abs = Math.abs(price);
  const handle = Math.floor(abs + 1e-9);
  const frac = abs - handle;
  const thirtySeconds = frac * 32;
  const whole32 = Math.floor(thirtySeconds + 1e-7);
  const rem32 = thirtySeconds - whole32;
  const pad32 = whole32 < 10 ? `0${whole32}` : `${whole32}`;

  if (format === 'treasury32') {
    return `${sign}${handle}'${pad32}`;
  }
  if (format === 'treasury32_half') {
    const half = Math.round(rem32 * 2);
    if (half >= 2) {
      const next32 = whole32 + 1;
      return next32 >= 32
        ? `${sign}${handle + 1}'000`
        : `${sign}${handle}'${next32 < 10 ? `0${next32}` : `${next32}`}0`;
    }
    return `${sign}${handle}'${pad32}${half === 1 ? '5' : '0'}`;
  }
  // treasury32_quarter: 0, 2, 5, 7 (representing .00, .25, .50, .75 of 1/32)
  const qtr = Math.round(rem32 * 4);
  const qtrChar = qtr === 0 ? '0' : qtr === 1 ? '2' : qtr === 2 ? '5' : '7';
  return `${sign}${handle}'${pad32}${qtrChar}`;
}

/**
 * High-speed bounded LRU price string cache keyed by integer tick index
 * so Canvas render loops never call .toFixed() repeatedly on hot frames.
 */
export class PriceLabelCache {
  private cache = new Map<number, string>();
  private tickSize: number;
  private decimals: number;
  private format: PriceFormat;

  constructor(tickSize: number, decimals: number, format: PriceFormat) {
    this.tickSize = tickSize;
    this.decimals = decimals;
    this.format = format;
  }

  configure(tickSize: number, decimals: number, format: PriceFormat): void {
    if (this.tickSize !== tickSize || this.decimals !== decimals || this.format !== format) {
      this.tickSize = tickSize;
      this.decimals = decimals;
      this.format = format;
      this.cache.clear();
    }
  }

  get(tick: number): string {
    const hit = this.cache.get(tick);
    if (hit !== undefined) return hit;
    if (this.cache.size > 4096) {
      this.cache.clear();
    }
    const str = formatPrice(tickToPrice(tick, this.tickSize), this.decimals, this.format);
    this.cache.set(tick, str);
    return str;
  }
}

export function formatSize(size: number, assetClass: AssetClass): string {
  if (size <= 0) return '';
  if (size < 10 && (!Number.isInteger(size) || assetClass === 'crypto')) {
    return size < 0.01 ? size.toFixed(4) : size.toFixed(2);
  }
  if (size >= 1_000_000_000) {
    return `${(size / 1_000_000_000).toFixed(1)}B`;
  }
  if (size >= 1_000_000) {
    return `${(size / 1_000_000).toFixed(1)}M`;
  }
  return Math.round(size).toLocaleString('en-US');
}

export function formatCompactSize(size: number, assetClass: AssetClass): string {
  if (size <= 0) return '';
  if (size < 10 && (!Number.isInteger(size) || assetClass === 'crypto')) {
    return size < 0.01 ? size.toFixed(4) : size.toFixed(2);
  }
  if (size >= 1_000_000_000) {
    return `${(size / 1_000_000_000).toFixed(1)}B`;
  }
  if (size >= 1_000_000) {
    return `${(size / 1_000_000).toFixed(1)}M`;
  }
  if (size >= 100_000) {
    return `${(size / 1_000).toFixed(0)}K`;
  }
  if (size >= 10_000) {
    return `${(size / 1_000).toFixed(1)}K`;
  }
  return Math.round(size).toLocaleString('en-US');
}

export function inferInstrumentSpec(rawSymbol: string, explicitClass?: AssetClass): InstrumentSpec {
  const sym = rawSymbol.trim().toUpperCase();
  const catalogMatch = INSTRUMENT_CATALOG.find(
    (item) => item.symbol === sym && (!explicitClass || item.assetClass === explicitClass)
  );
  if (catalogMatch) return catalogMatch;

  // Infer asset class if not explicitly supplied
  let assetClass: AssetClass = explicitClass ?? 'stocks';
  if (!explicitClass) {
    if (sym.startsWith('O:')) {
      assetClass = 'options';
    } else if (sym.startsWith('I:')) {
      assetClass = 'indices';
    } else if (/^(US\d{1,2}Y|T\d{1,2}Y|9128\w+)$/.test(sym)) {
      assetClass = 'bonds';
    } else if (sym.includes('-') || sym.includes('/')) {
      assetClass =
        /^(BTC|ETH|SOL|DOGE|SHIB|XRP|ADA|AVAX|LINK)/.test(sym) ||
        /[-/](USDT|USDC)$/.test(sym)
          ? 'crypto'
          : 'forex';
    } else if (/^(ES|NQ|YM|RTY|MES|MNQ|CL|GC|SI|HG|NG|ZN|ZB|ZF|ZT|ZC|ZS|ZW|6E|6J|6B)[FGHJKMNQUVXZ]\d{1,2}$/.test(sym)) {
      assetClass = 'futures';
    }
  }

  if (assetClass === 'indices') {
    return {
      symbol: sym,
      displayName: `${sym} Index`,
      assetClass: 'indices',
      tickSize: 0.01,
      decimals: 2,
      priceFormat: 'decimal',
      multiplier: 1,
      exchange: 'IDX',
      lotUnit: 'pt',
      referencePrice: 5800,
      avgLevelSize: 100,
    };
  }

  if (assetClass === 'bonds') {
    return {
      symbol: sym,
      displayName: `${sym} Bond`,
      assetClass: 'bonds',
      tickSize: 0.015625,
      decimals: 6,
      priceFormat: 'treasury32_half',
      multiplier: 1000,
      exchange: 'UST',
      lotUnit: 'mm',
      referencePrice: 100.5,
      avgLevelSize: 25,
    };
  }

  // Known futures product tick sizes
  if (assetClass === 'futures') {
    if (/^(ES|MES|NQ|MNQ)/.test(sym)) {
      return {
        symbol: sym,
        displayName: `${sym} Futures`,
        assetClass: 'futures',
        tickSize: 0.25,
        decimals: 2,
        priceFormat: 'decimal',
        multiplier: sym.startsWith('M') ? 5 : 50,
        exchange: 'CME',
        lotUnit: 'ct',
        referencePrice: sym.includes('NQ') ? 21400 : 6000,
        avgLevelSize: 30,
      };
    }
    if (/^(ZN|TN)/.test(sym)) {
      return {
        symbol: sym,
        displayName: `${sym} Treasury Futures`,
        assetClass: 'futures',
        tickSize: 0.015625,
        decimals: 6,
        priceFormat: 'treasury32_half',
        multiplier: 1000,
        exchange: 'CBOT',
        lotUnit: 'ct',
        referencePrice: 110.5,
        avgLevelSize: 350,
      };
    }
    if (/^ZB/.test(sym)) {
      return {
        symbol: sym,
        displayName: `${sym} 30Y Bond Futures`,
        assetClass: 'futures',
        tickSize: 0.03125,
        decimals: 5,
        priceFormat: 'treasury32',
        multiplier: 1000,
        exchange: 'CBOT',
        lotUnit: 'ct',
        referencePrice: 116.5,
        avgLevelSize: 180,
      };
    }
    if (/^(GC|MGC|RTY|M2K)/.test(sym)) {
      return {
        symbol: sym,
        displayName: `${sym} Futures`,
        assetClass: 'futures',
        tickSize: 0.1,
        decimals: 1,
        priceFormat: 'decimal',
        multiplier: 100,
        exchange: sym.startsWith('GC') || sym.startsWith('MGC') ? 'COMEX' : 'CME',
        lotUnit: 'ct',
        referencePrice: sym.includes('GC') ? 2680 : 2250,
        avgLevelSize: 20,
      };
    }
    return {
      symbol: sym,
      displayName: `${sym} Futures`,
      assetClass: 'futures',
      tickSize: 0.01,
      decimals: 2,
      priceFormat: 'decimal',
      multiplier: 100,
      exchange: 'CME',
      lotUnit: 'ct',
      referencePrice: 100,
      avgLevelSize: 25,
    };
  }

  if (assetClass === 'crypto') {
    if (sym.startsWith('SHIB')) {
      return {
        symbol: sym,
        displayName: `${sym} Spot`,
        assetClass: 'crypto',
        tickSize: 0.000001,
        decimals: 6,
        priceFormat: 'decimal',
        multiplier: 1,
        exchange: 'CRYPTO',
        lotUnit: 'u',
        referencePrice: 0.000025,
        avgLevelSize: 500_000,
      };
    }
    if (sym.startsWith('DOGE')) {
      return {
        symbol: sym,
        displayName: `${sym} Spot`,
        assetClass: 'crypto',
        tickSize: 0.0001,
        decimals: 4,
        priceFormat: 'decimal',
        multiplier: 1,
        exchange: 'CRYPTO',
        lotUnit: 'u',
        referencePrice: 0.35,
        avgLevelSize: 25_000,
      };
    }
    return {
      symbol: sym,
      displayName: `${sym} Spot`,
      assetClass: 'crypto',
      tickSize: 0.5,
      decimals: 2,
      priceFormat: 'decimal',
      multiplier: 1,
      exchange: 'CRYPTO',
      lotUnit: 'u',
      referencePrice: 3500,
      avgLevelSize: 5,
    };
  }

  if (assetClass === 'forex') {
    return {
      symbol: sym,
      displayName: `${sym} FX`,
      assetClass: 'forex',
      tickSize: 0.0001,
      decimals: 4,
      priceFormat: 'decimal',
      multiplier: 100000,
      exchange: 'FX',
      lotUnit: 'k',
      referencePrice: 1.05,
      avgLevelSize: 200,
    };
  }

  if (assetClass === 'options') {
    return {
      symbol: sym,
      displayName: `${sym} Option`,
      assetClass: 'options',
      tickSize: 0.01,
      decimals: 2,
      priceFormat: 'decimal',
      multiplier: 100,
      exchange: 'OPRA',
      lotUnit: 'ct',
      referencePrice: 5.25,
      avgLevelSize: 120,
    };
  }

  return {
    symbol: sym,
    displayName: `${sym} Equity`,
    assetClass: 'stocks',
    tickSize: 0.01,
    decimals: 2,
    priceFormat: 'decimal',
    multiplier: 1,
    exchange: 'US SIP',
    lotUnit: 'sh',
    referencePrice: 150.0,
    avgLevelSize: 800,
  };
}
