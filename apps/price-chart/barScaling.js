import { getNyDateString, nyWallClockToUtcMs } from 'forup-node-lake/browser';

export { getNyDateString, nyWallClockToUtcMs };

export const DEFAULT_PRESET = '60td';

export const PERIOD_PRESETS = Object.freeze([
  Object.freeze({ id: 'today', label: 'Today', tradingDays: 1 }),
  Object.freeze({ id: '1td', label: '1td', tradingDays: 1 }),
  Object.freeze({ id: '5td', label: '5td', tradingDays: 5 }),
  Object.freeze({ id: '20td', label: '20td', tradingDays: 20 }),
  Object.freeze({ id: '60td', label: '60td', tradingDays: 60 }),
  Object.freeze({ id: '1y', label: '1 Year', tradingDays: 252 }),
  Object.freeze({ id: 'custom', label: 'Custom', tradingDays: null }),
]);

export const BAR_SIZES = Object.freeze(['1m', '5m', '15m', '30m', '1h', '1D', '1W']);

export const BAR_SIZE_SPECS = Object.freeze({
  '1m': Object.freeze({
    barSize: '1m',
    multiplier: 1,
    timespan: 'minute',
    dataset: 'minute_aggs_v1',
    bucketSec: 60,
    maxTradingDaysLive: 10,
    maxTradingDaysHistorical: 10,
  }),
  '5m': Object.freeze({
    barSize: '5m',
    multiplier: 5,
    timespan: 'minute',
    dataset: 'minute_aggs_v1',
    bucketSec: 300,
    maxTradingDaysLive: 30,
    maxTradingDaysHistorical: 30,
  }),
  '15m': Object.freeze({
    barSize: '15m',
    multiplier: 15,
    timespan: 'minute',
    dataset: 'minute_aggs_v1',
    bucketSec: 900,
    maxTradingDaysLive: 60,
    maxTradingDaysHistorical: 60,
  }),
  '30m': Object.freeze({
    barSize: '30m',
    multiplier: 30,
    timespan: 'minute',
    dataset: 'minute_aggs_v1',
    bucketSec: 1800,
    maxTradingDaysLive: 60,
    maxTradingDaysHistorical: 60,
  }),
  '1h': Object.freeze({
    barSize: '1h',
    multiplier: 1,
    timespan: 'hour',
    dataset: 'minute_aggs_v1',
    bucketSec: 3600,
    maxTradingDaysLive: 260,
    maxTradingDaysHistorical: 60,
  }),
  '1D': Object.freeze({
    barSize: '1D',
    multiplier: 1,
    timespan: 'day',
    dataset: 'day_aggs_v1',
    bucketSec: 86400,
    maxTradingDaysLive: null,
    maxTradingDaysHistorical: null,
  }),
  '1W': Object.freeze({
    barSize: '1W',
    multiplier: 1,
    timespan: 'week',
    dataset: 'day_aggs_v1',
    bucketSec: 604800,
    maxTradingDaysLive: null,
    maxTradingDaysHistorical: null,
  }),
});

const VALID_PRESET_IDS = new Set(PERIOD_PRESETS.map((p) => p.id));
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const NY_TZ = 'America/New_York';
const RTH_START_MIN = 9 * 60 + 30; // 09:30 ET
const RTH_END_MIN = 16 * 60; // 16:00 ET
const RTH_EARLY_END_MIN = 13 * 60; // 13:00 ET

// Exact XNYS early-close dates (13:00 ET) for 2015-2027.
const NYSE_EARLY_CLOSE_DATES = new Set([
  '2015-11-27',
  '2015-12-24',
  '2016-11-25',
  '2017-07-03',
  '2017-11-24',
  '2018-07-03',
  '2018-11-23',
  '2018-12-24',
  '2019-07-03',
  '2019-11-29',
  '2019-12-24',
  '2020-11-27',
  '2020-12-24',
  '2021-11-26',
  '2022-11-25',
  '2023-07-03',
  '2023-11-24',
  '2024-07-03',
  '2024-11-29',
  '2024-12-24',
  '2025-07-03',
  '2025-11-28',
  '2025-12-24',
  '2026-11-27',
  '2026-12-24',
  '2027-11-26',
]);

export function isNyseEarlyCloseDate(dateStr) {
  return typeof dateStr === 'string' && NYSE_EARLY_CLOSE_DATES.has(dateStr);
}

export function getNyRthCloseMinute(dateStr) {
  return isNyseEarlyCloseDate(dateStr) ? RTH_EARLY_END_MIN : RTH_END_MIN;
}

const nyDateTimeFormatter = new Intl.DateTimeFormat('en-US', {
  timeZone: NY_TZ,
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

export function isValidPreset(preset) {
  return typeof preset === 'string' && VALID_PRESET_IDS.has(preset);
}

export function isValidBarSize(value) {
  return typeof value === 'string' && Object.hasOwn(BAR_SIZE_SPECS, value);
}

export function getMaxTradingDaysForBarSize(barSize, mode = 'live') {
  if (!isValidBarSize(barSize)) return null;
  const spec = BAR_SIZE_SPECS[barSize];
  return mode === 'historical' ? spec.maxTradingDaysHistorical : spec.maxTradingDaysLive;
}

export function isValidDateString(value) {
  if (typeof value !== 'string' || !DATE_RE.test(value)) return false;
  const parsed = Date.parse(`${value}T00:00:00.000Z`);
  if (!Number.isFinite(parsed)) return false;
  return new Date(parsed).toISOString().slice(0, 10) === value;
}

/**
 * Compute DST-safe UTC nanosecond bounds [startNs, endNs) for US equity Regular Trading Hours
 * (09:30 <= HH:MM < 16:00 America/New_York, or 13:00 on NYSE early-close sessions)
 * on a YYYY-MM-DD trading date.
 */
export function getNyRthBoundsNs(dateStr) {
  const closeHour = isNyseEarlyCloseDate(dateStr) ? 13 : 16;
  const startMs = nyWallClockToUtcMs(dateStr, 9, 30);
  const endMs = nyWallClockToUtcMs(dateStr, closeHour, 0);
  return {
    startNs: BigInt(startMs) * 1_000_000n,
    endNs: BigInt(endMs) * 1_000_000n,
  };
}

/**
 * Return the canonical trading date (YYYY-MM-DD) for a daily/weekly bar timestamp.
 * Handles both UTC midnight timestamps (Massive flat files / some REST bars) and
 * America/New_York midnight timestamps (04:00Z/05:00Z from Massive /v2/aggs day bars)
 * without suffering off-by-one-day timezone shifts.
 */
export function getDailyBarTradingDate(epochMs) {
  const ms = Number(epochMs);
  if (!Number.isFinite(ms)) return '';
  if (Math.trunc(ms) % 86_400_000 === 0) {
    return new Date(ms).toISOString().slice(0, 10);
  }
  return getNyDateString(ms);
}

/**
 * Return true if the bar interval [startMin, startMin + bucketSec/60) in America/New_York
 * overlaps US equity Regular Trading Hours [09:30, 16:00) (or [09:30, 13:00) on early closes).
 * Using interval overlap preserves the 09:00 ET hourly bar covering 09:30–09:59 while
 * excluding 08:00 and post-close bars.
 */
export function isNyRthBar(epochMs, bucketSec = 60) {
  const parts = nyDateTimeFormatter.formatToParts(new Date(epochMs));
  let year = '';
  let month = '';
  let day = '';
  let hour = 0;
  let minute = 0;
  for (const part of parts) {
    if (part.type === 'year') year = part.value;
    else if (part.type === 'month') month = part.value;
    else if (part.type === 'day') day = part.value;
    else if (part.type === 'hour') hour = part.value === '24' ? 0 : Number(part.value);
    else if (part.type === 'minute') minute = Number(part.value);
  }
  const dateStr = `${year}-${month}-${day}`;
  const closeMin = getNyRthCloseMinute(dateStr);
  const barStartMin = hour * 60 + minute;
  const durationMin = Math.max(1, Math.round(Number(bucketSec || 60) / 60));
  const barEndMin = barStartMin + durationMin;
  return barStartMin < closeMin && barEndMin > RTH_START_MIN;
}

/**
 * Return true if the timestamp falls within US equity Regular Trading Hours
 * (09:30 <= HH:MM < 16:00 America/New_York).
 */
export function isNyRthTimestamp(epochMs) {
  return isNyRthBar(epochMs, 60);
}

/**
 * Shift a YYYY-MM-DD date string by delta calendar days in UTC.
 */
export function addCalendarDays(dateStr, delta) {
  const [y, m, d] = dateStr.split('-').map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d + delta));
  return dt.toISOString().slice(0, 10);
}

/**
 * Estimate weekday trading-day count inclusive between two YYYY-MM-DD dates.
 */
export function estimateTradingDays(fromDate, toDate) {
  if (!isValidDateString(fromDate) || !isValidDateString(toDate)) return 0;
  const start = Date.parse(`${fromDate}T00:00:00.000Z`);
  const end = Date.parse(`${toDate}T00:00:00.000Z`);
  if (end < start) return 0;
  const totalDays = Math.floor((end - start) / 86_400_000) + 1;
  const fullWeeks = Math.floor(totalDays / 7);
  const rem = totalDays % 7;
  const startDow = new Date(start).getUTCDay();
  let extra = 0;
  for (let i = 0; i < rem; i++) {
    const dow = (startDow + i) % 7;
    if (dow !== 0 && dow !== 6) extra++;
  }
  return fullWeeks * 5 + extra;
}

/**
 * Resolve the visually appropriate Massive/Parquet bar size for a period preset,
 * custom trading-day span, or explicit user barSize override.
 * Returns null if an explicit non-'auto' barSize is invalid.
 */
export function resolveBarSpec({ preset = DEFAULT_PRESET, tradingDayCount = 60, barSize = '' } = {}) {
  const cleanBarSize = typeof barSize === 'string' ? barSize.trim() : '';
  if (cleanBarSize && cleanBarSize !== 'auto') {
    if (!isValidBarSize(cleanBarSize)) return null;
    return BAR_SIZE_SPECS[cleanBarSize];
  }

  switch (preset) {
    case 'today':
    case '1td':
      return BAR_SIZE_SPECS['1m'];
    case '5td':
      return BAR_SIZE_SPECS['5m'];
    case '20td':
      return BAR_SIZE_SPECS['30m'];
    case '60td':
    case '1y':
      return BAR_SIZE_SPECS['1D'];
    case 'custom': {
      const d = Math.max(1, Number(tradingDayCount) || 1);
      if (d <= 1) return BAR_SIZE_SPECS['1m'];
      if (d <= 5) return BAR_SIZE_SPECS['5m'];
      if (d <= 15) return BAR_SIZE_SPECS['15m'];
      if (d <= 35) return BAR_SIZE_SPECS['30m'];
      if (d <= 400) return BAR_SIZE_SPECS['1D'];
      return BAR_SIZE_SPECS['1W'];
    }
    default:
      return resolveBarSpec({ preset: DEFAULT_PRESET, tradingDayCount });
  }
}

/**
 * Compute period high, low, total volume, and distinct trading days from normalized bars.
 */
export function computePeriodSummary(bars) {
  if (!Array.isArray(bars) || bars.length === 0) {
    return {
      periodHigh: null,
      periodLow: null,
      totalVolume: 0,
      tradingDays: 0,
    };
  }
  let high = -Infinity;
  let low = Infinity;
  let totalVolume = 0;
  const dateSet = new Set();
  for (let i = 0; i < bars.length; i++) {
    const b = bars[i];
    if (b.h > high) high = b.h;
    if (b.l < low) low = b.l;
    totalVolume += Number(b.v) || 0;
    if (b.tradingDate) dateSet.add(b.tradingDate);
  }
  return {
    periodHigh: Number.isFinite(high) ? high : null,
    periodLow: Number.isFinite(low) ? low : null,
    totalVolume,
    tradingDays: dateSet.size,
  };
}
