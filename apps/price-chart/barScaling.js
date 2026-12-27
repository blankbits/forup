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

const VALID_PRESET_IDS = new Set(PERIOD_PRESETS.map((p) => p.id));
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const NY_TZ = 'America/New_York';

const nyDateFormatter = new Intl.DateTimeFormat('en-US', {
  timeZone: NY_TZ,
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
});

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

export function isValidDateString(value) {
  if (typeof value !== 'string' || !DATE_RE.test(value)) return false;
  const parsed = Date.parse(`${value}T00:00:00.000Z`);
  if (!Number.isFinite(parsed)) return false;
  return new Date(parsed).toISOString().slice(0, 10) === value;
}

/**
 * Format an epoch millisecond timestamp as YYYY-MM-DD in America/New_York.
 */
export function getNyDateString(epochMs) {
  const parts = nyDateFormatter.formatToParts(new Date(epochMs));
  let y = '1970';
  let m = '01';
  let d = '01';
  for (const part of parts) {
    if (part.type === 'year') y = part.value;
    else if (part.type === 'month') m = part.value;
    else if (part.type === 'day') d = part.value;
  }
  return `${y}-${m}-${d}`;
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
 * Return true if the timestamp falls within US equity Regular Trading Hours
 * (09:30 <= HH:MM < 16:00 America/New_York).
 */
export function isNyRthTimestamp(epochMs) {
  const parts = nyDateTimeFormatter.formatToParts(new Date(epochMs));
  let hour = 0;
  let minute = 0;
  for (const part of parts) {
    if (part.type === 'hour') hour = part.value === '24' ? 0 : Number(part.value);
    else if (part.type === 'minute') minute = Number(part.value);
  }
  const minutesOfDay = hour * 60 + minute;
  return minutesOfDay >= 9 * 60 + 30 && minutesOfDay < 16 * 60;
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
  const [fy, fm, fd] = fromDate.split('-').map(Number);
  const [ty, tm, td] = toDate.split('-').map(Number);
  const start = Date.UTC(fy, fm - 1, fd);
  const end = Date.UTC(ty, tm - 1, td);
  if (end < start) return 0;
  let count = 0;
  for (let t = start; t <= end; t += 86_400_000) {
    const dow = new Date(t).getUTCDay();
    if (dow !== 0 && dow !== 6) count++;
  }
  return count;
}

/**
 * Resolve the visually appropriate Massive/Parquet bar size for a period preset
 * or custom trading-day span.
 */
export function resolveBarSpec({ preset = DEFAULT_PRESET, tradingDayCount = 60 } = {}) {
  switch (preset) {
    case 'today':
    case '1td':
      return {
        barSize: '1m',
        multiplier: 1,
        timespan: 'minute',
        dataset: 'minute_aggs_v1',
        bucketSec: 60,
      };
    case '5td':
      return {
        barSize: '5m',
        multiplier: 5,
        timespan: 'minute',
        dataset: 'minute_aggs_v1',
        bucketSec: 300,
      };
    case '20td':
      return {
        barSize: '30m',
        multiplier: 30,
        timespan: 'minute',
        dataset: 'minute_aggs_v1',
        bucketSec: 1800,
      };
    case '60td':
    case '1y':
      return {
        barSize: '1D',
        multiplier: 1,
        timespan: 'day',
        dataset: 'day_aggs_v1',
        bucketSec: 86400,
      };
    case 'custom': {
      const d = Math.max(1, Number(tradingDayCount) || 1);
      if (d <= 1) {
        return {
          barSize: '1m',
          multiplier: 1,
          timespan: 'minute',
          dataset: 'minute_aggs_v1',
          bucketSec: 60,
        };
      }
      if (d <= 5) {
        return {
          barSize: '5m',
          multiplier: 5,
          timespan: 'minute',
          dataset: 'minute_aggs_v1',
          bucketSec: 300,
        };
      }
      if (d <= 15) {
        return {
          barSize: '15m',
          multiplier: 15,
          timespan: 'minute',
          dataset: 'minute_aggs_v1',
          bucketSec: 900,
        };
      }
      if (d <= 35) {
        return {
          barSize: '30m',
          multiplier: 30,
          timespan: 'minute',
          dataset: 'minute_aggs_v1',
          bucketSec: 1800,
        };
      }
      if (d <= 400) {
        return {
          barSize: '1D',
          multiplier: 1,
          timespan: 'day',
          dataset: 'day_aggs_v1',
          bucketSec: 86400,
        };
      }
      return {
        barSize: '1W',
        multiplier: 1,
        timespan: 'week',
        dataset: 'day_aggs_v1',
        bucketSec: 604800,
      };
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
