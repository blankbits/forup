import {
  BAR_SIZE_OPTIONS,
  type AppMode,
  type BarSizeId,
  type BarTimespan,
  type OhlcvBar,
  type PeriodPresetId,
  type ViewRange,
} from '../types/chart';

export function isIntradayBarSize(barSize: BarSizeId): boolean {
  return barSize !== '1D' && barSize !== '1W';
}

export function estimatePeriodTradingDays(
  preset: PeriodPresetId,
  customFrom: string,
  customTo: string
): number {
  switch (preset) {
    case 'today':
    case '1td':
      return 1;
    case '5td':
      return 5;
    case '20td':
      return 20;
    case '60td':
      return 60;
    case '1y':
      return 252;
    case 'custom': {
      if (!/^\d{4}-\d{2}-\d{2}$/.test(customFrom) || !/^\d{4}-\d{2}-\d{2}$/.test(customTo)) {
        return 60;
      }
      const [fy, fm, fd] = customFrom.split('-').map(Number);
      const [ty, tm, td] = customTo.split('-').map(Number);
      const start = Date.UTC(fy, fm - 1, fd);
      const end = Date.UTC(ty, tm - 1, td);
      if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return 1;
      let count = 0;
      for (let t = start; t <= end; t += 86_400_000) {
        const dow = new Date(t).getUTCDay();
        if (dow !== 0 && dow !== 6) count++;
      }
      return Math.max(1, count);
    }
    default:
      return 60;
  }
}

export function defaultBarSizeForPeriod(
  preset: PeriodPresetId,
  customFrom = '',
  customTo = ''
): BarSizeId {
  switch (preset) {
    case 'today':
    case '1td':
      return '1m';
    case '5td':
      return '5m';
    case '20td':
      return '30m';
    case '60td':
    case '1y':
      return '1D';
    case 'custom': {
      const d = estimatePeriodTradingDays(preset, customFrom, customTo);
      if (d <= 1) return '1m';
      if (d <= 5) return '5m';
      if (d <= 15) return '15m';
      if (d <= 35) return '30m';
      if (d <= 400) return '1D';
      return '1W';
    }
    default:
      return '1D';
  }
}

export function isBarSizeAllowed(
  barSize: BarSizeId,
  mode: AppMode,
  tradingDays: number
): boolean {
  const opt = BAR_SIZE_OPTIONS.find((o) => o.id === barSize);
  if (!opt) return false;
  const max = mode === 'historical' ? opt.maxTradingDaysHistorical : opt.maxTradingDaysLive;
  return max === null || tradingDays <= max;
}

export const DEFAULT_TIME_ZONE = 'America/New_York';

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

export function isValidTimeZone(tz: string): boolean {
  if (!tz || typeof tz !== 'string') return false;
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: tz });
    return true;
  } catch {
    return false;
  }
}

const MONTH_ABBR = [
  'Jan',
  'Feb',
  'Mar',
  'Apr',
  'May',
  'Jun',
  'Jul',
  'Aug',
  'Sep',
  'Oct',
  'Nov',
  'Dec',
];

const nyDateFmt = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
});

export function getNyDateString(epochMs: number): string {
  const parts = nyDateFmt.formatToParts(new Date(epochMs));
  let y = '1970';
  let m = '01';
  let d = '01';
  for (const p of parts) {
    if (p.type === 'year') y = p.value;
    else if (p.type === 'month') m = p.value;
    else if (p.type === 'day') d = p.value;
  }
  return `${y}-${m}-${d}`;
}

export function formatTradingDateShort(tradingDate: string, includeYear = false): string {
  const parts = tradingDate.split('-');
  if (parts.length !== 3) return tradingDate;
  const year = parts[0];
  const monthIdx = Number(parts[1]) - 1;
  const day = Number(parts[2]);
  const mon = MONTH_ABBR[monthIdx] ?? parts[1];
  return includeYear ? `${mon} ${day}, ${year}` : `${mon} ${day}`;
}

const intradayFmtCache = new Map<string, Intl.DateTimeFormat>();
const intradayFullFmtCache = new Map<string, Intl.DateTimeFormat>();

export function formatBarAxisLabel(
  bar: OhlcvBar,
  timespan: BarTimespan,
  timeZone: string,
  showDateWithTime: boolean,
  showYearOnDaily: boolean
): string {
  if (timespan === 'day' || timespan === 'week') {
    return formatTradingDateShort(bar.tradingDate, showYearOnDaily);
  }
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const key = `${safeTz}|${showDateWithTime ? 'dt' : 't'}`;
  let fmt = intradayFmtCache.get(key);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone: safeTz,
      ...(showDateWithTime ? { month: 'short', day: 'numeric' } : {}),
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
    });
    intradayFmtCache.set(key, fmt);
  }
  return fmt.format(new Date(bar.t));
}

export function formatBarCrosshairLabel(
  bar: OhlcvBar,
  timespan: BarTimespan,
  timeZone: string
): string {
  if (timespan === 'day' || timespan === 'week') {
    return formatTradingDateShort(bar.tradingDate, true);
  }
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  let fmt = intradayFullFmtCache.get(safeTz);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone: safeTz,
      month: 'short',
      day: 'numeric',
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
      timeZoneName: 'short',
    });
    intradayFullFmtCache.set(safeTz, fmt);
  }
  return fmt.format(new Date(bar.t));
}

export function formatPrice(value: number): string {
  if (!Number.isFinite(value)) return '—';
  const abs = Math.abs(value);
  if (abs >= 1000) return value.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  if (abs >= 1) return value.toFixed(2);
  return value.toFixed(4);
}

export function formatCompactVolume(value: number): string {
  if (!Number.isFinite(value)) return '0';
  const abs = Math.abs(value);
  if (abs >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(abs >= 10_000_000_000 ? 1 : 2)}B`;
  if (abs >= 1_000_000) return `${(value / 1_000_000).toFixed(abs >= 10_000_000 ? 1 : 2)}M`;
  if (abs >= 1_000) return `${(value / 1_000).toFixed(abs >= 10_000 ? 0 : 1)}K`;
  return Math.round(value).toString();
}

export function formatSignedChange(delta: number, pct: number): string {
  const sign = delta > 0 ? '+' : delta < 0 ? '−' : '';
  const absDelta = Math.abs(delta);
  const absPct = Math.abs(pct);
  return `${sign}${formatPrice(absDelta)} (${sign}${absPct.toFixed(2)}%)`;
}

/**
 * Generate human-friendly 1-2-5 stepped ticks inside [min, max].
 */
export function computeNiceTicks(min: number, max: number, targetCount: number): number[] {
  if (!Number.isFinite(min) || !Number.isFinite(max) || targetCount <= 0) return [];
  if (max <= min) return [min];
  const rawStep = (max - min) / targetCount;
  const magnitude = 10 ** Math.floor(Math.log10(rawStep));
  const residual = rawStep / magnitude;
  let niceFactor = 1;
  if (residual > 5) niceFactor = 10;
  else if (residual > 2) niceFactor = 5;
  else if (residual > 1) niceFactor = 2;
  const step = niceFactor * magnitude;

  const first = Math.ceil(min / step) * step;
  const ticks: number[] = [];
  for (let v = first; v <= max + step * 1e-9; v += step) {
    ticks.push(Math.abs(v) < step * 1e-9 ? 0 : Number(v.toPrecision(10)));
    if (ticks.length > 32) break;
  }
  return ticks;
}

export function clampViewRange(
  startIndex: number,
  endIndex: number,
  totalBars: number,
  minSpan = 5
): ViewRange {
  if (totalBars <= 0) return { startIndex: 0, endIndex: 0 };
  const maxIdx = totalBars - 1;
  const effectiveMinSpan = Math.min(totalBars, Math.max(1, minSpan));
  let span = Math.round(endIndex - startIndex + 1);
  if (span < effectiveMinSpan) span = effectiveMinSpan;
  if (span > totalBars) span = totalBars;

  let start = Math.round(startIndex);
  if (start < 0) start = 0;
  if (start + span > totalBars) start = totalBars - span;
  const end = Math.min(maxIdx, start + span - 1);
  return { startIndex: start, endIndex: end };
}

export function zoomViewRange(
  current: ViewRange,
  totalBars: number,
  anchorFraction: number,
  scaleFactor: number,
  minSpan = 5
): ViewRange {
  if (totalBars <= 1) return { startIndex: 0, endIndex: Math.max(0, totalBars - 1) };
  const clampedAnchor = Math.max(0, Math.min(1, anchorFraction));
  const curSpan = Math.max(1, current.endIndex - current.startIndex + 1);
  const nextSpan = Math.max(
    Math.min(totalBars, minSpan),
    Math.min(totalBars, Math.round(curSpan * scaleFactor))
  );
  if (nextSpan === curSpan) {
    if (scaleFactor < 1 && curSpan > Math.min(totalBars, minSpan)) {
      return clampViewRange(current.startIndex + 1, current.endIndex, totalBars, minSpan);
    }
    if (scaleFactor > 1 && curSpan < totalBars) {
      return clampViewRange(current.startIndex - 1, current.endIndex, totalBars, minSpan);
    }
    return current;
  }
  const anchorIndex = current.startIndex + clampedAnchor * (curSpan - 1);
  const nextStart = anchorIndex - clampedAnchor * (nextSpan - 1);
  return clampViewRange(nextStart, nextStart + nextSpan - 1, totalBars, minSpan);
}

export function panViewRange(
  current: ViewRange,
  totalBars: number,
  deltaBars: number
): ViewRange {
  const span = current.endIndex - current.startIndex;
  const nextStart = Math.round(current.startIndex + deltaBars);
  return clampViewRange(nextStart, nextStart + span, totalBars, 1);
}

export interface VisibleExtents {
  high: number;
  highIndex: number;
  low: number;
  lowIndex: number;
  maxVolume: number;
  totalVolume: number;
  priceMin: number;
  priceMax: number;
}

export function computeVisibleExtents(
  bars: ReadonlyArray<OhlcvBar>,
  range: ViewRange,
  chartType: 'line' | 'candlestick'
): VisibleExtents | null {
  if (bars.length === 0) return null;
  const start = Math.max(0, Math.min(bars.length - 1, range.startIndex));
  const end = Math.max(start, Math.min(bars.length - 1, range.endIndex));

  let high = -Infinity;
  let highIndex = start;
  let low = Infinity;
  let lowIndex = start;
  let maxVolume = 0;
  let totalVolume = 0;

  let plotMin = Infinity;
  let plotMax = -Infinity;

  for (let i = start; i <= end; i++) {
    const b = bars[i];
    if (b.h > high) {
      high = b.h;
      highIndex = i;
    }
    if (b.l < low) {
      low = b.l;
      lowIndex = i;
    }
    if (b.v > maxVolume) maxVolume = b.v;
    totalVolume += b.v;

    if (chartType === 'candlestick') {
      if (b.l < plotMin) plotMin = b.l;
      if (b.h > plotMax) plotMax = b.h;
    } else {
      // Include high/low extrema when computing bounds so H/L lines are always visible
      if (b.l < plotMin) plotMin = b.l;
      if (b.h > plotMax) plotMax = b.h;
    }
  }

  if (!Number.isFinite(plotMin) || !Number.isFinite(plotMax)) return null;
  const rawSpan = plotMax - plotMin;
  const pad = rawSpan > 0 ? rawSpan * 0.08 : Math.max(0.5, Math.abs(plotMax) * 0.005);

  return {
    high,
    highIndex,
    low,
    lowIndex,
    maxVolume: maxVolume > 0 ? maxVolume : 1,
    totalVolume,
    priceMin: plotMin - pad,
    priceMax: plotMax + pad,
  };
}
