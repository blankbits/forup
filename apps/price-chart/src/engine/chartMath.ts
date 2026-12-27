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

const PRICE_TICK_CANDIDATES: ReadonlyArray<{ step: number; decimals: number; subDollarOnly?: boolean }> = [
  { step: 0.01, decimals: 2 },
  { step: 0.005, decimals: 3, subDollarOnly: true },
  { step: 0.001, decimals: 3, subDollarOnly: true },
  { step: 0.0025, decimals: 4, subDollarOnly: true },
  { step: 0.0005, decimals: 4, subDollarOnly: true },
  { step: 0.0001, decimals: 4, subDollarOnly: true },
  { step: 0.03125, decimals: 5 }, // 1/32nds (e.g., 30Y Treasury bond futures)
  { step: 0.00005, decimals: 5, subDollarOnly: true },
  { step: 0.00001, decimals: 5, subDollarOnly: true },
  { step: 0.015625, decimals: 6 }, // 1/64ths (e.g., 10Y Treasury note futures)
  { step: 0.000001, decimals: 6, subDollarOnly: true },
  { step: 0.0078125, decimals: 7 }, // 1/128ths (e.g., 2Y Treasury note futures)
];

function countDecimalDigits(value: number, sigDigits = 10): number {
  if (!Number.isFinite(value) || value === 0) return 0;
  const s = Number(value.toPrecision(sigDigits)).toString();
  const expIdx = s.search(/[eE]/);
  if (expIdx !== -1) {
    const mantissa = s.slice(0, expIdx);
    const exp = Number(s.slice(expIdx + 1));
    const fracLen = (mantissa.split('.')[1] ?? '').length;
    return Math.max(0, fracLen - exp);
  }
  const dotIdx = s.indexOf('.');
  return dotIdx === -1 ? 0 : s.length - dotIdx - 1;
}

function getTickStepDecimals(priceTicks: ReadonlyArray<number>): number {
  let maxDecimals = 0;
  if (priceTicks.length >= 2) {
    maxDecimals = Math.max(maxDecimals, countDecimalDigits(Math.abs(priceTicks[1] - priceTicks[0])));
  }
  for (const tick of priceTicks) {
    maxDecimals = Math.max(maxDecimals, countDecimalDigits(tick));
  }
  return Math.min(7, maxDecimals);
}

/**
 * Infer display decimal places from visible bar OHLC values and optional axis ticks.
 * Preserves fractional tick grids for futures, interest-rate futures (1/32, 1/64, 1/128),
 * FX, and sub-dollar instruments without inflating precision for occasional sub-penny
 * equity prints or repeating split-adjustment decimals.
 */
export function inferPriceDecimals(
  bars: ReadonlyArray<OhlcvBar>,
  viewRange: ViewRange,
  priceTicks?: ReadonlyArray<number>
): number {
  const samples: number[] = [];
  let maxAbs = 0;

  if (bars.length > 0) {
    const start = Math.max(0, Math.min(bars.length - 1, viewRange.startIndex));
    const end = Math.max(start, Math.min(bars.length - 1, viewRange.endIndex));
    const span = end - start + 1;
    const stride = span > 200 ? span / 200 : 1;

    for (let step = 0; step < Math.min(span, 200); step++) {
      const idx = Math.min(end, Math.floor(start + step * stride));
      const b = bars[idx];
      for (const v of [b.o, b.h, b.l, b.c]) {
        if (!Number.isFinite(v)) continue;
        samples.push(v);
        const abs = Math.abs(v);
        if (abs > maxAbs) maxAbs = abs;
      }
    }
  }

  const baseDecimals = maxAbs > 0 && maxAbs < 1 ? 4 : 2;
  const tickDecimals = priceTicks && priceTicks.length > 0 ? getTickStepDecimals(priceTicks) : 0;

  let matchedDecimals = 0;
  if (samples.length > 0) {
    const threshold = Math.ceil(samples.length * 0.9);
    for (const candidate of PRICE_TICK_CANDIDATES) {
      if (candidate.subDollarOnly && maxAbs >= 1) continue;
      let matches = 0;
      for (const v of samples) {
        const scaled = v / candidate.step;
        if (Math.abs(scaled - Math.round(scaled)) < 1e-6) {
          matches++;
        }
      }
      if (matches >= threshold) {
        matchedDecimals = candidate.decimals;
        break;
      }
    }
  }

  return Math.min(7, Math.max(baseDecimals, tickDecimals, matchedDecimals));
}

/**
 * Compute clean decimal places for regular Y-axis grid ticks so tick labels stay concise
 * while still distinguishing adjacent grid lines.
 */
export function inferTickDecimals(
  priceTicks: ReadonlyArray<number>,
  priceDecimals: number,
  maxAbs: number
): number {
  const baseDecimals = maxAbs > 0 && maxAbs < 1 ? 4 : 2;
  const stepDecimals = getTickStepDecimals(priceTicks);
  return Math.min(priceDecimals, Math.max(baseDecimals, stepDecimals));
}

export function formatPrice(value: number, decimals?: number): string {
  if (!Number.isFinite(value)) return '—';
  const abs = Math.abs(value);
  if (decimals !== undefined) {
    const d = Math.max(0, Math.min(8, Math.round(decimals)));
    if (abs >= 1000) {
      return value.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
    }
    return value.toFixed(d);
  }
  if (abs >= 1000) return value.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  if (abs >= 1) return value.toFixed(2);
  return value.toFixed(4);
}

/**
 * Format a price keeping at least `minDecimals` digits and preserving any additional
 * precision provided by the API (up to `maxDecimals`) after scrubbing float dust.
 */
export function formatPricePreservePrecision(
  value: number,
  minDecimals: number,
  maxDecimals = 8
): string {
  if (!Number.isFinite(value)) return '—';
  const cleaned = Number(value.toPrecision(12));
  const actualDecimals = countDecimalDigits(cleaned, 12);
  const decimals = Math.max(minDecimals, Math.min(maxDecimals, actualDecimals));
  return formatPrice(cleaned, decimals);
}

export function formatCompactVolume(value: number): string {
  if (!Number.isFinite(value)) return '0';
  const abs = Math.abs(value);
  if (abs >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(abs >= 10_000_000_000 ? 1 : 2)}B`;
  if (abs >= 1_000_000) return `${(value / 1_000_000).toFixed(abs >= 10_000_000 ? 1 : 2)}M`;
  if (abs >= 1_000) return `${(value / 1_000).toFixed(abs >= 10_000 ? 0 : 1)}K`;
  return Math.round(value).toString();
}

export function formatSignedChange(delta: number, pct: number, decimals?: number): string {
  const sign = delta > 0 ? '+' : delta < 0 ? '−' : '';
  const absDelta = Math.abs(delta);
  const absPct = Math.abs(pct);
  return `${sign}${formatPrice(absDelta, decimals)} (${sign}${absPct.toFixed(2)}%)`;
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

export const DEFAULT_VAP_BINS = 48;

export interface VolumeProfileBin {
  priceLow: number;
  priceHigh: number;
  priceMid: number;
  volume: number;
}

export interface VolumeProfileResult {
  bins: VolumeProfileBin[];
  maxBinVolume: number;
  pocPrice: number;
  pocBinIndex: number;
}

/**
 * Compute Volume-at-Price (VAP) horizontal histogram and Point of Control (POC)
 * over the visible bar range. Bar volume is distributed uniformly across bins
 * overlapping each bar's [low, high] range (or into the close bin if flat).
 */
export function computeVolumeProfile(
  bars: ReadonlyArray<OhlcvBar>,
  range: ViewRange,
  binCount: number = DEFAULT_VAP_BINS
): VolumeProfileResult | null {
  if (bars.length === 0 || binCount <= 0) return null;
  const start = Math.max(0, Math.min(bars.length - 1, range.startIndex));
  const end = Math.max(start, Math.min(bars.length - 1, range.endIndex));

  let minLow = Infinity;
  let maxHigh = -Infinity;
  let totalVol = 0;

  for (let i = start; i <= end; i++) {
    const b = bars[i];
    if (b.l < minLow) minLow = b.l;
    if (b.h > maxHigh) maxHigh = b.h;
    if (b.v > 0) totalVol += b.v;
  }

  if (!Number.isFinite(minLow) || !Number.isFinite(maxHigh) || totalVol <= 0) {
    return null;
  }

  const priceSpan = maxHigh - minLow;
  if (priceSpan <= 0) {
    return {
      bins: [
        {
          priceLow: minLow,
          priceHigh: minLow,
          priceMid: minLow,
          volume: totalVol,
        },
      ],
      maxBinVolume: totalVol,
      pocPrice: minLow,
      pocBinIndex: 0,
    };
  }

  const effectiveBins = Math.max(1, Math.round(binCount));
  const step = priceSpan / effectiveBins;
  const bins: VolumeProfileBin[] = Array.from({ length: effectiveBins }, (_, idx) => {
    const priceLow = minLow + idx * step;
    const priceHigh = idx === effectiveBins - 1 ? maxHigh : priceLow + step;
    return {
      priceLow,
      priceHigh,
      priceMid: (priceLow + priceHigh) / 2,
      volume: 0,
    };
  });

  for (let i = start; i <= end; i++) {
    const b = bars[i];
    if (!(b.v > 0)) continue;
    if (b.h <= b.l) {
      const idx = Math.max(0, Math.min(effectiveBins - 1, Math.floor((b.c - minLow) / step)));
      bins[idx].volume += b.v;
      continue;
    }
    const lowIdx = Math.max(0, Math.min(effectiveBins - 1, Math.floor((b.l - minLow) / step)));
    const highIdx = Math.max(lowIdx, Math.min(effectiveBins - 1, Math.floor((b.h - minLow) / step)));
    const spanBins = highIdx - lowIdx + 1;
    const share = b.v / spanBins;
    for (let k = lowIdx; k <= highIdx; k++) {
      bins[k].volume += share;
    }
  }

  let pocBinIndex = 0;
  let maxBinVolume = 0;
  for (let k = 0; k < bins.length; k++) {
    if (bins[k].volume > maxBinVolume) {
      maxBinVolume = bins[k].volume;
      pocBinIndex = k;
    }
  }

  if (maxBinVolume <= 0) return null;

  return {
    bins,
    maxBinVolume,
    pocPrice: bins[pocBinIndex].priceMid,
    pocBinIndex,
  };
}

export interface XAxisTick {
  index: number;
  label: string;
  isMajor: boolean;
}

const localPartsFmtCache = new Map<string, Intl.DateTimeFormat>();

function getLocalBarParts(epochMs: number, timeZone: string): {
  dateKey: string;
  monthShort: string;
  dayNum: number;
  hour: number;
  minute: number;
} {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  let fmt = localPartsFmtCache.get(safeTz);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone: safeTz,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
    });
    localPartsFmtCache.set(safeTz, fmt);
  }
  const parts = fmt.formatToParts(new Date(epochMs));
  let y = '1970';
  let m = '01';
  let d = '01';
  let hour = 0;
  let minute = 0;
  for (const p of parts) {
    if (p.type === 'year') y = p.value;
    else if (p.type === 'month') m = p.value;
    else if (p.type === 'day') d = p.value;
    else if (p.type === 'hour') hour = p.value === '24' ? 0 : Number(p.value);
    else if (p.type === 'minute') minute = Number(p.value);
  }
  const monthIdx = Math.max(0, Math.min(11, Number(m) - 1));
  return {
    dateKey: `${y}-${m}-${d}`,
    monthShort: MONTH_ABBR[monthIdx] ?? m,
    dayNum: Number(d),
    hour,
    minute,
  };
}

/**
 * Select clean X-axis tick positions and labels:
 * - Daily / weekly: evenly strided trading dates.
 * - Multi-day intraday: aligned strictly to day starts (00:00 / session open) and 12:00 midday.
 * - Single-day intraday: aligned to clean hour / half-hour boundaries when available.
 */
export function selectXAxisTicks(
  bars: ReadonlyArray<OhlcvBar>,
  viewRange: ViewRange,
  timespan: BarTimespan,
  timeZone: string,
  maxLabels: number,
  plotWidth: number
): XAxisTick[] {
  if (bars.length === 0) return [];
  const start = Math.max(0, Math.min(bars.length - 1, viewRange.startIndex));
  const end = Math.max(start, Math.min(bars.length - 1, viewRange.endIndex));
  const barCount = end - start + 1;
  const safeMax = Math.max(2, maxLabels);

  const firstBar = bars[start];
  const lastBar = bars[end];
  const spansMultipleDays = firstBar.tradingDate !== lastBar.tradingDate;

  if (timespan === 'day' || timespan === 'week') {
    const showYear = firstBar.tradingDate.slice(0, 4) !== lastBar.tradingDate.slice(0, 4);
    const step = Math.max(1, Math.ceil(barCount / safeMax));
    const ticks: XAxisTick[] = [];
    for (let i = start; i <= end; i += step) {
      ticks.push({
        index: i,
        label: formatTradingDateShort(bars[i].tradingDate, showYear),
        isMajor: true,
      });
    }
    return ticks;
  }

  // Multi-day intraday: align strictly to local day starts and 12:00 midday marks
  if (spansMultipleDays) {
    const prevDateKey = start > 0 ? getLocalBarParts(bars[start - 1].t, timeZone).dateKey : '';
    const dayStarts: XAxisTick[] = [];
    const middayTicks: XAxisTick[] = [];
    const middaySeen = new Set<string>();
    let lastDateKey = prevDateKey;

    for (let i = start; i <= end; i++) {
      const lp = getLocalBarParts(bars[i].t, timeZone);
      if (lp.dateKey !== lastDateKey) {
        dayStarts.push({
          index: i,
          label: `${lp.monthShort} ${lp.dayNum}`,
          isMajor: true,
        });
        lastDateKey = lp.dateKey;
      }

      if (!middaySeen.has(lp.dateKey) && lp.hour === 12 && lp.minute <= 5) {
        middaySeen.add(lp.dateKey);
        middayTicks.push({
          index: i,
          label: '12:00',
          isMajor: false,
        });
      }
    }

    if (dayStarts.length === 0) {
      const firstLp = getLocalBarParts(bars[start].t, timeZone);
      dayStarts.push({
        index: start,
        label: `${firstLp.monthShort} ${firstLp.dayNum}`,
        isMajor: true,
      });
    }

    const pxPerDay = plotWidth / Math.max(1, dayStarts.length);
    if (dayStarts.length <= safeMax) {
      if (pxPerDay >= 105 && middayTicks.length > 0) {
        const merged = [...dayStarts, ...middayTicks];
        merged.sort((a, b) => a.index - b.index);
        return merged;
      }
      return dayStarts;
    }

    const step = Math.ceil(dayStarts.length / safeMax);
    return dayStarts.filter((_, idx) => idx % step === 0);
  }

  // Single-day intraday: prefer whole-hour then half-hour marks
  const hourTicks: XAxisTick[] = [];
  const halfHourTicks: XAxisTick[] = [];
  for (let i = start; i <= end; i++) {
    const lp = getLocalBarParts(bars[i].t, timeZone);
    if (lp.minute === 0) {
      const hh = String(lp.hour).padStart(2, '0');
      const tick: XAxisTick = { index: i, label: `${hh}:00`, isMajor: true };
      hourTicks.push(tick);
      halfHourTicks.push(tick);
    } else if (lp.minute === 30) {
      const hh = String(lp.hour).padStart(2, '0');
      halfHourTicks.push({ index: i, label: `${hh}:30`, isMajor: false });
    }
  }

  const chosen =
    halfHourTicks.length >= 2 && halfHourTicks.length <= safeMax
      ? halfHourTicks
      : hourTicks.length >= 2
        ? hourTicks
        : null;

  if (chosen) {
    const step = Math.max(1, Math.ceil(chosen.length / safeMax));
    return chosen.filter((_, idx) => idx % step === 0);
  }

  const step = Math.max(1, Math.ceil(barCount / safeMax));
  const ticks: XAxisTick[] = [];
  for (let i = start; i <= end; i += step) {
    ticks.push({
      index: i,
      label: formatBarAxisLabel(bars[i], timespan, timeZone, false, false),
      isMajor: false,
    });
  }
  return ticks;
}

