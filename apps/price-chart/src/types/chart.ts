import {
  BAR_SIZES,
  BAR_SIZE_SPECS,
  DEFAULT_PRESET,
  PERIOD_PRESETS,
  type PeriodPreset as PeriodPresetOption,
  type PeriodPresetId,
} from '../../barScaling.js';

export type AppMode = 'live' | 'historical';

export type { PeriodPresetId, PeriodPresetOption };
export { DEFAULT_PRESET, PERIOD_PRESETS };

export type ChartType = 'line' | 'candlestick';

export type BarTimespan = 'minute' | 'hour' | 'day' | 'week';

export type BarSizeId = '1m' | '5m' | '15m' | '30m' | '1h' | '1D' | '1W';

export interface BarSizeOption {
  id: BarSizeId;
  label: string;
  maxTradingDaysLive: number | null;
  maxTradingDaysHistorical: number | null;
}

export const BAR_SIZE_OPTIONS: ReadonlyArray<BarSizeOption> = BAR_SIZES.map((id) => {
  const spec = BAR_SIZE_SPECS[id];
  return {
    id,
    label: spec.barSize,
    maxTradingDaysLive: spec.maxTradingDaysLive,
    maxTradingDaysHistorical: spec.maxTradingDaysHistorical,
  };
});

export const DEFAULT_SYMBOL = 'SPY';

export const POPULAR_SYMBOLS: ReadonlyArray<string> = [
  'SPY',
  'QQQ',
  'IWM',
  'AAPL',
  'MSFT',
  'NVDA',
  'AMZN',
  'GOOGL',
  'META',
  'TSLA',
  'BRK.B',
  'JPM',
  'XOM',
  'AMD',
  'NFLX',
];

export interface OhlcvBar {
  /** Epoch milliseconds */
  t: number;
  /** Canonical trading date YYYY-MM-DD (prevents UTC vs ET off-by-one shifts) */
  tradingDate: string;
  o: number;
  h: number;
  l: number;
  c: number;
  v: number;
  n: number;
}

export interface BarsResponse {
  ok: boolean;
  mode: AppMode;
  symbol: string;
  preset: PeriodPresetId;
  barSize: string;
  multiplier: number;
  timespan: BarTimespan;
  bucketSec: number;
  adjusted: boolean;
  extendedHours: boolean;
  extendedFallback: boolean;
  fallbackToDaily: boolean;
  truncated?: boolean;
  fromDate: string;
  toDate: string;
  tradingDays: number;
  periodHigh: number | null;
  periodLow: number | null;
  totalVolume: number;
  bars: OhlcvBar[];
  message?: string;
}

export interface HistoricalAvailability {
  ok: boolean;
  minDate: string | null;
  maxDate: string | null;
  minuteMinDate: string | null;
  minuteMaxDate: string | null;
  dayCount: number;
  minuteCount: number;
  dates: string[];
  message?: string;
}

export type LiveSocketState = 'idle' | 'connecting' | 'live' | 'paused' | 'error';

export interface ViewRange {
  startIndex: number;
  endIndex: number;
}
