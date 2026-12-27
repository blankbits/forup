export type AppMode = 'live' | 'historical';

export type PeriodPresetId = 'today' | '1td' | '5td' | '20td' | '60td' | '1y' | 'custom';

export type ChartType = 'line' | 'candlestick';

export type BarTimespan = 'minute' | 'day' | 'week';

export interface PeriodPresetOption {
  id: PeriodPresetId;
  label: string;
  tradingDays: number | null;
}

export const PERIOD_PRESETS: ReadonlyArray<PeriodPresetOption> = [
  { id: 'today', label: 'Today', tradingDays: 1 },
  { id: '1td', label: '1td', tradingDays: 1 },
  { id: '5td', label: '5td', tradingDays: 5 },
  { id: '20td', label: '20td', tradingDays: 20 },
  { id: '60td', label: '60td', tradingDays: 60 },
  { id: '1y', label: '1 Year', tradingDays: 252 },
  { id: 'custom', label: 'Custom', tradingDays: null },
];

export const DEFAULT_PRESET: PeriodPresetId = '60td';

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
