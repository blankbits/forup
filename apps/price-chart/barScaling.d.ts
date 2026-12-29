export { getNyDateString, nyWallClockToUtcMs } from 'forup-node-lake/browser';

export type BarSize = '1m' | '5m' | '15m' | '30m' | '1h' | '1D' | '1W';
export type PeriodPresetId = 'today' | '1td' | '5td' | '20td' | '60td' | '1y' | 'custom';

export interface PeriodPreset {
  readonly id: PeriodPresetId;
  readonly label: string;
  readonly tradingDays: number | null;
}

export interface BarSizeSpec {
  readonly barSize: BarSize;
  readonly multiplier: number;
  readonly timespan: 'minute' | 'hour' | 'day' | 'week';
  readonly dataset: 'minute_aggs_v1' | 'day_aggs_v1';
  readonly bucketSec: number;
  readonly maxTradingDaysLive: number | null;
  readonly maxTradingDaysHistorical: number | null;
}

export interface PeriodSummary {
  periodHigh: number | null;
  periodLow: number | null;
  totalVolume: number;
  tradingDays: number;
}

export const DEFAULT_PRESET: PeriodPresetId;
export const PERIOD_PRESETS: readonly PeriodPreset[];
export const BAR_SIZES: readonly BarSize[];
export const BAR_SIZE_SPECS: Readonly<Record<BarSize, BarSizeSpec>>;

export function isValidPreset(preset: unknown): preset is PeriodPresetId;
export function isValidBarSize(value: unknown): value is BarSize;
export function getMaxTradingDaysForBarSize(
  barSize: string,
  mode?: 'live' | 'historical',
): number | null;
export function isValidDateString(value: unknown): value is string;
export function isNyseEarlyCloseDate(dateStr: string): boolean;
export function getNyRthCloseMinute(dateStr: string): number;
export function getNyRthBoundsNs(dateStr: string): { startNs: bigint; endNs: bigint };
export function getDailyBarTradingDate(epochMs: number): string;
export function isNyRthBar(epochMs: number, bucketSec?: number): boolean;
export function isNyRthTimestamp(epochMs: number): boolean;
export function addCalendarDays(dateStr: string, delta: number): string;
export function estimateTradingDays(fromDate: string, toDate: string): number;
export function resolveBarSpec(options?: {
  preset?: string;
  tradingDayCount?: number;
  barSize?: '' | 'auto' | BarSize;
}): BarSizeSpec;
export function resolveBarSpec(options: {
  preset?: string;
  tradingDayCount?: number;
  barSize: string;
}): BarSizeSpec | null;
export function computePeriodSummary(
  bars: readonly { h: number; l: number; v?: number; tradingDate?: string; [key: string]: unknown }[],
): PeriodSummary;
