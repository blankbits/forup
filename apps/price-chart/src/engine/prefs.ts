import {
  DEFAULT_TIME_ZONE,
  defaultBarSizeForPeriod,
  estimatePeriodTradingDays,
  isBarSizeAllowed,
  isValidTimeZone,
} from './chartMath';
import {
  BAR_SIZE_OPTIONS,
  DEFAULT_PRESET,
  DEFAULT_SYMBOL,
  PERIOD_PRESETS,
  type AppMode,
  type BarSizeId,
  type ChartType,
  type PeriodPresetId,
} from '../types/chart';

const STORAGE_KEY = 'forup-price-chart-prefs-v2';
const LEGACY_STORAGE_KEY = 'forup-price-chart-prefs-v1';

export interface SavedPrefs {
  mode: AppMode;
  symbol: string;
  preset: PeriodPresetId;
  barSize: BarSizeId;
  chartType: ChartType;
  showHighLow: boolean;
  showVolumeProfile: boolean;
  adjusted: boolean;
  extendedHours: boolean;
  timeZone: string;
}

export const DEFAULT_PREFS: SavedPrefs = {
  mode: 'live',
  symbol: DEFAULT_SYMBOL,
  preset: DEFAULT_PRESET,
  barSize: defaultBarSizeForPeriod(DEFAULT_PRESET),
  chartType: 'candlestick',
  showHighLow: true,
  showVolumeProfile: false,
  adjusted: true,
  extendedHours: false,
  timeZone: DEFAULT_TIME_ZONE,
};

export function loadPrefs(): SavedPrefs {
  try {
    const rawV2 = window.localStorage.getItem(STORAGE_KEY);
    const isLegacyMigration = !rawV2;
    const raw = rawV2 ?? window.localStorage.getItem(LEGACY_STORAGE_KEY);
    if (!raw) return DEFAULT_PREFS;
    const p = JSON.parse(raw) as Partial<SavedPrefs>;
    const mode: AppMode = p.mode === 'historical' || p.mode === 'live' ? p.mode : DEFAULT_PREFS.mode;
    const rawPreset: PeriodPresetId = PERIOD_PRESETS.some((o) => o.id === p.preset)
      ? (p.preset as PeriodPresetId)
      : DEFAULT_PREFS.preset;
    const preset: PeriodPresetId = mode === 'historical' && rawPreset === 'today' ? '1td' : rawPreset;
    const barSize: BarSizeId = BAR_SIZE_OPTIONS.some((o) => o.id === p.barSize)
      ? (p.barSize as BarSizeId)
      : defaultBarSizeForPeriod(preset);
    const safeBarSize: BarSizeId =
      preset !== 'custom' && !isBarSizeAllowed(barSize, mode, estimatePeriodTradingDays(preset, '', ''))
        ? defaultBarSizeForPeriod(preset)
        : barSize;
    return {
      mode,
      symbol:
        typeof p.symbol === 'string' && p.symbol.trim()
          ? p.symbol.trim().toUpperCase().slice(0, 20)
          : DEFAULT_PREFS.symbol,
      preset,
      barSize: safeBarSize,
      chartType:
        !isLegacyMigration && (p.chartType === 'candlestick' || p.chartType === 'line')
          ? p.chartType
          : DEFAULT_PREFS.chartType,
      showHighLow: typeof p.showHighLow === 'boolean' ? p.showHighLow : DEFAULT_PREFS.showHighLow,
      showVolumeProfile:
        typeof p.showVolumeProfile === 'boolean'
          ? p.showVolumeProfile
          : DEFAULT_PREFS.showVolumeProfile,
      adjusted: typeof p.adjusted === 'boolean' ? p.adjusted : DEFAULT_PREFS.adjusted,
      extendedHours:
        typeof p.extendedHours === 'boolean' ? p.extendedHours : DEFAULT_PREFS.extendedHours,
      timeZone:
        typeof p.timeZone === 'string' && isValidTimeZone(p.timeZone)
          ? p.timeZone
          : DEFAULT_PREFS.timeZone,
    };
  } catch {
    return DEFAULT_PREFS;
  }
}

export function savePrefs(payload: SavedPrefs): void {
  try {
    window.localStorage.setItem(STORAGE_KEY, JSON.stringify(payload));
  } catch {
    // ignore storage errors
  }
}
