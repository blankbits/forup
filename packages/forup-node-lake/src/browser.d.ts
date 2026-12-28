export const HIDDEN_TAB_GRACE_MS: number;
export const IDLE_SLEEP_AFTER_MS: number;
export const IDLE_CHECK_INTERVAL_MS: number;
export const DEFAULT_TIME_ZONE: string;

export interface TimeZoneOption {
  id: string;
  label: string;
  short: string;
}

export const TIME_ZONE_OPTIONS: TimeZoneOption[];

export type PauseReason = 'hidden' | 'inactive' | null;

export function isValidTimeZone(tz: string): boolean;
export function getNyDateString(epochMs: number): string;
export function formatCompactNumber(value: number): string;

export function shouldPauseForIdle(params: {
  isHidden: boolean;
  hiddenSinceMs: number | null;
  lastActivityMs: number;
  nowMs: number;
  hiddenGraceMs?: number;
  idleSleepMs?: number;
}): PauseReason;

export function createIdleController(params: {
  onPause: (reason: Exclude<PauseReason, null>) => void;
  onResume: () => void;
  hiddenGraceMs?: number;
  idleSleepMs?: number;
  checkIntervalMs?: number;
}): {
  getPausedReason: () => PauseReason;
  manualResume: () => void;
  destroy: () => void;
};
