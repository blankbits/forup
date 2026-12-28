export const HIDDEN_TAB_GRACE_MS: number;
export const IDLE_SLEEP_AFTER_MS: number;
export const IDLE_CHECK_INTERVAL_MS: number;
export const DEFAULT_TIME_ZONE: string;

export interface TimeZoneOption {
  id: string;
  value: string;
  label: string;
  short: string;
}

export const TIME_ZONE_OPTIONS: TimeZoneOption[];

export type PauseReason = 'hidden' | 'inactive' | null;

export function isValidTimeZone(tz: string): boolean;
export function getNyDateString(epochMs: number): string;
export function getIsoMondayDate(dateStr: string): string;
export function nyWallClockToUtcMs(
  dateStr: string,
  hour?: number,
  minute?: number,
  second?: number
): number;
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

export type ConnectionAlertSource = 'MASSIVE' | 'GCP';
export type ConnectionAlertSeverity = 'error' | 'warn';

export interface ConnectionAlert {
  source: ConnectionAlertSource;
  severity: ConnectionAlertSeverity;
  message: string;
  occurredAt: number;
}

export function formatAlertTime(epochMs: number, timeZone?: string): string;

export function classifyConnectionError(params?: {
  source?: ConnectionAlertSource | string;
  status?: number | null;
  message?: string;
  fallbackMessage?: string;
}): {
  source: ConnectionAlertSource;
  severity: ConnectionAlertSeverity;
  message: string;
};

export function computeReconnectDelayMs(
  attempt: number,
  baseMs?: number,
  maxMs?: number
): number;
