/**
 * Browser-safe shared utilities for `forup` Node/Vite SPAs (`price-chart`, `price-ladder-viewer`).
 * Strictly zero Node built-ins and zero external dependencies.
 */

export const HIDDEN_TAB_GRACE_MS = 30_000;
export const IDLE_SLEEP_AFTER_MS = 10 * 60_000;
export const IDLE_CHECK_INTERVAL_MS = 15_000;

export const DEFAULT_TIME_ZONE = 'America/New_York';

export const TIME_ZONE_OPTIONS = [
  { id: 'America/New_York', value: 'America/New_York', label: 'Eastern (ET)', short: 'ET' },
  { id: 'America/Chicago', value: 'America/Chicago', label: 'Central (CT)', short: 'CT' },
  { id: 'America/Los_Angeles', value: 'America/Los_Angeles', label: 'Pacific (PT)', short: 'PT' },
  { id: 'UTC', value: 'UTC', label: 'UTC', short: 'UTC' },
  { id: 'Europe/London', value: 'Europe/London', label: 'London (GMT/BST)', short: 'LON' },
  { id: 'Europe/Berlin', value: 'Europe/Berlin', label: 'Frankfurt (CET/CEST)', short: 'CET' },
  { id: 'Asia/Tokyo', value: 'Asia/Tokyo', label: 'Tokyo (JST)', short: 'JST' },
  { id: 'Asia/Hong_Kong', value: 'Asia/Hong_Kong', label: 'Hong Kong (HKT)', short: 'HKT' },
  { id: 'Australia/Sydney', value: 'Australia/Sydney', label: 'Sydney (AET)', short: 'SYD' },
];

export function isValidTimeZone(tz) {
  if (typeof tz !== 'string' || !tz.trim()) return false;
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: tz.trim() });
    return true;
  } catch {
    return false;
  }
}

const nyDateFormatter = new Intl.DateTimeFormat('en-CA', {
  timeZone: 'America/New_York',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
});

export function getNyDateString(epochMs) {
  return nyDateFormatter.format(new Date(epochMs));
}

export function getIsoMondayDate(dateStr) {
  const [y, m, d] = String(dateStr).split('-').map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  const dow = dt.getUTCDay();
  const diffToMon = dow === 0 ? -6 : 1 - dow;
  dt.setUTCDate(dt.getUTCDate() + diffToMon);
  return dt.toISOString().slice(0, 10);
}

export function formatCompactNumber(value) {
  const abs = Math.abs(value);
  if (abs >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(2)}B`;
  if (abs >= 1_000_000) return `${(value / 1_000_000).toFixed(2)}M`;
  if (abs >= 10_000) return `${(value / 1_000).toFixed(1)}K`;
  if (abs >= 1_000) return `${(value / 1_000).toFixed(2)}K`;
  return String(Math.round(value));
}

export function shouldPauseForIdle({
  isHidden,
  hiddenSinceMs,
  lastActivityMs,
  nowMs,
  hiddenGraceMs = HIDDEN_TAB_GRACE_MS,
  idleSleepMs = IDLE_SLEEP_AFTER_MS,
}) {
  if (isHidden && hiddenSinceMs !== null && nowMs - hiddenSinceMs >= hiddenGraceMs) {
    return 'hidden';
  }
  if (nowMs - lastActivityMs >= idleSleepMs) {
    return 'inactive';
  }
  return null;
}

export function createIdleController({
  onPause,
  onResume,
  hiddenGraceMs = HIDDEN_TAB_GRACE_MS,
  idleSleepMs = IDLE_SLEEP_AFTER_MS,
  checkIntervalMs = IDLE_CHECK_INTERVAL_MS,
}) {
  let pausedReason = null;
  let hiddenSinceMs =
    typeof document !== 'undefined' && document.hidden ? Date.now() : null;
  let lastActivityMs = Date.now();
  let timer = null;

  const evaluate = () => {
    const nowMs = Date.now();
    const isHidden = typeof document !== 'undefined' ? Boolean(document.hidden) : false;
    const reason = shouldPauseForIdle({
      isHidden,
      hiddenSinceMs,
      lastActivityMs,
      nowMs,
      hiddenGraceMs,
      idleSleepMs,
    });
    if (reason && pausedReason === null) {
      pausedReason = reason;
      onPause(reason);
    }
  };

  const resumeIfNeeded = () => {
    lastActivityMs = Date.now();
    if (pausedReason !== null) {
      pausedReason = null;
      onResume();
    }
  };

  const onVisibility = () => {
    if (document.hidden) {
      hiddenSinceMs = Date.now();
    } else {
      hiddenSinceMs = null;
      resumeIfNeeded();
    }
  };

  const onActivity = () => {
    if (typeof document !== 'undefined' && document.hidden) return;
    resumeIfNeeded();
  };

  if (typeof window !== 'undefined' && typeof document !== 'undefined') {
    document.addEventListener('visibilitychange', onVisibility);
    window.addEventListener('pointerdown', onActivity, { passive: true });
    window.addEventListener('keydown', onActivity, { passive: true });
    window.addEventListener('wheel', onActivity, { passive: true });
    timer = window.setInterval(evaluate, checkIntervalMs);
  }

  return {
    getPausedReason: () => pausedReason,
    manualResume: () => {
      hiddenSinceMs = null;
      resumeIfNeeded();
    },
    destroy: () => {
      if (typeof window !== 'undefined' && typeof document !== 'undefined') {
        document.removeEventListener('visibilitychange', onVisibility);
        window.removeEventListener('pointerdown', onActivity);
        window.removeEventListener('keydown', onActivity);
        window.removeEventListener('wheel', onActivity);
        if (timer !== null) {
          window.clearInterval(timer);
          timer = null;
        }
      }
    },
  };
}

export function formatAlertTime(epochMs, timeZone = DEFAULT_TIME_ZONE) {
  const ts = typeof epochMs === 'number' && Number.isFinite(epochMs) ? epochMs : Date.now();
  const safeTz = isValidTimeZone(timeZone) ? timeZone.trim() : DEFAULT_TIME_ZONE;
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone: safeTz,
      hourCycle: 'h23',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      timeZoneName: 'short',
    }).formatToParts(new Date(ts));
    let hour = '00';
    let minute = '00';
    let second = '00';
    let abbr = '';
    for (const part of parts) {
      if (part.type === 'hour') hour = part.value === '24' ? '00' : part.value;
      else if (part.type === 'minute') minute = part.value;
      else if (part.type === 'second') second = part.value;
      else if (part.type === 'timeZoneName') abbr = part.value;
    }
    return abbr ? `${hour}:${minute}:${second} ${abbr}` : `${hour}:${minute}:${second}`;
  } catch {
    return `${new Date(ts).toISOString().slice(11, 19)} UTC`;
  }
}

export function classifyConnectionError({
  source = 'GCP',
  status = null,
  message = '',
  fallbackMessage = '',
} = {}) {
  const raw = String(message || '')
    .trim()
    .replace(/^(Error|TypeError|NetworkError)\s*:\s*/i, '')
    .replace(/\s+/g, ' ')
    .trim();
  const lower = raw.toLowerCase();

  const isRateLimit =
    status === 429 ||
    /\b429\b/.test(lower) ||
    lower.includes('rate limit') ||
    lower.includes('too many requests');

  let resolvedSource = String(source || 'GCP').toUpperCase() === 'MASSIVE' ? 'MASSIVE' : 'GCP';
  if (lower.includes('massive') || lower.includes('polygon')) {
    resolvedSource = 'MASSIVE';
  } else if (
    lower.includes('gcs') ||
    lower.includes('gcp') ||
    lower.includes('bigquery') ||
    lower.includes('parquet') ||
    lower.includes('bucket') ||
    lower.includes('storage')
  ) {
    resolvedSource = 'GCP';
  }

  const severity = isRateLimit ? 'warn' : 'error';
  const finalMessage =
    raw ||
    fallbackMessage ||
    (isRateLimit
      ? 'API rate limit reached — retrying automatically'
      : resolvedSource === 'MASSIVE'
        ? 'Unable to reach Massive API'
        : 'Unable to reach GCP storage');

  return {
    source: resolvedSource,
    severity,
    message: finalMessage,
  };
}

export function computeReconnectDelayMs(attempt, baseMs = 1000, maxMs = 15_000) {
  const safeAttempt = Math.max(0, Number.isFinite(attempt) ? Math.floor(attempt) : 0);
  const safeBase = Math.max(100, Number.isFinite(baseMs) ? baseMs : 1000);
  const safeMax = Math.max(safeBase, Number.isFinite(maxMs) ? maxMs : 15_000);
  return Math.min(safeMax, Math.round(safeBase * 1.8 ** safeAttempt));
}

const nyWallPartsFormatter = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York',
  hourCycle: 'h23',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
});

export function nyWallClockToUtcMs(dateStr, hour = 0, minute = 0, second = 0) {
  const [y, m, d] = String(dateStr).split('-').map(Number);
  const targetWallMs = Date.UTC(y, m - 1, d, hour, minute, second, 0);
  let guess = targetWallMs;
  for (let i = 0; i < 4; i++) {
    const parts = nyWallPartsFormatter.formatToParts(new Date(guess));
    const map = {};
    for (const part of parts) {
      if (part.type !== 'literal') map[part.type] = Number(part.value);
    }
    const wallHour = map.hour === 24 ? 0 : map.hour;
    const seenWallMs = Date.UTC(
      map.year,
      map.month - 1,
      map.day,
      wallHour,
      map.minute,
      map.second,
      0
    );
    const diff = targetWallMs - seenWallMs;
    if (diff === 0) break;
    guess += diff;
  }
  return guess;
}

