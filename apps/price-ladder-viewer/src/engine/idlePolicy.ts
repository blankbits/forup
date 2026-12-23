/**
 * Shared scale-to-zero idle and tab-visibility policy for live browser feeds.
 *
 * Matches `apps/massive-ingest` (10-minute inactivity sleep) while adding a short
 * hidden-tab grace period so quick tab switches do not churn WebSocket connections.
 */

export const IDLE_SLEEP_AFTER_MS = 10 * 60 * 1000;
export const HIDDEN_PAUSE_MS = 30_000;
export const IDLE_CHECK_INTERVAL_MS = 15_000;
export const ACTIVITY_THROTTLE_MS = 5_000;

export type FeedPauseReason = 'idle' | 'hidden';

export function isIdleExpired(
  lastInteractionMs: number,
  nowMs: number,
  thresholdMs: number = IDLE_SLEEP_AFTER_MS
): boolean {
  return nowMs - lastInteractionMs >= thresholdMs;
}

export function pauseMessageForReason(reason: FeedPauseReason): string {
  return reason === 'hidden'
    ? 'Paused while tab is hidden'
    : 'Paused (idle) — interact to resume';
}
