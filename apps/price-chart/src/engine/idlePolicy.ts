/**
 * Shared scale-to-zero idle and tab-visibility policy matching apps/price-ladder-viewer.
 */
import {
  HIDDEN_TAB_GRACE_MS,
  IDLE_CHECK_INTERVAL_MS,
  IDLE_SLEEP_AFTER_MS,
} from 'forup-node-lake/browser';

export { HIDDEN_TAB_GRACE_MS as HIDDEN_PAUSE_MS, IDLE_CHECK_INTERVAL_MS, IDLE_SLEEP_AFTER_MS };

export type FeedPauseReason = 'idle' | 'hidden';

export function pauseMessageForReason(reason: FeedPauseReason): string {
  return reason === 'hidden'
    ? 'Paused while tab is hidden'
    : 'Paused (idle) — interact to resume';
}
