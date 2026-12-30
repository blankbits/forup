import { useCallback, useEffect, useRef } from 'react';
import {
  classifyConnectionError,
  getNyDateString,
  type ConnectionAlert,
} from 'forup-node-lake/browser';
import type {
  AppMode,
  BarSizeId,
  BarsResponse,
  OhlcvBar,
  PeriodPresetId,
  ViewRange,
} from '../types/chart';
import type { FeedPauseReason } from '../engine/idlePolicy';
import {
  mergeBackfillBars,
  reconcileViewRangeAfterBackfill,
  type MassiveLiveEvent,
} from '../engine/liveBarUpdater';

export interface LiveBackfillQuery {
  mode: AppMode;
  symbol: string;
  preset: PeriodPresetId;
  barSize: BarSizeId;
  adjusted: boolean;
  extendedHours: boolean;
  customFrom: string;
  customTo: string;
  pauseReason: FeedPauseReason | null;
}

export interface LiveBarTarget {
  symbol: string;
  timespan: BarsResponse['timespan'];
  bucketSec: number;
  extendedHours: boolean;
}

interface UseLiveBackfillOptions {
  queryRef: React.MutableRefObject<LiveBackfillQuery>;
  barsRef: React.MutableRefObject<OhlcvBar[]>;
  viewRangeRef: React.MutableRefObject<ViewRange>;
  followTailRef: React.MutableRefObject<boolean>;
  metaRef: React.MutableRefObject<LiveBarTarget | null>;
  onSuccess: (result: {
    meta: Omit<BarsResponse, 'bars'>;
    bars: OhlcvBar[];
    viewRange: ViewRange;
  }) => void;
  onError: (alert: ConnectionAlert) => void;
}

const MAX_BUFFERED_EVENTS = 5_000;

export function useLiveBackfill({
  queryRef,
  barsRef,
  viewRangeRef,
  followTailRef,
  metaRef,
  onSuccess,
  onError,
}: UseLiveBackfillOptions) {
  const controllerRef = useRef<AbortController | null>(null);
  const bufferRef = useRef<MassiveLiveEvent[] | null>(null);
  const onSuccessRef = useRef(onSuccess);
  const onErrorRef = useRef(onError);
  onSuccessRef.current = onSuccess;
  onErrorRef.current = onError;

  const cancelBackfill = useCallback(() => {
    if (controllerRef.current) {
      controllerRef.current.abort();
      controllerRef.current = null;
    }
    bufferRef.current = null;
  }, []);

  const bufferLiveEvent = useCallback((event: MassiveLiveEvent) => {
    if (bufferRef.current !== null && bufferRef.current.length < MAX_BUFFERED_EVENTS) {
      bufferRef.current.push(event);
    }
  }, []);

  const triggerBackfill = useCallback(() => {
    const q = queryRef.current;
    if (q.mode !== 'live' || q.pauseReason !== null) return;
    if (q.preset === 'custom' && (!q.customFrom || !q.customTo || q.customFrom > q.customTo)) {
      return;
    }
    if (q.preset === 'custom' && q.customTo < getNyDateString(Date.now())) {
      return;
    }

    cancelBackfill();
    const controller = new AbortController();
    controllerRef.current = controller;
    const backfillStartedAt = Date.now();
    const buffer: MassiveLiveEvent[] = [];
    bufferRef.current = buffer;

    const params = new URLSearchParams({
      symbol: q.symbol,
      preset: q.preset,
      barSize: q.barSize,
      adjusted: q.adjusted ? '1' : '0',
      extended: q.extendedHours ? '1' : '0',
    });
    if (q.preset === 'custom') {
      params.set('from', q.customFrom);
      params.set('to', q.customTo);
    }

    fetch(`/api/live/bars?${params.toString()}`, { signal: controller.signal })
      .then(async (res) => {
        const data = (await res.json()) as BarsResponse;
        if (!res.ok || !data.ok) {
          const err = new Error(
            data?.message || `Request failed (HTTP ${res.status})`
          ) as Error & { status?: number };
          err.status = res.status;
          throw err;
        }
        return data;
      })
      .then((data) => {
        if (controller.signal.aborted) return;
        if (bufferRef.current === buffer) bufferRef.current = null;
        const { bars: fetchedBars, ...meta } = data;
        const target: LiveBarTarget = {
          symbol: meta.symbol,
          timespan: meta.timespan,
          bucketSec: meta.bucketSec,
          extendedHours: Boolean(meta.extendedHours || meta.extendedFallback),
        };
        const merged = mergeBackfillBars(fetchedBars, buffer, target, backfillStartedAt);
        const nextRange = reconcileViewRangeAfterBackfill(
          barsRef.current,
          merged,
          viewRangeRef.current,
          followTailRef.current
        );
        metaRef.current = target;
        onSuccessRef.current({ meta, bars: merged, viewRange: nextRange });
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return;
        if (bufferRef.current === buffer) bufferRef.current = null;
        const rawMsg = err instanceof Error ? err.message : String(err);
        const status = (err as { status?: number })?.status ?? null;
        onErrorRef.current({
          ...classifyConnectionError({ source: 'MASSIVE', status, message: rawMsg }),
          occurredAt: Date.now(),
        });
      })
      .finally(() => {
        if (controllerRef.current === controller) controllerRef.current = null;
      });
  }, [cancelBackfill, queryRef, barsRef, viewRangeRef, followTailRef, metaRef]);

  useEffect(() => cancelBackfill, [cancelBackfill]);

  return { triggerBackfill, cancelBackfill, bufferLiveEvent };
}
