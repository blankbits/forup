import { useEffect, useRef } from 'react';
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
}

export interface LiveBarTarget {
  symbol: string;
  timespan: BarsResponse['timespan'];
  bucketSec: number;
  extendedHours: boolean;
}

export interface LiveBackfillSuccess {
  meta: Omit<BarsResponse, 'bars'>;
  bars: OhlcvBar[];
  viewRange: ViewRange;
}

interface RefLike<T> {
  current: T;
}

export interface LiveBackfillControllerDeps {
  queryRef: RefLike<LiveBackfillQuery>;
  pauseReasonRef: RefLike<FeedPauseReason | null>;
  barsRef: RefLike<OhlcvBar[]>;
  viewRangeRef: RefLike<ViewRange>;
  followTailRef: RefLike<boolean>;
  metaRef: RefLike<LiveBarTarget | null>;
  onSuccessRef: RefLike<(result: LiveBackfillSuccess) => void>;
  onErrorRef: RefLike<(alert: ConnectionAlert) => void>;
  fetchImpl?: typeof fetch;
  nowImpl?: () => number;
}

interface UseLiveBackfillOptions {
  queryRef: RefLike<LiveBackfillQuery>;
  pauseReasonRef: RefLike<FeedPauseReason | null>;
  barsRef: RefLike<OhlcvBar[]>;
  viewRangeRef: RefLike<ViewRange>;
  followTailRef: RefLike<boolean>;
  metaRef: RefLike<LiveBarTarget | null>;
  onSuccess: (result: LiveBackfillSuccess) => void;
  onError: (alert: ConnectionAlert) => void;
}

const MAX_BUFFERED_EVENTS = 5_000;

/**
 * React-independent controller for silent live REST backfills.
 * Reads `pauseReasonRef.current` directly as the single source of truth so
 * synchronous pause -> resume transitions trigger backfill immediately without
 * waiting for an async React render.
 */
export function createLiveBackfillController({
  queryRef,
  pauseReasonRef,
  barsRef,
  viewRangeRef,
  followTailRef,
  metaRef,
  onSuccessRef,
  onErrorRef,
  fetchImpl = globalThis.fetch,
  nowImpl = () => Date.now(),
}: LiveBackfillControllerDeps) {
  let activeController: AbortController | null = null;
  let activeBuffer: MassiveLiveEvent[] | null = null;

  const cancelBackfill = () => {
    if (activeController) {
      activeController.abort();
      activeController = null;
    }
    activeBuffer = null;
  };

  const bufferLiveEvent = (event: MassiveLiveEvent) => {
    if (activeBuffer !== null && activeBuffer.length < MAX_BUFFERED_EVENTS) {
      activeBuffer.push(event);
    }
  };

  const triggerBackfill = () => {
    const q = queryRef.current;
    if (q.mode !== 'live' || pauseReasonRef.current !== null) return;
    if (q.preset === 'custom' && (!q.customFrom || !q.customTo || q.customFrom > q.customTo)) {
      return;
    }
    if (q.preset === 'custom' && q.customTo < getNyDateString(nowImpl())) {
      return;
    }

    cancelBackfill();
    const controller = new AbortController();
    activeController = controller;
    const backfillStartedAt = nowImpl();
    const buffer: MassiveLiveEvent[] = [];
    activeBuffer = buffer;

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

    fetchImpl(`/api/live/bars?${params.toString()}`, { signal: controller.signal })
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
        if (activeBuffer === buffer) activeBuffer = null;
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
        if (activeBuffer === buffer) activeBuffer = null;
        const rawMsg = err instanceof Error ? err.message : String(err);
        const status = (err as { status?: number })?.status ?? null;
        onErrorRef.current({
          ...classifyConnectionError({ source: 'MASSIVE', status, message: rawMsg }),
          occurredAt: nowImpl(),
        });
      })
      .finally(() => {
        if (activeController === controller) activeController = null;
      });
  };

  return { triggerBackfill, cancelBackfill, bufferLiveEvent };
}

export function useLiveBackfill({
  queryRef,
  pauseReasonRef,
  barsRef,
  viewRangeRef,
  followTailRef,
  metaRef,
  onSuccess,
  onError,
}: UseLiveBackfillOptions) {
  const onSuccessRef = useRef(onSuccess);
  const onErrorRef = useRef(onError);
  onSuccessRef.current = onSuccess;
  onErrorRef.current = onError;

  const controllerRef = useRef<ReturnType<typeof createLiveBackfillController> | null>(null);
  if (controllerRef.current === null) {
    controllerRef.current = createLiveBackfillController({
      queryRef,
      pauseReasonRef,
      barsRef,
      viewRangeRef,
      followTailRef,
      metaRef,
      onSuccessRef,
      onErrorRef,
    });
  }

  const controller = controllerRef.current;
  useEffect(() => controller.cancelBackfill, [controller]);

  return controller;
}
