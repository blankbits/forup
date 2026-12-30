import { describe, expect, it } from 'vitest';
import type { ConnectionAlert } from 'forup-node-lake/browser';
import type { BarsResponse, OhlcvBar, ViewRange } from '../../types/chart';
import {
  createLiveBackfillController,
  type LiveBackfillQuery,
  type LiveBackfillSuccess,
  type LiveBarTarget,
} from '../../hooks/useLiveBackfill';
import type { FeedPauseReason } from '../idlePolicy';
import {
  applyLiveEventToBars,
  mergeBackfillBars,
  reconcileViewRangeAfterBackfill,
  type MassiveLiveEvent,
} from '../liveBarUpdater';

// 2026-12-28 10:00 ET (EST = UTC-5) -> 15:00:00Z
const T_10_00 = Date.parse('2026-12-28T15:00:00.000Z');
const MIN = 60_000;

function makeBar(t: number, o: number, h: number, l: number, c: number, v = 100, n = 1): OhlcvBar {
  return { t, tradingDate: '2026-12-28', o, h, l, c, v, n };
}

const OPTS_1M = {
  symbol: 'SPY',
  timespan: 'minute' as const,
  bucketSec: 60,
  extendedHours: false,
};

describe('applyLiveEventToBars', () => {
  it('updates current 1m bar and rolls over on new minute trade', () => {
    const initial = [makeBar(T_10_00, 500, 501, 499.5, 500.5, 100, 2)];
    const updated = applyLiveEventToBars(
      initial,
      { ev: 'T', sym: 'SPY', p: 502, s: 50, t: T_10_00 + 25_000 },
      OPTS_1M
    );
    expect(updated).toHaveLength(1);
    expect(updated[0]).toMatchObject({ o: 500, h: 502, l: 499.5, c: 502, v: 150, n: 3 });

    const rolled = applyLiveEventToBars(
      updated,
      { ev: 'T', sym: 'SPY', p: 501.5, s: 20, t: T_10_00 + MIN + 5_000 },
      OPTS_1M
    );
    expect(rolled).toHaveLength(2);
    expect(rolled[1]).toMatchObject({ t: T_10_00 + MIN, o: 501.5, h: 501.5, l: 501.5, c: 501.5, v: 20, n: 1 });
  });

  it('tracks odd-lot (condition 37) trades as volume-only without moving OHLC', () => {
    const initial = [makeBar(T_10_00, 500, 501, 499.5, 500.5, 100, 2)];
    const oddLot = applyLiveEventToBars(
      initial,
      { ev: 'T', sym: 'SPY', p: 550, s: 25, c: [37], t: T_10_00 + 10_000 },
      OPTS_1M
    );
    expect(oddLot[0]).toMatchObject({ o: 500, h: 501, l: 499.5, c: 500.5, v: 125, n: 3 });
  });

  it('replaces matching last AM bar while preserving trade count', () => {
    const initial = [makeBar(T_10_00, 500, 501, 499.5, 500.5, 100, 7)];
    const next = applyLiveEventToBars(
      initial,
      { ev: 'AM', sym: 'SPY', s: T_10_00, o: 500, h: 501.25, l: 499.25, c: 500.75, v: 250 },
      OPTS_1M
    );
    expect(next).toHaveLength(1);
    expect(next[0]).toMatchObject({ t: T_10_00, o: 500, h: 501.25, l: 499.25, c: 500.75, v: 250, n: 7 });
  });

  it('reconciles late AM for n-2 and n-3 without disturbing newer forming bar', () => {
    const initial = [
      makeBar(T_10_00, 500, 500.5, 499.5, 500.2, 80, 4),
      makeBar(T_10_00 + MIN, 500.2, 500.8, 500.0, 500.6, 90, 5),
      makeBar(T_10_00 + 2 * MIN, 500.6, 501.0, 500.5, 500.9, 10, 1),
    ];

    const afterPrev = applyLiveEventToBars(
      initial,
      { ev: 'AM', sym: 'SPY', s: T_10_00 + MIN, o: 500.1, h: 500.95, l: 499.9, c: 500.65, v: 140 },
      OPTS_1M
    );
    expect(afterPrev[1]).toMatchObject({ t: T_10_00 + MIN, o: 500.1, h: 500.95, l: 499.9, c: 500.65, v: 140, n: 5 });
    expect(afterPrev[2]).toEqual(initial[2]);

    const afterOlder = applyLiveEventToBars(
      afterPrev,
      { ev: 'AM', sym: 'SPY', s: T_10_00, o: 499.9, h: 500.55, l: 499.4, c: 500.25, v: 120 },
      OPTS_1M
    );
    expect(afterOlder[0]).toMatchObject({ t: T_10_00, o: 499.9, h: 500.55, l: 499.4, c: 500.25, v: 120, n: 4 });
    expect(afterOlder[2]).toEqual(initial[2]);
  });

  it('inserts a missing late AM minute in sorted chronological order', () => {
    const initial = [
      makeBar(T_10_00, 500, 500.5, 499.5, 500.2, 80, 2),
      makeBar(T_10_00 + 2 * MIN, 500.6, 501.0, 500.5, 500.9, 10, 1),
    ];
    const next = applyLiveEventToBars(
      initial,
      { ev: 'AM', sym: 'SPY', s: T_10_00 + MIN, o: 500.2, h: 500.6, l: 500.1, c: 500.5, v: 55 },
      OPTS_1M
    );
    expect(next.map((b) => b.t)).toEqual([T_10_00, T_10_00 + MIN, T_10_00 + 2 * MIN]);
    expect(next[1]).toMatchObject({ o: 500.2, h: 500.6, l: 500.1, c: 500.5, v: 55, n: 1 });
  });

  it('reconciles and splices late out-of-window AM events in chronological order', () => {
    const initial = [
      makeBar(T_10_00, 500, 501, 499, 500.5, 100, 2),
      makeBar(T_10_00 + 12 * MIN, 502, 503, 501, 502.5, 100, 2),
    ];
    const replaced = applyLiveEventToBars(
      initial,
      { ev: 'AM', sym: 'SPY', s: T_10_00, o: 499.5, h: 501.2, l: 499.1, c: 500.8, v: 180 },
      OPTS_1M
    );
    expect(replaced).toHaveLength(2);
    expect(replaced[0]).toMatchObject({ t: T_10_00, c: 500.8, v: 180, n: 2 });

    const spliced = applyLiveEventToBars(
      replaced,
      { ev: 'AM', sym: 'SPY', s: T_10_00 + MIN, o: 501, h: 501.5, l: 500.5, c: 501.2, v: 60 },
      OPTS_1M
    );
    expect(spliced.map((b) => b.t)).toEqual([T_10_00, T_10_00 + MIN, T_10_00 + 12 * MIN]);
    expect(spliced[1]).toMatchObject({ t: T_10_00 + MIN, c: 501.2, v: 60, n: 1 });
  });

  it('ignores AM events on non-1m bar sizes', () => {
    const initial = [makeBar(T_10_00, 500, 501, 499, 500.5, 100, 2)];
    const next = applyLiveEventToBars(
      initial,
      { ev: 'AM', sym: 'SPY', s: T_10_00, o: 499, h: 502, l: 498, c: 501, v: 500 },
      { ...OPTS_1M, bucketSec: 300 }
    );
    expect(next).toBe(initial);
  });

  it('filters RTH vs extended hours and rolls 5m, 1D, and 1W bars', () => {
    const preMarketTs = Date.parse('2026-12-28T13:30:00.000Z');
    const initial = [makeBar(T_10_00, 500, 501, 499, 500.5, 100, 1)];
    expect(
      applyLiveEventToBars(initial, { ev: 'T', sym: 'SPY', p: 498, s: 10, t: preMarketTs }, OPTS_1M)
    ).toBe(initial);

    const afterHoursTs = Date.parse('2026-12-28T21:30:00.000Z');
    const ext = applyLiveEventToBars(
      initial,
      { ev: 'T', sym: 'SPY', p: 503, s: 10, t: afterHoursTs },
      { ...OPTS_1M, extendedHours: true }
    );
    expect(ext).toHaveLength(2);
    expect(ext[1].c).toBe(503);

    const b5 = applyLiveEventToBars(
      [makeBar(T_10_00, 500, 501, 499, 500.5, 100, 1)],
      { ev: 'T', sym: 'SPY', p: 502, s: 25, t: T_10_00 + 5 * MIN + 1_000 },
      { ...OPTS_1M, bucketSec: 300 }
    );
    expect(b5).toHaveLength(2);
    expect(b5[1].t).toBe(T_10_00 + 5 * MIN);

    const mon = [makeBar(Date.UTC(2026, 11, 28), 500, 501, 499, 500.5, 100, 1)];
    const tue = applyLiveEventToBars(
      mon,
      { ev: 'T', sym: 'SPY', p: 504, s: 50, t: Date.parse('2026-12-29T15:00:00.000Z') },
      { symbol: 'SPY', timespan: 'day', bucketSec: 86400, extendedHours: false }
    );
    expect(tue).toHaveLength(2);
    expect(tue[1].tradingDate).toBe('2026-12-29');

    const sameWeek = applyLiveEventToBars(
      mon,
      { ev: 'T', sym: 'SPY', p: 505, s: 20, t: Date.parse('2026-12-29T15:00:00.000Z') },
      { symbol: 'SPY', timespan: 'week', bucketSec: 604800, extendedHours: false }
    );
    expect(sameWeek).toHaveLength(1);
    expect(sameWeek[0].c).toBe(505);

    const nextWeek = applyLiveEventToBars(
      sameWeek,
      { ev: 'T', sym: 'SPY', p: 510, s: 30, t: Date.parse('2027-01-04T15:00:00.000Z') },
      { symbol: 'SPY', timespan: 'week', bucketSec: 604800, extendedHours: false }
    );
    expect(nextWeek).toHaveLength(2);
    expect(nextWeek[1].tradingDate).toBe('2027-01-04');
  });
});

describe('mergeBackfillBars', () => {
  it('replays AM and post-start T events while skipping pre-start T events', () => {
    const backfillStartedAt = T_10_00 + 2 * MIN + 10_000;
    const fetchedBars = [
      makeBar(T_10_00, 500, 500.5, 499.5, 500.2, 100, 2),
      makeBar(T_10_00 + MIN, 500.2, 500.8, 500.0, 500.6, 150, 3),
      makeBar(T_10_00 + 2 * MIN, 500.6, 501.0, 500.5, 500.8, 40, 2),
    ];
    const bufferedEvents: MassiveLiveEvent[] = [
      { ev: 'T', sym: 'SPY', p: 500.7, s: 999, t: backfillStartedAt - 1_000 },
      { ev: 'AM', sym: 'SPY', s: T_10_00 + MIN, o: 500.2, h: 500.9, l: 500.0, c: 500.65, v: 180 },
      { ev: 'T', sym: 'SPY', p: 501.2, s: 25, t: backfillStartedAt + 1_000 },
      { ev: 'T', sym: 'SPY', p: 501.5, s: 10, t: T_10_00 + 3 * MIN + 2_000 },
    ];

    const merged = mergeBackfillBars(fetchedBars, bufferedEvents, OPTS_1M, backfillStartedAt);
    expect(merged).toHaveLength(4);
    expect(merged[1]).toMatchObject({ t: T_10_00 + MIN, h: 500.9, c: 500.65, v: 180 });
    expect(merged[2]).toMatchObject({ t: T_10_00 + 2 * MIN, h: 501.2, c: 501.2, v: 65 });
    expect(merged[3]).toMatchObject({ t: T_10_00 + 3 * MIN, o: 501.5, c: 501.5, v: 10 });
  });
});

describe('reconcileViewRangeAfterBackfill', () => {
  it('expands to full range when followTail is true', () => {
    const prev = [makeBar(T_10_00, 1, 1, 1, 1), makeBar(T_10_00 + MIN, 1, 1, 1, 1)];
    const next = [...prev, makeBar(T_10_00 + 2 * MIN, 1, 1, 1, 1), makeBar(T_10_00 + 3 * MIN, 1, 1, 1, 1)];
    expect(reconcileViewRangeAfterBackfill(prev, next, { startIndex: 0, endIndex: 1 }, true)).toEqual({
      startIndex: 0,
      endIndex: 3,
    });
  });

  it('preserves zoomed timestamp window across shifted head and appended tail', () => {
    const prev = [
      makeBar(T_10_00, 1, 1, 1, 1),
      makeBar(T_10_00 + MIN, 1, 1, 1, 1),
      makeBar(T_10_00 + 2 * MIN, 1, 1, 1, 1),
      makeBar(T_10_00 + 3 * MIN, 1, 1, 1, 1),
    ];
    const next = [
      makeBar(T_10_00 + MIN, 1, 1, 1, 1),
      makeBar(T_10_00 + 2 * MIN, 1, 1, 1, 1),
      makeBar(T_10_00 + 3 * MIN, 1, 1, 1, 1),
      makeBar(T_10_00 + 4 * MIN, 1, 1, 1, 1),
      makeBar(T_10_00 + 5 * MIN, 1, 1, 1, 1),
    ];
    expect(reconcileViewRangeAfterBackfill(prev, next, { startIndex: 1, endIndex: 2 }, false)).toEqual({
      startIndex: 0,
      endIndex: 1,
    });
  });
});

describe('createLiveBackfillController', () => {
  function setupController(fetchImpl: typeof fetch, nowMs: number) {
    const initialBars = [
      makeBar(T_10_00, 500, 500.5, 499.5, 500.2, 100, 2),
      makeBar(T_10_00 + MIN, 500.2, 500.8, 500.0, 500.6, 120, 3),
    ];
    const queryRef: { current: LiveBackfillQuery } = {
      current: {
        mode: 'live',
        symbol: 'SPY',
        preset: '1td',
        barSize: '1m',
        adjusted: true,
        extendedHours: false,
        customFrom: '2026-12-28',
        customTo: '2026-12-28',
      },
    };
    const pauseReasonRef: { current: FeedPauseReason | null } = { current: 'hidden' };
    const barsRef = { current: initialBars };
    const viewRangeRef: { current: ViewRange } = { current: { startIndex: 0, endIndex: 1 } };
    const followTailRef = { current: false };
    const metaRef: { current: LiveBarTarget | null } = { current: OPTS_1M };
    const successes: LiveBackfillSuccess[] = [];
    const errors: ConnectionAlert[] = [];
    const onSuccessRef = { current: (res: LiveBackfillSuccess) => successes.push(res) };
    const onErrorRef = { current: (alert: ConnectionAlert) => errors.push(alert) };

    const ctrl = createLiveBackfillController({
      queryRef,
      pauseReasonRef,
      barsRef,
      viewRangeRef,
      followTailRef,
      metaRef,
      onSuccessRef,
      onErrorRef,
      fetchImpl,
      nowImpl: () => nowMs,
    });

    return { ctrl, pauseReasonRef, barsRef, viewRangeRef, successes, errors };
  }

  it('skips fetch while paused and triggers immediately upon synchronous resume with WS buffering and zoom preservation', async () => {
    const backfillStartedAt = T_10_00 + 2 * MIN + 10_000;
    let resolveFetch!: (resp: Response) => void;
    let calls = 0;
    const fetchImpl: typeof fetch = () => {
      calls += 1;
      return new Promise<Response>((resolve) => {
        resolveFetch = resolve;
      });
    };

    const { ctrl, pauseReasonRef, successes, errors } = setupController(fetchImpl, backfillStartedAt);

    // Paused -> no-op
    ctrl.triggerBackfill();
    expect(calls).toBe(0);

    // Synchronously clear pauseReasonRef (mirroring resumeFeed before React re-renders)
    pauseReasonRef.current = null;
    ctrl.triggerBackfill();
    expect(calls).toBe(1);

    // Buffer live events arriving while REST backfill is in flight
    ctrl.bufferLiveEvent({
      ev: 'AM',
      sym: 'SPY',
      s: T_10_00 + MIN,
      o: 500.2,
      h: 500.9,
      l: 500.0,
      c: 500.65,
      v: 180,
    });
    ctrl.bufferLiveEvent({
      ev: 'T',
      sym: 'SPY',
      p: 501.4,
      s: 30,
      t: backfillStartedAt + 500,
    });

    const payload: BarsResponse = {
      ok: true,
      mode: 'live',
      symbol: 'SPY',
      preset: '1td',
      barSize: '1m',
      timespan: 'minute',
      bucketSec: 60,
      multiplier: 1,
      fromDate: '2026-12-28',
      toDate: '2026-12-28',
      tradingDays: 1,
      adjusted: true,
      extendedHours: false,
      extendedFallback: false,
      fallbackToDaily: false,
      periodHigh: 501.0,
      periodLow: 499.5,
      totalVolume: 300,
      bars: [
        makeBar(T_10_00, 500, 500.5, 499.5, 500.2, 100, 2),
        makeBar(T_10_00 + MIN, 500.2, 500.8, 500.0, 500.6, 150, 3),
        makeBar(T_10_00 + 2 * MIN, 500.6, 501.0, 500.5, 500.9, 50, 2),
      ],
    };

    resolveFetch(new Response(JSON.stringify(payload), { status: 200 }));
    await new Promise((r) => setTimeout(r, 0));
    await new Promise((r) => setTimeout(r, 0));

    expect(errors).toHaveLength(0);
    expect(successes).toHaveLength(1);
    expect(successes[0].bars).toHaveLength(3);
    expect(successes[0].bars[1]).toMatchObject({ h: 500.9, c: 500.65, v: 180 });
    expect(successes[0].bars[2]).toMatchObject({ h: 501.4, c: 501.4, v: 80 });
    // Zoomed onto [10:00, 10:01] (indices 0..1) stays anchored even though 10:02 was appended
    expect(successes[0].viewRange).toEqual({ startIndex: 0, endIndex: 1 });
  });

  it('surfaces classified MASSIVE error without wiping existing bars', async () => {
    const fetchImpl: typeof fetch = async () =>
      new Response(JSON.stringify({ ok: false, message: 'Rate limited' }), { status: 429 });

    const { ctrl, pauseReasonRef, barsRef, successes, errors } = setupController(
      fetchImpl,
      T_10_00 + 2 * MIN
    );
    pauseReasonRef.current = null;
    ctrl.triggerBackfill();
    await new Promise((r) => setTimeout(r, 0));
    await new Promise((r) => setTimeout(r, 0));

    expect(successes).toHaveLength(0);
    expect(barsRef.current).toHaveLength(2);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ source: 'MASSIVE', severity: 'warn' });
  });
});
