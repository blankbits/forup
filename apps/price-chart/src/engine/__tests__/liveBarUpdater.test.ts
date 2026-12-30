import { describe, expect, it } from 'vitest';
import type { OhlcvBar } from '../../types/chart';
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
