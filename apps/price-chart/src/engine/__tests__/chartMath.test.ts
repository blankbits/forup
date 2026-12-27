import { describe, expect, it } from 'vitest';
import {
  clampViewRange,
  computeNiceTicks,
  computeVisibleExtents,
  computeVolumeProfile,
  defaultBarSizeForPeriod,
  formatBarCrosshairLabel,
  formatCompactVolume,
  isBarSizeAllowed,
  panViewRange,
  selectXAxisTicks,
  zoomViewRange,
} from '../chartMath';
import { applyLiveEventToBars } from '../liveBarUpdater';
import type { OhlcvBar } from '../../types/chart';

const SAMPLE_BARS: OhlcvBar[] = Array.from({ length: 20 }, (_, i) => ({
  t: Date.parse('2024-01-02T14:30:00Z') + i * 60_000,
  tradingDate: '2024-01-02',
  o: 100 + i,
  h: 102 + i,
  l: 99 + i,
  c: 101 + i,
  v: 1000 * (i + 1),
  n: 10 + i,
}));

describe('chartMath', () => {
  it('generates clean 1-2-5 ticks inside range', () => {
    const ticks = computeNiceTicks(98.4, 112.7, 5);
    expect(ticks.length).toBeGreaterThanOrEqual(3);
    for (const t of ticks) {
      expect(t).toBeGreaterThanOrEqual(98.4);
      expect(t).toBeLessThanOrEqual(112.7);
    }
  });

  it('clamps zoom and pan ranges safely', () => {
    const full = { startIndex: 0, endIndex: 19 };
    const zoomed = zoomViewRange(full, 20, 0.5, 0.5, 5);
    expect(zoomed.endIndex - zoomed.startIndex + 1).toBe(10);

    const pannedLeft = panViewRange(zoomed, 20, -100);
    expect(pannedLeft.startIndex).toBe(0);
    expect(pannedLeft.endIndex).toBe(9);

    const pannedRight = panViewRange(zoomed, 20, 100);
    expect(pannedRight.startIndex).toBe(10);
    expect(pannedRight.endIndex).toBe(19);

    expect(clampViewRange(-5, 999, 20)).toEqual(full);
  });

  it('computes visible extents and compact formatting', () => {
    const ext = computeVisibleExtents(SAMPLE_BARS, { startIndex: 2, endIndex: 5 }, 'line');
    expect(ext).not.toBeNull();
    expect(ext!.low).toBe(101);
    expect(ext!.high).toBe(107);
    expect(ext!.highIndex).toBe(5);
    expect(ext!.lowIndex).toBe(2);
    expect(formatCompactVolume(1_250_000)).toBe('1.25M');
    expect(formatCompactVolume(15_400_000)).toBe('15.4M');
    expect(formatBarCrosshairLabel({ ...SAMPLE_BARS[0], tradingDate: '2024-12-30' }, 'day', 'America/Los_Angeles')).toBe('Dec 30, 2024');
  });
});

describe('applyLiveEventToBars', () => {
  it('updates active 1m bucket in place and rolls over to next bucket', () => {
    const base: OhlcvBar[] = [
      {
        t: Date.parse('2024-12-30T14:30:00Z'),
        tradingDate: '2024-12-30',
        o: 590,
        h: 591,
        l: 589.5,
        c: 590.5,
        v: 1000,
        n: 5,
      },
    ];
    const opts = {
      symbol: 'SPY',
      timespan: 'minute' as const,
      bucketSec: 60,
      extendedHours: false,
    };

    const updated = applyLiveEventToBars(
      base,
      { ev: 'T', sym: 'SPY', p: 592.25, s: 250, t: Date.parse('2024-12-30T14:30:42Z') },
      opts
    );
    expect(updated).toHaveLength(1);
    expect(updated[0].h).toBe(592.25);
    expect(updated[0].c).toBe(592.25);
    expect(updated[0].v).toBe(1250);

    const rolled = applyLiveEventToBars(
      updated,
      { ev: 'T', sym: 'SPY', p: 592.1, s: 100, t: Date.parse('2024-12-30T14:31:05Z') },
      opts
    );
    expect(rolled).toHaveLength(2);
    expect(rolled[1].t).toBe(Date.parse('2024-12-30T14:31:00Z'));
    expect(rolled[1].o).toBe(592.1);

    const authoritativeAm = applyLiveEventToBars(
      rolled,
      {
        ev: 'AM',
        sym: 'SPY',
        s: Date.parse('2024-12-30T14:31:00Z'),
        o: 592,
        h: 593,
        l: 591.5,
        c: 592.8,
        v: 5000,
      },
      opts
    );
    expect(authoritativeAm).toHaveLength(2);
    expect(authoritativeAm[1].v).toBe(5000);
    expect(authoritativeAm[1].c).toBe(592.8);
  });

  it('ignores non-matching symbols and updates daily bars safely', () => {
    const base: OhlcvBar[] = [
      {
        t: Date.UTC(2024, 11, 30),
        tradingDate: '2024-12-30',
        o: 590,
        h: 592,
        l: 589,
        c: 591,
        v: 10000,
        n: 100,
      },
    ];
    const opts = {
      symbol: 'SPY',
      timespan: 'day' as const,
      bucketSec: 86400,
      extendedHours: false,
    };

    const ignored = applyLiveEventToBars(
      base,
      { ev: 'T', sym: 'AAPL', p: 250, s: 100, t: Date.parse('2024-12-30T15:00:00Z') },
      opts
    );
    expect(ignored).toBe(base);

    const updated = applyLiveEventToBars(
      base,
      { ev: 'T', sym: 'SPY', p: 595, s: 500, t: Date.parse('2024-12-30T15:00:00Z') },
      opts
    );
    expect(updated[0].h).toBe(595);
    expect(updated[0].c).toBe(595);
    expect(updated[0].v).toBe(10500);
  });

  it('snaps default bar sizes per period and handles hourly live trade updates', () => {
    expect(defaultBarSizeForPeriod('today')).toBe('1m');
    expect(defaultBarSizeForPeriod('5td')).toBe('5m');
    expect(defaultBarSizeForPeriod('20td')).toBe('30m');
    expect(defaultBarSizeForPeriod('60td')).toBe('1D');
    expect(defaultBarSizeForPeriod('1y')).toBe('1D');
    expect(isBarSizeAllowed('1m', 'live', 60)).toBe(false);
    expect(isBarSizeAllowed('1h', 'live', 60)).toBe(true);
    expect(isBarSizeAllowed('1h', 'historical', 252)).toBe(false);

    const hourlyBase: OhlcvBar[] = [
      {
        t: Date.parse('2024-12-30T14:00:00Z'), // 09:00 ET opening hour bar
        tradingDate: '2024-12-30',
        o: 590,
        h: 591,
        l: 589,
        c: 590.5,
        v: 1000,
        n: 10,
      },
    ];
    const updated = applyLiveEventToBars(
      hourlyBase,
      { ev: 'T', sym: 'SPY', p: 593, s: 250, t: Date.parse('2024-12-30T14:45:00Z') },
      { symbol: 'SPY', timespan: 'hour', bucketSec: 3600, extendedHours: false }
    );
    expect(updated).toHaveLength(1);
    expect(updated[0].h).toBe(593);
    expect(updated[0].v).toBe(1250);
  });
});

describe('computeVolumeProfile', () => {
  it('distributes volume uniformly across bins and picks the highest-volume POC', () => {
    const bars: OhlcvBar[] = [
      { t: 1, tradingDate: '2024-12-20', o: 100, h: 102, l: 100, c: 101, v: 1000, n: 10 },
      { t: 2, tradingDate: '2024-12-20', o: 104, h: 106, l: 104, c: 105, v: 5000, n: 50 },
      { t: 3, tradingDate: '2024-12-20', o: 108, h: 110, l: 108, c: 109, v: 1000, n: 10 },
    ];
    const profile = computeVolumeProfile(bars, { startIndex: 0, endIndex: 2 }, 10);
    expect(profile).not.toBeNull();
    expect(profile!.bins).toHaveLength(10);
    const totalDistributed = profile!.bins.reduce((sum, b) => sum + b.volume, 0);
    expect(totalDistributed).toBeCloseTo(7000, 4);
    expect(profile!.pocPrice).toBeGreaterThanOrEqual(104);
    expect(profile!.pocPrice).toBeLessThanOrEqual(106);
    expect(profile!.maxBinVolume).toBe(profile!.bins[profile!.pocBinIndex].volume);
  });

  it('handles flat single-price bars and zero-volume bars gracefully', () => {
    const flat: OhlcvBar[] = [
      { t: 1, tradingDate: '2024-12-20', o: 200, h: 200, l: 200, c: 200, v: 300, n: 3 },
    ];
    const profile = computeVolumeProfile(flat, { startIndex: 0, endIndex: 0 }, 24);
    expect(profile).not.toBeNull();
    expect(profile!.pocPrice).toBe(200);
    expect(profile!.maxBinVolume).toBe(300);

    expect(computeVolumeProfile([], { startIndex: 0, endIndex: 0 })).toBeNull();
    expect(
      computeVolumeProfile(
        [{ t: 1, tradingDate: '2024-12-20', o: 100, h: 101, l: 99, c: 100, v: 0, n: 0 }],
        { startIndex: 0, endIndex: 0 }
      )
    ).toBeNull();
  });
});

describe('selectXAxisTicks', () => {
  it('aligns multi-day intraday ticks to day starts and 12:00 midday marks', () => {
    // 2024-12-18 and 2024-12-19 EST (UTC-5): 09:30 ET = 14:30Z, 12:00 ET = 17:00Z, 15:30 ET = 20:30Z
    const makeDay = (date: string) =>
      [14.5, 15, 15.5, 16, 16.5, 17, 17.5, 18, 18.5, 19, 19.5, 20, 20.5].map((h) => {
        const whole = Math.floor(h);
        const mins = Math.round((h - whole) * 60);
        const iso = `${date}T${String(whole).padStart(2, '0')}:${String(mins).padStart(2, '0')}:00Z`;
        return {
          t: Date.parse(iso),
          tradingDate: date,
          o: 100,
          h: 101,
          l: 99,
          c: 100.5,
          v: 1000,
          n: 10,
        };
      });

    const multiDay = [...makeDay('2024-12-18'), ...makeDay('2024-12-19')];
    const wideTicks = selectXAxisTicks(
      multiDay,
      { startIndex: 0, endIndex: multiDay.length - 1 },
      'minute',
      'America/New_York',
      8,
      600
    );
    expect(wideTicks.map((t) => t.label)).toEqual(['Dec 18', '12:00', 'Dec 19', '12:00']);
    expect(wideTicks.map((t) => t.isMajor)).toEqual([true, false, true, false]);

    // When narrow, omit 12:00 and keep only day starts
    const narrowTicks = selectXAxisTicks(
      multiDay,
      { startIndex: 0, endIndex: multiDay.length - 1 },
      'minute',
      'America/New_York',
      8,
      160
    );
    expect(narrowTicks.map((t) => t.label)).toEqual(['Dec 18', 'Dec 19']);
  });

  it('strides day starts cleanly when many trading days are visible', () => {
    const dates = [
      '2024-12-09',
      '2024-12-10',
      '2024-12-11',
      '2024-12-12',
      '2024-12-13',
      '2024-12-16',
      '2024-12-17',
      '2024-12-18',
    ];
    const bars: OhlcvBar[] = dates.flatMap((d) => [
      { t: Date.parse(`${d}T14:30:00Z`), tradingDate: d, o: 100, h: 101, l: 99, c: 100, v: 500, n: 5 },
      { t: Date.parse(`${d}T17:00:00Z`), tradingDate: d, o: 100, h: 101, l: 99, c: 100, v: 500, n: 5 },
    ]);
    const ticks = selectXAxisTicks(
      bars,
      { startIndex: 0, endIndex: bars.length - 1 },
      'hour',
      'America/New_York',
      4,
      400
    );
    expect(ticks.length).toBeLessThanOrEqual(4);
    expect(ticks.every((t) => t.isMajor)).toBe(true);
    expect(ticks.every((t) => t.label.startsWith('Dec '))).toBe(true);
  });
});
