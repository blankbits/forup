import { describe, expect, it } from 'vitest';
import {
  clampViewRange,
  computeNiceTicks,
  computeVisibleExtents,
  computeVolumeProfile,
  defaultBarSizeForPeriod,
  formatBarCrosshairLabel,
  formatCompactVolume,
  formatPrice,
  formatSignedChange,
  inferPriceDecimals,
  inferTickDecimals,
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

  it('ignores pre/post-market trades on 1D/1W when extendedHours is false and rolls over 1W on Mondays', () => {
    const dailyBase: OhlcvBar[] = [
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
    const dailyOpts = {
      symbol: 'SPY',
      timespan: 'day' as const,
      bucketSec: 86400,
      extendedHours: false,
    };

    // Pre-market 08:30 ET (13:30Z) and after-hours 17:00 ET (22:00Z) ignored
    expect(
      applyLiveEventToBars(
        dailyBase,
        { ev: 'T', sym: 'SPY', p: 600, s: 500, t: Date.parse('2024-12-30T13:30:00Z') },
        dailyOpts
      )
    ).toBe(dailyBase);
    expect(
      applyLiveEventToBars(
        dailyBase,
        { ev: 'T', sym: 'SPY', p: 580, s: 500, t: Date.parse('2024-12-30T22:00:00Z') },
        dailyOpts
      )
    ).toBe(dailyBase);

    // Allowed when extendedHours is true
    const extDaily = applyLiveEventToBars(
      dailyBase,
      { ev: 'T', sym: 'SPY', p: 600, s: 500, t: Date.parse('2024-12-30T22:00:00Z') },
      { ...dailyOpts, extendedHours: true }
    );
    expect(extDaily[0].h).toBe(600);
    expect(extDaily[0].v).toBe(10500);

    // Weekly (1W): 2024-12-30 (Mon) updated by 2025-01-03 (Fri), rolled over by 2025-01-06 (Mon)
    const weeklyOpts = {
      symbol: 'SPY',
      timespan: 'week' as const,
      bucketSec: 604800,
      extendedHours: false,
    };
    const sameWeek = applyLiveEventToBars(
      dailyBase,
      { ev: 'T', sym: 'SPY', p: 596, s: 250, t: Date.parse('2025-01-03T15:00:00Z') },
      weeklyOpts
    );
    expect(sameWeek).toHaveLength(1);
    expect(sameWeek[0].h).toBe(596);
    expect(sameWeek[0].v).toBe(10250);

    // Pre-market on Monday ignored when extendedHours=false
    expect(
      applyLiveEventToBars(
        sameWeek,
        { ev: 'T', sym: 'SPY', p: 599, s: 100, t: Date.parse('2025-01-06T13:30:00Z') },
        weeklyOpts
      )
    ).toBe(sameWeek);

    // RTH trade on Monday rolls over to a new weekly bar
    const nextWeek = applyLiveEventToBars(
      sameWeek,
      { ev: 'T', sym: 'SPY', p: 598, s: 300, t: Date.parse('2025-01-06T15:00:00Z') },
      weeklyOpts
    );
    expect(nextWeek).toHaveLength(2);
    expect(nextWeek[1].tradingDate).toBe('2025-01-06');
    expect(nextWeek[1].o).toBe(598);
    expect(nextWeek[1].v).toBe(300);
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

describe('inferPriceDecimals & formatPrice', () => {
  const makeBars = (prices: number[]): OhlcvBar[] =>
    prices.map((p, i) => ({
      t: Date.parse('2024-12-20T14:30:00Z') + i * 60_000,
      tradingDate: '2024-12-20',
      o: p,
      h: p,
      l: p,
      c: p,
      v: 1000,
      n: 10,
    }));

  it('keeps standard equities with occasional or frequent SIP sub-penny prints at 2 decimals', () => {
    const occasional = Array.from({ length: 19 }, (_, i) => 590.1 + i * 0.01);
    occasional.push(590.1234); // single dark-pool print (5% of bars)
    const occasionalBars = makeBars(occasional);
    expect(inferPriceDecimals(occasionalBars, { startIndex: 0, endIndex: occasionalBars.length - 1 })).toBe(2);
    expect(formatPrice(590.1, 2)).toBe('590.10');

    // >30% sub-penny midpoint/price-improvement prints from Massive SIP feed
    const spyLike = makeBars([
      736.62, 736.725, 736.78, 736.27, 737.175, 737.395, 736.7234, 737.16, 737.42, 737.51,
    ]);
    expect(inferPriceDecimals(spyLike, { startIndex: 0, endIndex: spyLike.length - 1 })).toBe(2);
    expect(formatPrice(736.725, 2)).toBe('736.73');
  });

  it('does not inflate precision for 3:1 split-adjusted repeating decimals', () => {
    const bars = makeBars([33.333333, 33.666667, 34.333333, 34.666667]);
    expect(inferPriceDecimals(bars, { startIndex: 0, endIndex: bars.length - 1 })).toBe(2);
    expect(formatPrice(33.333333, 2)).toBe('33.33');
  });

  it('formats index futures with commas and 2 decimals', () => {
    const bars = makeBars([21485.25, 21490.5, 21495.75, 21500.0]);
    const decimals = inferPriceDecimals(bars, { startIndex: 0, endIndex: bars.length - 1 });
    expect(decimals).toBe(2);
    expect(formatPrice(21485.25, decimals)).toBe('21,485.25');
    expect(formatSignedChange(14.75, 0.07, decimals)).toBe('+14.75 (+0.07%)');
  });

  it('preserves Treasury bond/note and SOFR rate futures tick precision', () => {
    // 30Y Bond (1/32 = 0.03125)
    const zb = makeBars([118.0, 118.03125, 118.0625, 118.09375]);
    const zbDec = inferPriceDecimals(zb, { startIndex: 0, endIndex: zb.length - 1 });
    expect(zbDec).toBe(5);
    expect(formatPrice(118.03125, zbDec)).toBe('118.03125');

    // 10Y Note (1/64 = 0.015625)
    const zn = makeBars([110.5, 110.515625, 110.53125, 110.546875]);
    const znTicks = [110.5, 110.52, 110.54];
    const znDec = inferPriceDecimals(zn, { startIndex: 0, endIndex: zn.length - 1 }, znTicks);
    expect(znDec).toBe(6);
    expect(formatPrice(110.515625, znDec)).toBe('110.515625');
    expect(inferTickDecimals(znTicks, znDec, 110.55)).toBe(2);

    // 2Y Note (1/128 = 0.0078125)
    const zt = makeBars([102.0, 102.0078125, 102.015625, 102.0234375]);
    const ztDec = inferPriceDecimals(zt, { startIndex: 0, endIndex: zt.length - 1 });
    expect(ztDec).toBe(7);
    expect(formatPrice(102.0078125, ztDec)).toBe('102.0078125');

    // SOFR / Fed Funds (0.0025 quarter-bp via priceTicks)
    const sr3 = makeBars([95.87, 95.8725, 95.875, 95.8775]);
    const sr3Ticks = [95.87, 95.8725, 95.875, 95.8775];
    const sr3Dec = inferPriceDecimals(sr3, { startIndex: 0, endIndex: sr3.length - 1 }, sr3Ticks);
    expect(sr3Dec).toBe(4);
    expect(formatPrice(95.8725, sr3Dec)).toBe('95.8725');
    expect(inferTickDecimals(sr3Ticks, sr3Dec, 95.88)).toBe(4);
    expect(formatSignedChange(-0.0025, -0.003, sr3Dec)).toBe('−0.0025 (−0.00%)');
  });

  it('preserves FX tick-axis and sub-dollar precision', () => {
    const fx = makeBars([1.0842, 1.08425, 1.0843, 1.08435]);
    const fxTicks = [1.0842, 1.08425, 1.0843, 1.08435];
    const fxDec = inferPriceDecimals(fx, { startIndex: 0, endIndex: fx.length - 1 }, fxTicks);
    expect(fxDec).toBe(5);
    expect(formatPrice(1.08425, fxDec)).toBe('1.08425');

    const sub = makeBars([0.0042, 0.00425, 0.0043, 0.00435]);
    const subDec = inferPriceDecimals(sub, { startIndex: 0, endIndex: sub.length - 1 });
    expect(subDec).toBe(5);
    expect(formatPrice(0.00425, subDec)).toBe('0.00425');

    const subMid = makeBars([0.42, 0.425, 0.43, 0.435]);
    expect(inferPriceDecimals(subMid, { startIndex: 0, endIndex: subMid.length - 1 })).toBe(4);
  });

  it('replaces a matching trailing bar on authoritative AM 1m update while preserving n', () => {
    const t0 = Date.parse('2024-06-14T14:30:00Z');
    const baseBars: OhlcvBar[] = [
      { t: t0, tradingDate: '2024-06-14', o: 100, h: 101, l: 99, c: 100.5, v: 500, n: 12 },
      { t: t0 + 60_000, tradingDate: '2024-06-14', o: 100.5, h: 102, l: 100, c: 101.5, v: 700, n: 20 },
      { t: t0 + 120_000, tradingDate: '2024-06-14', o: 101.5, h: 102, l: 101, c: 101.8, v: 100, n: 3 },
    ];
    // Late authoritative AM bar arrives for t0 + 60_000 after t0 + 120_000 already started.
    const updated = applyLiveEventToBars(
      baseBars,
      { ev: 'AM', sym: 'SPY', s: t0 + 60_000, o: 100.4, h: 102.5, l: 99.9, c: 101.6, v: 950 },
      { symbol: 'SPY', timespan: 'minute', bucketSec: 60, extendedHours: false }
    );
    expect(updated).toHaveLength(3);
    expect(updated[1]).toMatchObject({ o: 100.4, h: 102.5, l: 99.9, c: 101.6, v: 950, n: 20 });
    expect(updated[2].t).toBe(t0 + 120_000);
  });

  it('skips non-price/vol conditions and folds odd-lot 37 volume without mutating OHLC', () => {
    const t0 = Date.parse('2024-06-14T14:30:00Z');
    const baseBars: OhlcvBar[] = [
      { t: t0, tradingDate: '2024-06-14', o: 100, h: 101, l: 99, c: 100.5, v: 500, n: 12 },
    ];
    const opts = { symbol: 'SPY', timespan: 'minute' as const, bucketSec: 60, extendedHours: false };
    for (const cond of [2, 5, 7, 10, 12, 13, 15, 16, 20, 21, 22, 29, 30, 32, 33, 35, 38, 42, 44, 52, 53, 54]) {
      const next = applyLiveEventToBars(
        baseBars,
        { ev: 'T', sym: 'SPY', p: 150, s: 10, t: t0 + 5_000, c: [cond] },
        opts
      );
      expect(next).toBe(baseBars);
    }
    // Form T (12) is skipped during RTH even when extendedHours is enabled (PC-1).
    const formTRth = applyLiveEventToBars(
      baseBars,
      { ev: 'T', sym: 'SPY', p: 150, s: 10, t: t0 + 5_000, c: [12] },
      { ...opts, extendedHours: true }
    );
    expect(formTRth).toBe(baseBars);
    // Outside RTH with extendedHours enabled, Form T (12) updates OHLC and volume.
    const tAfter = Date.parse('2024-06-14T21:30:00Z');
    const afterBase: OhlcvBar[] = [
      { t: tAfter, tradingDate: '2024-06-14', o: 100, h: 101, l: 99, c: 100.5, v: 500, n: 12 },
    ];
    const formTExt = applyLiveEventToBars(
      afterBase,
      { ev: 'T', sym: 'SPY', p: 102, s: 10, t: tAfter + 5_000, c: [12] },
      { ...opts, extendedHours: true }
    );
    expect(formTExt[0]).toMatchObject({ o: 100, h: 102, l: 99, c: 102, v: 510, n: 13 });
    // Odd-lot 37 updates volume and count on the active bar without changing OHLC.
    const oddLot = applyLiveEventToBars(
      baseBars,
      { ev: 'T', sym: 'SPY', p: 150, s: 10, t: t0 + 5_000, c: [37] },
      opts
    );
    expect(oddLot[0]).toMatchObject({ o: 100, h: 101, l: 99, c: 100.5, v: 510, n: 13 });
    // Odd-lot 37 with a new bucket does not open a brand new bar.
    expect(
      applyLiveEventToBars(
        baseBars,
        { ev: 'T', sym: 'SPY', p: 150, s: 10, t: t0 + 65_000, c: [37] },
        opts
      )
    ).toBe(baseBars);
  });

  it('splices late out-of-window AM bars in chronological order', () => {
    const t0 = Date.parse('2024-06-14T14:30:00Z');
    const baseBars: OhlcvBar[] = Array.from({ length: 12 }, (_, idx) => ({
      t: t0 + idx * 60_000 * 2,
      tradingDate: '2024-06-14',
      o: 100,
      h: 101,
      l: 99,
      c: 100,
      v: 100,
      n: 1,
    }));
    const updated = applyLiveEventToBars(
      baseBars,
      { ev: 'AM', sym: 'SPY', s: t0 + 60_000, o: 101, h: 102, l: 100, c: 101.5, v: 250 },
      { symbol: 'SPY', timespan: 'minute', bucketSec: 60, extendedHours: false }
    );
    expect(updated).toHaveLength(13);
    expect(updated[1].t).toBe(t0 + 60_000);
    expect(updated[2].t).toBe(t0 + 120_000);

    // When bars.length <= 10 and AM is older than bars[0], insert at index 0.
    const shortBars: OhlcvBar[] = [
      { t: t0 + 120_000, tradingDate: '2024-06-14', o: 100, h: 101, l: 99, c: 100, v: 50, n: 1 },
      { t: t0 + 180_000, tradingDate: '2024-06-14', o: 100, h: 101, l: 99, c: 100, v: 50, n: 1 },
    ];
    const prepended = applyLiveEventToBars(
      shortBars,
      { ev: 'AM', sym: 'SPY', s: t0 + 60_000, o: 99, h: 100, l: 98, c: 99.5, v: 75 },
      { symbol: 'SPY', timespan: 'minute', bucketSec: 60, extendedHours: false }
    );
    expect(prepended).toHaveLength(3);
    expect(prepended[0].t).toBe(t0 + 60_000);
    expect(prepended[1].t).toBe(t0 + 120_000);
    expect(prepended[2].t).toBe(t0 + 180_000);
  });

  it('weights computeVolumeProfile by exact price overlap without boundary spillover', () => {
    const bars: OhlcvBar[] = [
      { t: 1, tradingDate: '2024-06-14', o: 100, h: 102, l: 100, c: 101, v: 100, n: 1 },
      { t: 2, tradingDate: '2024-06-14', o: 100, h: 104, l: 100, c: 102, v: 100, n: 1 },
    ];
    const vp = computeVolumeProfile(bars, { startIndex: 0, endIndex: 1 }, 2);
    expect(vp).not.toBeNull();
    // Bin 0: [100, 102] gets 100 (bar 1, no spillover into [102, 104]) + 50 (bar 2) = 150.
    // Bin 1: [102, 104] gets 50 (bar 2).
    expect(vp!.bins[0].volume).toBeCloseTo(150, 6);
    expect(vp!.bins[1].volume).toBeCloseTo(50, 6);
  });
});

