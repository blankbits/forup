import { describe, expect, it } from 'vitest';
import {
  addCalendarDays,
  BAR_SIZES,
  computePeriodSummary,
  DEFAULT_PRESET,
  estimateTradingDays,
  getDailyBarTradingDate,
  getMaxTradingDaysForBarSize,
  getNyRthBoundsNs,
  isNyRthBar,
  isNyRthTimestamp,
  isNyseEarlyCloseDate,
  resolveBarSpec,
} from '../../../barScaling.js';

describe('barScaling', () => {
  it('defaults to 60td daily bars', () => {
    expect(DEFAULT_PRESET).toBe('60td');
    expect(resolveBarSpec({ preset: '60td' })).toMatchObject({
      barSize: '1D',
      multiplier: 1,
      timespan: 'day',
      dataset: 'day_aggs_v1',
      bucketSec: 86400,
    });
  });

  it('maps presets to visually appropriate Massive bar specs', () => {
    expect(resolveBarSpec({ preset: 'today' }).barSize).toBe('1m');
    expect(resolveBarSpec({ preset: '1td' }).barSize).toBe('1m');
    expect(resolveBarSpec({ preset: '5td' }).barSize).toBe('5m');
    expect(resolveBarSpec({ preset: '20td' }).barSize).toBe('30m');
    expect(resolveBarSpec({ preset: '60td' }).barSize).toBe('1D');
    expect(resolveBarSpec({ preset: '1y' }).barSize).toBe('1D');
  });

  it('supports explicit barSize overrides including 1h and rejects invalid values', () => {
    expect(BAR_SIZES).toEqual(['1m', '5m', '15m', '30m', '1h', '1D', '1W']);
    expect(resolveBarSpec({ preset: '60td', barSize: '1h' })).toMatchObject({
      barSize: '1h',
      multiplier: 1,
      timespan: 'hour',
      dataset: 'minute_aggs_v1',
      bucketSec: 3600,
    });
    expect(resolveBarSpec({ preset: '1y', barSize: '1W' })).toMatchObject({
      barSize: '1W',
      timespan: 'week',
      dataset: 'day_aggs_v1',
      bucketSec: 604800,
    });
    expect(resolveBarSpec({ preset: '60td', barSize: 'auto' }).barSize).toBe('1D');
    expect(resolveBarSpec({ preset: '60td', barSize: '99m' })).toBeNull();
    expect(getMaxTradingDaysForBarSize('1m', 'live')).toBe(10);
    expect(getMaxTradingDaysForBarSize('1h', 'live')).toBe(260);
    expect(getMaxTradingDaysForBarSize('1h', 'historical')).toBe(60);
    expect(getMaxTradingDaysForBarSize('1D', 'historical')).toBeNull();
  });

  it('auto-scales custom ranges across intraday, daily, and weekly thresholds', () => {
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 1 }).barSize).toBe('1m');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 5 }).barSize).toBe('5m');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 6 }).barSize).toBe('15m');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 15 }).barSize).toBe('15m');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 16 }).barSize).toBe('30m');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 35 }).barSize).toBe('30m');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 36 }).barSize).toBe('1D');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 400 }).barSize).toBe('1D');
    expect(resolveBarSpec({ preset: 'custom', tradingDayCount: 401 }).barSize).toBe('1W');
  });

  it('resolves daily tradingDate safely for both 00:00Z and 05:00Z timestamps', () => {
    expect(getDailyBarTradingDate(Date.parse('2024-12-30T00:00:00.000Z'))).toBe('2024-12-30');
    expect(getDailyBarTradingDate(Date.parse('2024-12-30T05:00:00.000Z'))).toBe('2024-12-30');
    expect(getDailyBarTradingDate(Date.parse('2024-07-15T04:00:00.000Z'))).toBe('2024-07-15');
  });

  it('checks NY regular trading hours accurately including 1h opening overlap', () => {
    // 2024-01-02 EST (UTC-5): 09:30 ET = 14:30Z, 16:00 ET = 21:00Z
    expect(isNyRthTimestamp(Date.parse('2024-01-02T14:29:00.000Z'))).toBe(false);
    expect(isNyRthTimestamp(Date.parse('2024-01-02T14:30:00.000Z'))).toBe(true);
    expect(isNyRthTimestamp(Date.parse('2024-01-02T20:59:00.000Z'))).toBe(true);
    expect(isNyRthTimestamp(Date.parse('2024-01-02T21:00:00.000Z'))).toBe(false);

    // 1h bar interval overlap: 08:00 ET (excluded), 09:00 ET (overlaps 09:30-09:59 -> included), 16:00 ET (excluded)
    expect(isNyRthBar(Date.parse('2024-01-02T13:00:00.000Z'), 3600)).toBe(false);
    expect(isNyRthBar(Date.parse('2024-01-02T14:00:00.000Z'), 3600)).toBe(true);
    expect(isNyRthBar(Date.parse('2024-01-02T20:00:00.000Z'), 3600)).toBe(true);
    expect(isNyRthBar(Date.parse('2024-01-02T21:00:00.000Z'), 3600)).toBe(false);

    // 2024-07-02 EDT (UTC-4): 09:30 ET = 13:30Z, 16:00 ET = 20:00Z
    expect(isNyRthTimestamp(Date.parse('2024-07-02T13:29:00.000Z'))).toBe(false);
    expect(isNyRthTimestamp(Date.parse('2024-07-02T13:30:00.000Z'))).toBe(true);
    expect(isNyRthTimestamp(Date.parse('2024-07-02T19:59:00.000Z'))).toBe(true);
    expect(isNyRthTimestamp(Date.parse('2024-07-02T20:00:00.000Z'))).toBe(false);
  });

  it('computes calendar shifts, weekday estimates, and period summaries', () => {
    expect(addCalendarDays('2024-03-01', -1)).toBe('2024-02-29'); // leap year
    expect(estimateTradingDays('2024-01-01', '2024-01-07')).toBe(5);
    expect(
      computePeriodSummary([
        { tradingDate: '2024-01-02', o: 100, h: 105, l: 98, c: 102, v: 1000 },
        { tradingDate: '2024-01-03', o: 102, h: 108, l: 99, c: 107, v: 2000 },
      ])
    ).toEqual({
      periodHigh: 108,
      periodLow: 98,
      totalVolume: 3000,
      tradingDays: 2,
    });
  });

  it('estimates trading days in O(1) for extreme date ranges', () => {
    const start = performance.now();
    const count = estimateTradingDays('0001-01-01', '9999-12-31');
    const elapsedMs = performance.now() - start;
    expect(count).toBeGreaterThan(2_600_000);
    expect(count).toBeLessThan(2_610_000);
    expect(elapsedMs).toBeLessThan(50);
  });

  it('handles NYSE early-close RTH bounds', () => {
    expect(isNyRthBar(Date.parse('2024-11-29T17:59:00Z'), 60)).toBe(true); // 12:59 EST early close
    expect(isNyRthBar(Date.parse('2024-11-29T18:00:00Z'), 60)).toBe(false); // 13:00 EST after early close
    expect(isNyRthBar(Date.parse('2024-11-29T19:00:00Z'), 3600)).toBe(false); // 14:00 EST hourly bar
    expect(isNyseEarlyCloseDate('2024-11-29')).toBe(true);
    expect(isNyseEarlyCloseDate('2024-11-27')).toBe(false);
    const earlyBounds = getNyRthBoundsNs('2024-11-29');
    expect(earlyBounds.endNs - earlyBounds.startNs).toBe(12_600n * 1_000_000_000n);
    const regBounds = getNyRthBoundsNs('2024-11-27');
    expect(regBounds.endNs - regBounds.startNs).toBe(23_400n * 1_000_000_000n);
  });
});

