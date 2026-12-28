import { describe, expect, it } from 'vitest';
import {
  buildTimeSlices,
  computeSessionStartNs,
  createLiveVapBackfiller,
// @ts-expect-error ESM JS module tested directly from Vitest
} from '../../../liveVapBackfill.js';

const NS_PER_MS = 1_000_000n;
const NS_PER_MIN = 60n * 1_000_000_000n;

function nsFromIso(iso: string): bigint {
  return BigInt(Date.parse(iso)) * NS_PER_MS;
}

describe('liveVapBackfill', () => {
  it('computes 21:00 ET session start across EST, EDT, pre-market, overnight, and weekend', () => {
    // EST RTH: 2026-01-15 10:30 ET (15:30Z) -> session start 2026-01-14 21:00 ET (2026-01-15 02:00Z)
    expect(computeSessionStartNs(nsFromIso('2026-01-15T15:30:00.000Z'))).toBe(
      nsFromIso('2026-01-15T02:00:00.000Z')
    );

    // EST pre-market: 2026-01-15 04:15 ET (09:15Z) -> same 2026-01-14 21:00 ET
    expect(computeSessionStartNs(nsFromIso('2026-01-15T09:15:00.000Z'))).toBe(
      nsFromIso('2026-01-15T02:00:00.000Z')
    );

    // EST overnight >= 21:00 ET: 2026-01-15 21:10 ET (2026-01-16 02:10Z) -> 2026-01-15 21:00 ET (2026-01-16 02:00Z)
    expect(computeSessionStartNs(nsFromIso('2026-01-16T02:10:00.000Z'))).toBe(
      nsFromIso('2026-01-16T02:00:00.000Z')
    );

    // EST overnight < 04:00 ET: 2026-01-15 01:00 ET (06:00Z) -> 2026-01-14 21:00 ET (2026-01-15 02:00Z)
    expect(computeSessionStartNs(nsFromIso('2026-01-15T06:00:00.000Z'))).toBe(
      nsFromIso('2026-01-15T02:00:00.000Z')
    );

    // EDT RTH: 2026-07-15 10:30 EDT (14:30Z) -> 2026-07-14 21:00 EDT (2026-07-15 01:00Z)
    expect(computeSessionStartNs(nsFromIso('2026-07-15T14:30:00.000Z'))).toBe(
      nsFromIso('2026-07-15T01:00:00.000Z')
    );

    // Anchored to Friday after-hours trade when queried on a weekend: 2026-01-16 19:55 ET -> 2026-01-15 21:00 ET
    expect(computeSessionStartNs(nsFromIso('2026-01-17T00:55:00.000Z'))).toBe(
      nsFromIso('2026-01-16T02:00:00.000Z')
    );
  });

  it('builds contiguous non-overlapping ET-regime slices clipped to [sessionStartNs, untilNs)', () => {
    const startNs = nsFromIso('2026-01-15T02:00:00.000Z'); // 2026-01-14 21:00 EST
    const untilNs = nsFromIso('2026-01-15T15:20:00.000Z'); // 2026-01-15 10:20 EST
    const nowMs = Date.parse('2026-01-15T15:21:00.000Z');

    const slices = buildTimeSlices(startNs, untilNs, nowMs);
    expect(slices.length).toBe(11); // 1 overnight + 6 pre-market + 3 full 15m RTH + 1 partial 5m RTH
    expect(slices[0].startNs).toBe(startNs);
    expect(slices[slices.length - 1].endNs).toBe(untilNs);

    for (let i = 1; i < slices.length; i++) {
      expect(slices[i].startNs).toBe(slices[i - 1].endNs);
    }

    // 09:30–09:45 EST slice is 15 min and immutable; final 10:15–10:20 slice is partial and mutable
    expect(slices[7].endNs - slices[7].startNs).toBe(15n * NS_PER_MIN);
    expect(slices[7].immutable).toBe(true);
    expect(slices[10].endNs - slices[10].startNs).toBe(5n * NS_PER_MIN);
    expect(slices[10].immutable).toBe(false);
  });

  it('backfills in parallel with bounded concurrency, follows next_url, retries 429, filters corrections, and caches immutable slices', async () => {
    const startNs = nsFromIso('2026-01-15T02:00:00.000Z');
    const untilNs = nsFromIso('2026-01-15T15:20:00.000Z'); // 11 slices (10 immutable + 1 mutable)
    const nowMs = Date.parse('2026-01-15T15:30:00.000Z');

    let inFlight = 0;
    let maxInFlight = 0;
    let totalCalls = 0;
    let triggered429 = false;

    const mockFetch = async (url: string) => {
      totalCalls++;
      inFlight++;
      if (inFlight > maxInFlight) maxInFlight = inFlight;

      await new Promise((r) => setTimeout(r, 10));

      try {
        // Trigger one 429 retry
        if (!triggered429) {
          triggered429 = true;
          return {
            ok: false,
            status: 429,
            headers: { get: (k: string) => (k.toLowerCase() === 'retry-after' ? '0' : null) },
            json: async () => ({ error: 'rate limit' }),
          };
        }

        if (url.includes('cursor=page2')) {
          return {
            ok: true,
            status: 200,
            headers: { get: () => null },
            json: async () => ({
              results: [
                { price: 600.01, size: 75, correction: 0 },
                { price: 999.99, size: 5000, correction: 8 }, // excluded
              ],
            }),
          };
        }

        const parsed = new URL(url);
        const gte = BigInt(parsed.searchParams.get('timestamp.gte') || '0');
        const isFirstRth = gte === nsFromIso('2026-01-15T14:30:00.000Z');
        return {
          ok: true,
          status: 200,
          headers: { get: () => null },
          json: async () => ({
            results: [
              { price: 600.0, size: 100, correction: 0 },
              { price: 600.01, size: isFirstRth ? 25 : 0, correction: 0 },
            ],
            next_url: isFirstRth ? 'https://api.massive.com/v3/trades/SPY?cursor=page2' : undefined,
          }),
        };
      } finally {
        inFlight--;
      }
    };

    const backfiller = createLiveVapBackfiller({
      perJobConcurrency: 3,
      maxGlobalConcurrency: 4,
      fetchFn: mockFetch as unknown as typeof fetch,
      nowMsFn: () => nowMs,
    });

    const first = await backfiller.backfill({
      symbol: 'SPY',
      apiKey: 'test-key',
      sessionStartNs: startNs,
      untilNs,
    });

    expect(first.ok).toBe(true);
    expect(first.complete).toBe(true);
    expect(maxInFlight).toBeLessThanOrEqual(3);
    expect(first.entries).toEqual([
      [600.0, 400, 700], // 11 slices * 100 (carry-forward downtick from 600.01 after first RTH slice)
      [600.01, 100, 0], // 25 + 75 uptick from 600.00; corrected 999.99 excluded
    ]);
    expect(first.entries.reduce((sum: number, e: number[]) => sum + e[1] + e[2], 0)).toBe(1200);
    expect(first.tradeCount).toBe(13);
    expect(first.cacheHits).toBe(0);

    // Repeat call: all 10 immutable slices should be served from cache, only 1 mutable slice refetched
    const callsBeforeSecond = totalCalls;
    const second = await backfiller.backfill({
      symbol: 'SPY',
      apiKey: 'test-key',
      sessionStartNs: startNs,
      untilNs,
    });

    expect(second.ok).toBe(true);
    expect(second.cacheHits).toBe(10);
    expect(totalCalls - callsBeforeSecond).toBe(1);
    expect(second.entries).toEqual(first.entries);
  });

  it('maintains sequential tick-rule continuity across parallel slice boundaries', async () => {
    const startNs = nsFromIso('2026-01-15T02:00:00.000Z'); // 21:00 EST
    const untilNs = nsFromIso('2026-01-15T10:15:00.000Z'); // 05:15 EST -> 3 slices: overnight, 04-05, 05-05:15
    const nowMs = Date.parse('2026-01-15T10:20:00.000Z');

    const mockFetch = async (url: string) => {
      const parsed = new URL(url);
      const gte = BigInt(parsed.searchParams.get('timestamp.gte') || '0');
      let results: Array<{ price: number; size: number; correction: number }> = [];
      if (gte === startNs) {
        // Slice 0: leading 100 neutral (50/50) at 100.00, then uptick 200 at 100.05 -> carry (100.05, +1)
        results = [
          { price: 100.0, size: 100, correction: 0 },
          { price: 100.05, size: 200, correction: 0 },
        ];
      } else if (gte === nsFromIso('2026-01-15T09:00:00.000Z')) {
        // Slice 1: same price 100.05 inherits +1 from slice 0 (buy 300), then same price 100.05 (buy 50)
        results = [
          { price: 100.05, size: 300, correction: 0 },
          { price: 100.05, size: 50, correction: 0 },
        ];
      } else {
        // Slice 2: downtick to 100.00 (sell 400), repeat 100.00 (sell 100)
        results = [
          { price: 100.0, size: 400, correction: 0 },
          { price: 100.0, size: 100, correction: 0 },
        ];
      }
      return {
        ok: true,
        status: 200,
        headers: { get: () => null },
        json: async () => ({ results }),
      };
    };

    const backfiller = createLiveVapBackfiller({
      perJobConcurrency: 3,
      maxGlobalConcurrency: 3,
      fetchFn: mockFetch as unknown as typeof fetch,
      nowMsFn: () => nowMs,
    });

    const out = await backfiller.backfill({
      symbol: 'SPY',
      apiKey: 'test-key',
      sessionStartNs: startNs,
      untilNs,
    });

    expect(out.ok).toBe(true);
    expect(out.complete).toBe(true);
    expect(out.entries).toEqual([
      [100.0, 50, 550], // 50 buy / 50 sell neutral lead + 500 sell on slice 2
      [100.05, 550, 0], // 200 buy in slice 0 + 350 carried buy in slice 1
    ]);
  });
});
