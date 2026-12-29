import { describe, expect, it, vi } from 'vitest';
// @ts-expect-error ESM JS module tested directly from Vitest
import { createMassiveClient } from '../../../massiveClient.js';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

describe('massiveClient', () => {
  it('follows next_url pagination and slices to exact last trading days', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(
        jsonResponse({
          results: [
            { t: Date.parse('2024-12-20T15:00:00Z'), o: 100, h: 101, l: 99, c: 100.5, v: 1000, n: 10 },
            { t: Date.parse('2024-12-23T15:00:00Z'), o: 101, h: 103, l: 100, c: 102, v: 1200, n: 12 },
          ],
          next_url: 'https://api.massive.com/v2/aggs/ticker/SPY/range/1/day/next?cursor=abc&apiKey=leak',
        })
      )
      .mockResolvedValueOnce(
        jsonResponse({
          results: [
            { t: Date.parse('2024-12-24T15:00:00Z'), o: 102, h: 104, l: 101, c: 103, v: 1500, n: 15 },
            { t: Date.parse('2024-12-26T15:00:00Z'), o: 103, h: 106, l: 102, c: 105, v: 1800, n: 18 },
            { t: Date.parse('2024-12-27T15:00:00Z'), o: 105, h: 107, l: 104, c: 106, v: 1900, n: 19 },
            { t: Date.parse('2024-12-30T15:00:00Z'), o: 106, h: 108, l: 105, c: 107, v: 2100, n: 21 },
          ],
        })
      );

    const client = createMassiveClient({
      apiKey: 'test-key',
      fetchImpl: fetchMock,
      nowImpl: () => Date.parse('2024-12-30T18:00:00Z'),
    });

    const res = await client.fetchLiveBars({ symbol: 'spy', preset: '5td' });
    // Even though 5td requests 5/minute, we return 5 distinct trading days from mocked response
    expect(res.ok).toBe(true);
    expect(res.mode).toBe('live');
    expect(res.symbol).toBe('SPY');
    expect(res.barSize).toBe('5m');
    expect(res.tradingDays).toBe(5);
    expect(res.bars[0].tradingDate).toBe('2024-12-23');
    expect(res.bars[res.bars.length - 1].tradingDate).toBe('2024-12-30');
    expect(res.periodHigh).toBe(108);
    expect(res.periodLow).toBe(100);
    // Ensure apiKey query param was stripped from next_url and sent via header
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(String(fetchMock.mock.calls[1][0])).not.toContain('apiKey=');
    expect(fetchMock.mock.calls[0][1]?.headers?.Authorization).toBe('Bearer test-key');
  });

  it('filters intraday bars to RTH by default and falls back to pre-market on today if RTH is empty', async () => {
    const preMarketTs = Date.parse('2024-12-30T13:00:00Z'); // 08:00 ET
    const fetchMock = vi.fn().mockResolvedValueOnce(
      jsonResponse({
        results: [{ t: preMarketTs, o: 590, h: 591, l: 589, c: 590.5, v: 500, n: 5 }],
      })
    );

    const client = createMassiveClient({
      apiKey: 'test-key',
      fetchImpl: fetchMock,
      nowImpl: () => Date.parse('2024-12-30T13:30:00Z'),
    });

    const res = await client.fetchLiveBars({ symbol: 'SPY', preset: 'today', extendedHours: false });
    expect(res.ok).toBe(true);
    expect(res.extendedFallback).toBe(true);
    expect(res.bars).toHaveLength(1);
  });

  it('handles 401 and 429 HTTP errors cleanly', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(jsonResponse({ error: 'Not Authorized' }, 401))
      .mockResolvedValueOnce(jsonResponse({}, 429));

    const client = createMassiveClient({
      apiKey: 'bad-key',
      fetchImpl: fetchMock,
      nowImpl: () => Date.parse('2024-12-30T18:00:00Z'),
    });

    const r401 = await client.fetchLiveBars({ symbol: 'SPY', preset: '60td' });
    expect(r401.ok).toBe(false);
    expect(r401.status).toBe(401);
    expect(r401.message).toContain('Not Authorized');

    const r429 = await client.fetchLiveBars({ symbol: 'SPY', preset: '60td' });
    expect(r429.ok).toBe(false);
    expect(r429.status).toBe(429);
    expect(r429.message).toContain('rate limit');
  });

  it('validates symbol and custom date ranges', async () => {
    const client = createMassiveClient({ apiKey: 'test-key', fetchImpl: vi.fn() });
    const badSym = await client.fetchLiveBars({ symbol: 'INVALID SYMBOL!!', preset: '60td' });
    expect(badSym.ok).toBe(false);
    expect(badSym.status).toBe(400);

    const badRange = await client.fetchLiveBars({
      symbol: 'SPY',
      preset: 'custom',
      from: '2024-12-31',
      to: '2024-01-01',
    });
    expect(badRange.ok).toBe(false);
    expect(badRange.status).toBe(400);
  });

  it('supports explicit barSize=1h with RTH overlap and rejects over-limit barSize', async () => {
    const fetchMock = vi.fn().mockResolvedValueOnce(
      jsonResponse({
        results: [
          { t: Date.parse('2024-12-30T13:00:00Z'), o: 589, h: 590, l: 588, c: 589.5, v: 100, n: 1 }, // 08:00 ET (out)
          { t: Date.parse('2024-12-30T14:00:00Z'), o: 590, h: 592, l: 589.5, c: 591, v: 500, n: 5 }, // 09:00 ET (in: overlaps 09:30)
          { t: Date.parse('2024-12-30T21:00:00Z'), o: 591, h: 592, l: 590, c: 591.5, v: 200, n: 2 }, // 16:00 ET (out)
        ],
      })
    );

    const client = createMassiveClient({
      apiKey: 'test-key',
      fetchImpl: fetchMock,
      nowImpl: () => Date.parse('2024-12-30T22:00:00Z'),
    });

    const hourly = await client.fetchLiveBars({ symbol: 'SPY', preset: '60td', barSize: '1h' });
    expect(hourly.ok).toBe(true);
    expect(hourly.barSize).toBe('1h');
    expect(String(fetchMock.mock.calls[0][0])).toContain('/range/1/hour/');
    expect(hourly.bars).toHaveLength(1);
    expect(hourly.bars[0].o).toBe(590);

    const tooGranular = await client.fetchLiveBars({ symbol: 'SPY', preset: '60td', barSize: '1m' });
    expect(tooGranular.ok).toBe(false);
    expect(tooGranular.status).toBe(400);
    expect(tooGranular.message).toContain('10 trading days');
  });

  it('ignores apiKeyOverride and forwards caller AbortSignal to fetch', async () => {
    const fetchMock = vi.fn(async (_url: string, init?: RequestInit) => {
      expect(init?.headers && (init.headers as Record<string, string>).Authorization).toBe(
        'Bearer server-key'
      );
      expect(init?.signal).toBeDefined();
      expect(init?.signal?.aborted).toBe(true);
      throw new DOMException('Aborted', 'AbortError');
    });
    const client = createMassiveClient({
      apiKey: 'server-key',
      fetchImpl: fetchMock,
      nowImpl: () => Date.parse('2024-12-30T22:00:00Z'),
    });
    const ac = new AbortController();
    ac.abort();
    const res = await client.fetchLiveBars({
      symbol: 'SPY',
      preset: '5td',
      signal: ac.signal,
      ...({ apiKeyOverride: 'client-injected-key' } as Record<string, unknown>),
    });
    expect(res.ok).toBe(false);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});
