import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
// @ts-expect-error ESM JS module tested directly from Vitest
import { createHistoricalStore } from '../../../historicalStore.js';

const START_MS = Date.parse('2025-01-02T14:30:00.000Z'); // 09:30:00 EST
const NS_PER_SEC = 1_000_000_000n;
const NS_PER_MS = 1_000_000n;

async function writeFixtures(rootDir: string): Promise<void> {
  const quotesDir = path.join(
    rootDir,
    'silver/us_stocks_sip/quotes_v1/year=2025/month=01/date=2025-01-02'
  );
  const tradesDir = path.join(
    rootDir,
    'silver/us_stocks_sip/trades_v1/year=2025/month=01/date=2025-01-02'
  );
  // Extra trades-only date that must NOT appear in availability intersection
  const tradesOnlyDir = path.join(
    rootDir,
    'silver/us_stocks_sip/trades_v1/year=2025/month=01/date=2025-01-03'
  );
  fs.mkdirSync(quotesDir, { recursive: true });
  fs.mkdirSync(tradesDir, { recursive: true });
  fs.mkdirSync(tradesOnlyDir, { recursive: true });

  const inst = await DuckDBInstance.create(':memory:');
  const conn = await inst.connect();
  try {
    const t0Ns = BigInt(START_MS) * NS_PER_MS;
    const quotesSql = `
      COPY (
        SELECT * FROM (VALUES
          ('SPY', ${t0Ns - 5n * NS_PER_SEC}::BIGINT, ${t0Ns - 5n * NS_PER_SEC - 100n}::BIGINT, 585.00::DOUBLE, 200::UINTEGER, 585.02::DOUBLE, 300::UINTEGER, 12::SMALLINT, 11::SMALLINT, 2::TINYINT, 10::UINTEGER, false),
          ('SPY', ${t0Ns}::BIGINT, ${t0Ns - 50n}::BIGINT, 585.01::DOUBLE, 250::UINTEGER, 585.02::DOUBLE, 180::UINTEGER, 12::SMALLINT, 11::SMALLINT, 2::TINYINT, 14::UINTEGER, false),
          ('SPY', ${t0Ns + 1n * NS_PER_SEC}::BIGINT, ${t0Ns + 900n * NS_PER_MS}::BIGINT, 585.02::DOUBLE, 400::UINTEGER, 585.03::DOUBLE, 350::UINTEGER, 11::SMALLINT, 12::SMALLINT, 2::TINYINT, 19::UINTEGER, false),
          ('SPY', ${t0Ns + 15n * NS_PER_SEC}::BIGINT, ${t0Ns + 14900n * NS_PER_MS}::BIGINT, 585.05::DOUBLE, 150::UINTEGER, 585.06::DOUBLE, 220::UINTEGER, 12::SMALLINT, 10::SMALLINT, 2::TINYINT, 8::UINTEGER, false),
          ('SPY', ${t0Ns + 75n * NS_PER_SEC}::BIGINT, ${t0Ns + 74800n * NS_PER_MS}::BIGINT, 585.10::DOUBLE, 500::UINTEGER, 585.11::DOUBLE, 450::UINTEGER, 12::SMALLINT, 12::SMALLINT, 2::TINYINT, 22::UINTEGER, false),
          ('AAPL', ${t0Ns}::BIGINT, ${t0Ns - 10n}::BIGINT, 248.00::DOUBLE, 100::UINTEGER, 248.01::DOUBLE, 100::UINTEGER, 12::SMALLINT, 12::SMALLINT, 2::TINYINT, 5::UINTEGER, false)
        ) AS t(ticker, bucket_end_ts, last_sip_timestamp, bid_price, bid_size, ask_price, ask_size, bid_exchange, ask_exchange, tape, quote_updates, is_locked)
        ORDER BY ticker, bucket_end_ts
      ) TO '${path.join(quotesDir, 'data.parquet')}'
      (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
    `;
    await conn.run(quotesSql);

    const tradesSql = `
      COPY (
        SELECT * FROM (VALUES
          ('SPY', ${t0Ns - 20n * NS_PER_SEC}::BIGINT, 1::BIGINT, 584.90::DOUBLE, 100::UINTEGER, 12::SMALLINT, 0::SMALLINT, NULL::VARCHAR),
          ('SPY', ${t0Ns - 10n * NS_PER_SEC}::BIGINT, 2::BIGINT, 585.10::DOUBLE, 200::UINTEGER, 11::SMALLINT, 0::SMALLINT, '14'::VARCHAR),
          ('SPY', ${t0Ns - 1n * NS_PER_SEC}::BIGINT, 3::BIGINT, 585.00::DOUBLE, 100::UINTEGER, 12::SMALLINT, 0::SMALLINT, '37'::VARCHAR),
          ('SPY', ${t0Ns - 500n * NS_PER_MS}::BIGINT, 4::BIGINT, 580.00::DOUBLE, 9999::UINTEGER, 12::SMALLINT, 8::SMALLINT, NULL::VARCHAR),
          ('SPY', ${t0Ns}::BIGINT, 5::BIGINT, 585.02::DOUBLE, 50::UINTEGER, 11::SMALLINT, 0::SMALLINT, '12,37'::VARCHAR),
          ('SPY', ${t0Ns + 500n * NS_PER_MS}::BIGINT, 6::BIGINT, 585.02::DOUBLE, 150::UINTEGER, 12::SMALLINT, 0::SMALLINT, '53'::VARCHAR),
          ('SPY', ${t0Ns + 12n * NS_PER_SEC}::BIGINT, 7::BIGINT, 585.05::DOUBLE, 80::UINTEGER, 10::SMALLINT, 0::SMALLINT, '22'::VARCHAR),
          ('SPY', ${t0Ns + 70n * NS_PER_SEC}::BIGINT, 8::BIGINT, 585.11::DOUBLE, 120::UINTEGER, 12::SMALLINT, 0::SMALLINT, NULL::VARCHAR)
        ) AS t(ticker, sip_timestamp, sequence_number, price, size, exchange, correction, conditions)
        ORDER BY ticker, sip_timestamp, sequence_number
      ) TO '${path.join(tradesDir, 'data.parquet')}'
      (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
    `;
    await conn.run(tradesSql);

    // Trades-only day (should be excluded from intersection)
    await conn.run(`
      COPY (
        SELECT 'SPY' AS ticker, ${t0Ns}::BIGINT AS sip_timestamp, 1::BIGINT AS sequence_number,
               586.00::DOUBLE AS price, 100::UINTEGER AS size, 12::SMALLINT AS exchange,
               0::SMALLINT AS correction, NULL::VARCHAR AS conditions
      ) TO '${path.join(tradesOnlyDir, 'data.parquet')}'
      (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
    `);
  } finally {
    conn.closeSync();
  }
}

describe('historicalStore (Parquet V2 ZSTD + causal replay + HTTP Range)', () => {
  let tmpDir = '';
  let server: http.Server | null = null;
  let httpBaseUrl = '';
  let rangeRequestsSeen = 0;

  beforeAll(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'plv-hist-test-'));
    await writeFixtures(tmpDir);

    server = http.createServer((req, res) => {
      const auth = req.headers.authorization;
      if (auth !== 'Bearer test-token') {
        res.writeHead(401);
        res.end('Unauthorized');
        return;
      }
      const reqPath = decodeURIComponent((req.url || '/').split('?')[0]).replace(/^\/+/, '');
      const fullPath = path.join(tmpDir, reqPath);
      if (!fullPath.startsWith(tmpDir) || !fs.existsSync(fullPath)) {
        res.writeHead(404);
        res.end('Not Found');
        return;
      }
      const stat = fs.statSync(fullPath);
      const range = req.headers.range;
      res.setHeader('Accept-Ranges', 'bytes');
      if (req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Length': stat.size });
        res.end();
        return;
      }
      if (range) {
        rangeRequestsSeen++;
        const m = /^bytes=(\d+)-(\d*)$/.exec(range);
        if (!m) {
          res.writeHead(416);
          res.end();
          return;
        }
        const start = Number(m[1]);
        const end = m[2] ? Math.min(stat.size - 1, Number(m[2])) : stat.size - 1;
        res.writeHead(206, {
          'Content-Range': `bytes ${start}-${end}/${stat.size}`,
          'Content-Length': end - start + 1,
        });
        fs.createReadStream(fullPath, { start, end }).pipe(res);
        return;
      }
      res.writeHead(200, { 'Content-Length': stat.size });
      fs.createReadStream(fullPath).pipe(res);
    });

    await new Promise<void>((resolve) => {
      server!.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = server.address();
    if (addr && typeof addr === 'object') {
      httpBaseUrl = `http://127.0.0.1:${addr.port}`;
    }
  });

  afterAll(async () => {
    if (server) {
      await new Promise<void>((resolve) => server!.close(() => resolve()));
    }
    if (tmpDir) {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('intersects quotes_v1 and trades_v1 dates in getAvailability', async () => {
    const store = createHistoricalStore({ storageUri: tmpDir });
    const avail = await store.getAvailability(true);
    expect(avail.ok).toBe(true);
    expect(avail.dates).toEqual(['2025-01-02']);
    expect(avail.minDate).toBe('2025-01-02');
    expect(avail.maxDate).toBe('2025-01-02');
    expect(avail.assetClasses).toEqual(['stocks']);
  });

  it('strictly validates symbol, date, asset class, and time bounds', async () => {
    const store = createHistoricalStore({ storageUri: tmpDir });

    const valid = await store.validate({
      symbol: 'SPY',
      date: '2025-01-02',
      startTimeMs: START_MS,
      assetClass: 'stocks',
    });
    expect(valid.valid).toBe(true);
    expect(valid.quoteCount).toBe(5);
    expect(valid.tradeCount).toBe(7); // corrected trade excluded

    const missingSym = await store.validate({
      symbol: 'ZZZZ',
      date: '2025-01-02',
      startTimeMs: START_MS,
      assetClass: 'stocks',
    });
    expect(missingSym.valid).toBe(false);
    expect(missingSym.reason).toBe('symbol_not_found');

    const incompleteSym = await store.validate({
      symbol: 'AAPL',
      date: '2025-01-02',
      startTimeMs: START_MS,
      assetClass: 'stocks',
    });
    expect(incompleteSym.valid).toBe(false);
    expect(incompleteSym.reason).toBe('incomplete_data');

    const badDate = await store.validate({
      symbol: 'SPY',
      date: '2025-01-03',
      startTimeMs: START_MS,
      assetClass: 'stocks',
    });
    expect(badDate.valid).toBe(false);
    expect(badDate.reason).toBe('date_unavailable');

    const tooEarly = await store.validate({
      symbol: 'SPY',
      date: '2025-01-02',
      startTimeMs: START_MS - 60_000,
      assetClass: 'stocks',
    });
    expect(tooEarly.valid).toBe(false);
    expect(tooEarly.reason).toBe('time_out_of_range');

    const tooLate = await store.validate({
      symbol: 'SPY',
      date: '2025-01-02',
      startTimeMs: START_MS + 120_000,
      assetClass: 'stocks',
    });
    expect(tooLate.valid).toBe(false);
    expect(tooLate.reason).toBe('time_out_of_range');

    const futures = await store.validate({
      symbol: 'ESH7',
      date: '2025-01-02',
      startTimeMs: START_MS,
      assetClass: 'futures',
    });
    expect(futures.valid).toBe(false);
    expect(futures.reason).toBe('unsupported_asset_class');
  });

  it('builds causal bootstrap, merges quotes before trades on ties, and paginates chunks', async () => {
    const store = createHistoricalStore({ storageUri: tmpDir });
    const session = await store.getSession({
      symbol: 'SPY',
      date: '2025-01-02',
      startTimeMs: START_MS,
      assetClass: 'stocks',
      windowSec: 60,
    });
    expect(session.ok).toBe(true);
    expect(session.valid).toBe(true);
    expect(session.bootstrap.sessionComplete).toBe(true);
    expect(session.bootstrap.vapComplete).toBe(true);

    // Causal session aggregates strictly BEFORE START_MS (excludes corrected trade at 580.00)
    expect(session.bootstrap.session.open).toBeCloseTo(584.9, 2);
    expect(session.bootstrap.session.high).toBeCloseTo(585.1, 2);
    expect(session.bootstrap.session.low).toBeCloseTo(584.9, 2);
    expect(session.bootstrap.session.volume).toBe(400);
    expect(session.bootstrap.sessionVap).toEqual([
      [584.9, 50, 50], // first trade before first quote -> neutral 50/50 split
      [585, 0, 100], // 585.00 <= bid 585.00 (Lee-Ready quote rule) -> sell
      [585.1, 200, 0], // 585.10 > prev 584.90 (tick rule fallback before first quote) -> buy
    ]);
    expect(session.bootstrap.quote.bidPrice).toBeCloseTo(585.01, 2);
    expect(session.bootstrap.quote.bidSize).toBe(25_000);
    expect(session.bootstrap.quote.askSize).toBe(18_000);
    expect(session.bootstrap.trades).toHaveLength(3);
    expect(session.bootstrap.trades.map((t: { conditions?: string }) => t.conditions ?? null)).toEqual([
      null,
      '14',
      '37',
    ]);

    // First 60s window events: tie at t0 has quote before trade
    expect(session.chunk.events[0]).toMatchObject({ k: 'q', bs: 25_000, as: 18_000 });
    expect(session.chunk.events.map((e: { k: string; t: number }) => `${e.k}@${e.t - START_MS}`)).toEqual([
      'q@0',
      't@0',
      't@500',
      'q@1000',
      't@12000',
      'q@15000',
    ]);
    expect(
      session.chunk.events
        .filter((e: { k: string }) => e.k === 't')
        .map((e: { c?: string }) => e.c ?? null)
    ).toEqual(['12,37', '53', '22']);
    expect(session.chunk.hasMore).toBe(true);

    // Second chunk covers [60s, 120s)
    const next = await store.getChunk({
      symbol: 'SPY',
      date: '2025-01-02',
      fromNs: session.chunk.nextFromNs,
      windowSec: 60,
    });
    expect(next.ok).toBe(true);
    expect(next.events.map((e: { k: string; t: number }) => `${e.k}@${e.t - START_MS}`)).toEqual([
      't@70000',
      'q@75000',
    ]);
    expect(next.events[0].c).toBeUndefined();
    expect(next.hasMore).toBe(false);
  });

  it('reads Parquet V2 ZSTD over HTTP Range requests with DuckDB httpfs Bearer secret', async () => {
    const store = createHistoricalStore({
      storageUri: tmpDir,
      httpBaseUrl,
      getBearerToken: async () => ({ token: 'test-token', expiryMs: Date.now() + 60_000 }),
    });
    const session = await store.getSession({
      symbol: 'SPY',
      date: '2025-01-02',
      startTimeMs: START_MS,
      assetClass: 'stocks',
      windowSec: 60,
    });
    expect(session.ok).toBe(true);
    expect(session.valid).toBe(true);
    expect(session.chunk.events).toHaveLength(6);
    expect(rangeRequestsSeen).toBeGreaterThan(0);
  });
});
