import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
// @ts-expect-error ESM JS module tested directly from Vitest
import { createHistoricalStore } from '../../../historicalStore.js';

const NS_PER_MIN = 60_000_000_000n;

async function writeFixtures(massiveDir: string, refdataDir: string): Promise<void> {
  const inst = await DuckDBInstance.create(':memory:');
  const conn = await inst.connect();
  try {
    // 2020-12-31 (pre-minute day-only date for fallback testing) + 2024-01-02..2024-01-05 (with minutes)
    const dayRows = [
      { date: '2020-12-31', ticker: 'NVDA', o: 520, h: 528, l: 518, c: 522, v: 1000, n: 100 },
      { date: '2024-01-02', ticker: 'NVDA', o: 492, h: 495, l: 480, c: 482, v: 2000, n: 200 },
      { date: '2024-01-03', ticker: 'NVDA', o: 480, h: 484, l: 472, c: 475, v: 2500, n: 220 },
      { date: '2024-01-04', ticker: 'NVDA', o: 477, h: 485, l: 475, c: 480, v: 3000, n: 240 },
      { date: '2024-01-05', ticker: 'NVDA', o: 484, h: 495, l: 483, c: 491, v: 3500, n: 260 },
      // Post-split date (10:1 split effective 2024-01-04 for fixture verification)
    ];

    for (const r of dayRows) {
      const [y, m] = r.date.split('-');
      const dir = path.join(massiveDir, `silver/us_stocks_sip/day_aggs_v1/year=${y}/month=${m}/date=${r.date}`);
      fs.mkdirSync(dir, { recursive: true });
      const wsNs = BigInt(Date.parse(`${r.date}T05:00:00Z`)) * 1_000_000n;
      await conn.run(`
        COPY (
          SELECT
            '${r.ticker}'::VARCHAR AS ticker,
            ${r.v}::BIGINT AS volume,
            ${r.o}::DOUBLE AS open,
            ${r.c}::DOUBLE AS close,
            ${r.h}::DOUBLE AS high,
            ${r.l}::DOUBLE AS low,
            ${wsNs.toString()}::BIGINT AS window_start,
            ${r.n}::UINTEGER AS transactions
        ) TO '${path.join(dir, 'data.parquet')}'
        (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
      `);
    }

    // Minute bars for 2024-01-02 (includes pre-market 09:29 ET + RTH 09:30..09:36 ET)
    const minDir = path.join(
      massiveDir,
      'silver/us_stocks_sip/minute_aggs_v1/year=2024/month=01/date=2024-01-02'
    );
    fs.mkdirSync(minDir, { recursive: true });
    const rthStartNs = BigInt(Date.parse('2024-01-02T14:30:00Z')) * 1_000_000n;
    const minValues = [
      // Pre-market (09:29 ET)
      `('NVDA', 100::BIGINT, 488.0::DOUBLE, 489.0::DOUBLE, 489.5::DOUBLE, 487.5::DOUBLE, ${(rthStartNs - NS_PER_MIN).toString()}::BIGINT, 10::UINTEGER)`,
      // 09:30 - 09:35 ET (6 RTH minutes -> 2 five-minute buckets)
      `('NVDA', 200::BIGINT, 490.0::DOUBLE, 491.0::DOUBLE, 492.0::DOUBLE, 489.0::DOUBLE, ${rthStartNs.toString()}::BIGINT, 20::UINTEGER)`,
      `('NVDA', 300::BIGINT, 491.0::DOUBLE, 493.0::DOUBLE, 494.0::DOUBLE, 490.5::DOUBLE, ${(rthStartNs + 1n * NS_PER_MIN).toString()}::BIGINT, 30::UINTEGER)`,
      `('NVDA', 150::BIGINT, 493.0::DOUBLE, 492.0::DOUBLE, 493.5::DOUBLE, 491.0::DOUBLE, ${(rthStartNs + 4n * NS_PER_MIN).toString()}::BIGINT, 15::UINTEGER)`,
      `('NVDA', 400::BIGINT, 492.0::DOUBLE, 495.0::DOUBLE, 496.0::DOUBLE, 491.5::DOUBLE, ${(rthStartNs + 5n * NS_PER_MIN).toString()}::BIGINT, 40::UINTEGER)`,
    ];
    await conn.run(`
      COPY (
        SELECT * FROM (VALUES ${minValues.join(',')})
        AS t(ticker, volume, open, close, high, low, window_start, transactions)
        ORDER BY ticker, window_start
      ) TO '${path.join(minDir, 'data.parquet')}'
      (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
    `);

    // Add 2024-01-03..2024-01-05 minute files so 5td resolves to minute_aggs_v1
    for (const d of ['2024-01-03', '2024-01-04', '2024-01-05']) {
      const [y, m] = d.split('-');
      const dDir = path.join(massiveDir, `silver/us_stocks_sip/minute_aggs_v1/year=${y}/month=${m}/date=${d}`);
      fs.mkdirSync(dDir, { recursive: true });
      const tsNs = BigInt(Date.parse(`${d}T14:30:00Z`)) * 1_000_000n;
      await conn.run(`
        COPY (
          SELECT 'NVDA'::VARCHAR AS ticker, 250::BIGINT AS volume, 480.0::DOUBLE AS open,
                 482.0::DOUBLE AS close, 483.0::DOUBLE AS high, 479.0::DOUBLE AS low,
                 ${tsNs.toString()}::BIGINT AS window_start, 25::UINTEGER AS transactions
        ) TO '${path.join(dDir, 'data.parquet')}'
        (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
      `);
    }

    // Optional refdata/silver/splits.parquet with a 10:1 split on 2024-01-04
    const refSilver = path.join(refdataDir, 'silver');
    fs.mkdirSync(refSilver, { recursive: true });
    await conn.run(`
      COPY (
        SELECT
          'NVDA'::VARCHAR AS ticker,
          DATE '2024-01-04' AS execution_date,
          0.1::DOUBLE AS price_factor,
          10.0::DOUBLE AS volume_factor
      ) TO '${path.join(refSilver, 'splits.parquet')}'
      (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
    `);
  } finally {
    conn.closeSync();
  }
}

describe('historicalStore (Parquet V2 + HTTP Range + splits + fallback)', () => {
  let tmpDir = '';
  let massiveDir = '';
  let refdataDir = '';
  let server: http.Server | null = null;
  let httpBaseUrl = '';
  let rangeRequestsSeen = 0;

  beforeAll(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pc-hist-test-'));
    massiveDir = path.join(tmpDir, 'massive');
    refdataDir = path.join(tmpDir, 'refdata');
    await writeFixtures(massiveDir, refdataDir);

    server = http.createServer((req, res) => {
      if (req.headers.authorization !== 'Bearer test-token') {
        res.writeHead(401);
        res.end('Unauthorized');
        return;
      }
      const reqPath = decodeURIComponent((req.url || '/').split('?')[0]).replace(/^\/+/, '');
      const fullPath = path.join(massiveDir, reqPath);
      if (!fullPath.startsWith(massiveDir) || !fs.existsSync(fullPath)) {
        res.writeHead(404);
        res.end('Not Found');
        return;
      }
      const stat = fs.statSync(fullPath);
      res.setHeader('Accept-Ranges', 'bytes');
      if (req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Length': stat.size });
        res.end();
        return;
      }
      const range = req.headers.range;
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

    await new Promise<void>((resolve) => server!.listen(0, '127.0.0.1', resolve));
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('Failed to start HTTP Range server');
    httpBaseUrl = `http://127.0.0.1:${addr.port}`;
  });

  afterAll(async () => {
    if (server) {
      await new Promise<void>((resolve) => server!.close(() => resolve()));
    }
    if (tmpDir) fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('discovers availability and queries daily bars with HTTP Range + split adjustment', async () => {
    const store = createHistoricalStore({
      storageUri: massiveDir,
      refdataUri: refdataDir,
      httpBaseUrl,
      getBearerToken: async () => ({ token: 'test-token' }),
    });

    const avail = await store.getAvailability(true);
    expect(avail.ok).toBe(true);
    expect(avail.minDate).toBe('2020-12-31');
    expect(avail.maxDate).toBe('2024-01-05');
    expect(avail.minuteMinDate).toBe('2024-01-02');
    expect(avail.minuteMaxDate).toBe('2024-01-05');

    const unadj = await store.getBars({
      symbol: 'NVDA',
      preset: '60td',
      asOf: '2024-01-05',
      adjusted: false,
    });
    expect(unadj.ok).toBe(true);
    expect(unadj.barSize).toBe('1D');
    expect(unadj.bars.find((b: { tradingDate: string }) => b.tradingDate === '2024-01-02')?.c).toBe(482);
    expect(rangeRequestsSeen).toBeGreaterThan(0);

    const adj = await store.getBars({
      symbol: 'NVDA',
      preset: '60td',
      asOf: '2024-01-05',
      adjusted: true,
    });
    expect(adj.ok).toBe(true);
    // 2024-01-02 < 2024-01-04 split date -> price * 0.1, vol * 10
    const jan2 = adj.bars.find((b: { tradingDate: string }) => b.tradingDate === '2024-01-02');
    const jan4 = adj.bars.find((b: { tradingDate: string }) => b.tradingDate === '2024-01-04');
    expect(jan2.c).toBeCloseTo(48.2, 5);
    expect(jan2.v).toBe(20000);
    expect(jan4.c).toBeCloseTo(480, 5);
    expect(jan4.v).toBe(3000);
  });

  it('filters minute bars to RTH, resamples 5m buckets, and falls back to daily pre-2021', async () => {
    const store = createHistoricalStore({
      storageUri: massiveDir,
      refdataUri: refdataDir,
    });

    const rth1m = await store.getBars({
      symbol: 'NVDA',
      preset: '1td',
      asOf: '2024-01-02',
      adjusted: false,
      extendedHours: false,
    });
    expect(rth1m.ok).toBe(true);
    expect(rth1m.barSize).toBe('1m');
    expect(rth1m.bars).toHaveLength(4); // pre-market bar excluded

    const ext1m = await store.getBars({
      symbol: 'NVDA',
      preset: '1td',
      asOf: '2024-01-02',
      adjusted: false,
      extendedHours: true,
    });
    expect(ext1m.bars).toHaveLength(5);

    const resampled5m = await store.getBars({
      symbol: 'NVDA',
      preset: 'custom',
      from: '2024-01-02',
      to: '2024-01-05',
      adjusted: false,
      extendedHours: false,
    });
    expect(resampled5m.ok).toBe(true);
    expect(resampled5m.barSize).toBe('5m');
    // 2024-01-02 has 2 buckets (09:30 and 09:35)
    const jan2Buckets = resampled5m.bars.filter(
      (b: { tradingDate: string }) => b.tradingDate === '2024-01-02'
    );
    expect(jan2Buckets).toHaveLength(2);
    expect(jan2Buckets[0].o).toBe(490);
    expect(jan2Buckets[0].h).toBe(494);
    expect(jan2Buckets[0].l).toBe(489);
    expect(jan2Buckets[0].c).toBe(492);
    expect(jan2Buckets[0].v).toBe(650);

    // Pre-2021 custom 1-day range falls back to daily
    const fallback = await store.getBars({
      symbol: 'NVDA',
      preset: 'custom',
      from: '2020-12-31',
      to: '2020-12-31',
      adjusted: false,
    });
    expect(fallback.ok).toBe(true);
    expect(fallback.fallbackToDaily).toBe(true);
    expect(fallback.barSize).toBe('1D');
    expect(fallback.bars).toHaveLength(1);

    // Explicit 1h bucketing preserves 09:00 ET opening-overlap bar and excludes pre-market 09:29 ET (v=100, o=488, l=487.5)
    const hourly = await store.getBars({
      symbol: 'NVDA',
      preset: 'custom',
      from: '2024-01-02',
      to: '2024-01-02',
      barSize: '1h',
      adjusted: false,
      extendedHours: false,
    });
    expect(hourly.ok).toBe(true);
    expect(hourly.barSize).toBe('1h');
    expect(hourly.timespan).toBe('hour');
    expect(hourly.bars).toHaveLength(1);
    expect(hourly.bars[0].o).toBe(490);
    expect(hourly.bars[0].l).toBe(489);
    expect(hourly.bars[0].v).toBe(1050);

    // Invalid barSize returns HTTP 400
    const badBar = await store.getBars({
      symbol: 'NVDA',
      preset: '1td',
      asOf: '2024-01-02',
      barSize: '7m',
    });
    expect(badBar.ok).toBe(false);
    expect(badBar.status).toBe(400);
  });

  it('adjusts daily bars for splits before aggregating into ISO 1W bars', async () => {
    const store = createHistoricalStore({
      storageUri: massiveDir,
      refdataUri: refdataDir,
    });

    // Week of 2024-01-01 contains 2024-01-02 (pre-split, close 482, vol 2000) and
    // 2024-01-04 (10:1 split date, close 480, vol 3000) + 2024-01-05.
    // Adjusted daily 2024-01-02 becomes price * 0.1 (~48.x) and vol * 10 (20000).
    // Weekly bar keyed to Monday 2024-01-01 must reflect adjusted open/high/low/volume, NOT 482 * 0.1 applied post-rollup to 480!
    const wkAdj = await store.getBars({
      symbol: 'NVDA',
      preset: 'custom',
      from: '2024-01-02',
      to: '2024-01-05',
      barSize: '1W',
      adjusted: true,
    });
    const dailyAdj = await store.getBars({
      symbol: 'NVDA',
      preset: 'custom',
      from: '2024-01-02',
      to: '2024-01-05',
      barSize: '1D',
      adjusted: true,
    });
    expect(wkAdj.ok).toBe(true);
    expect(wkAdj.bars).toHaveLength(1);
    const week = wkAdj.bars[0];
    expect(week.tradingDate).toBe('2024-01-01');
    const expectedOpen = dailyAdj.bars[0].o;
    const expectedClose = dailyAdj.bars[dailyAdj.bars.length - 1].c;
    const expectedHigh = Math.max(...dailyAdj.bars.map((b: { h: number }) => b.h));
    const expectedLow = Math.min(...dailyAdj.bars.map((b: { l: number }) => b.l));
    const expectedVol = dailyAdj.bars.reduce((s: number, b: { v: number }) => s + b.v, 0);
    expect(week.o).toBeCloseTo(expectedOpen, 5);
    expect(week.c).toBeCloseTo(expectedClose, 5);
    expect(week.h).toBeCloseTo(expectedHigh, 5);
    expect(week.l).toBeCloseTo(expectedLow, 5);
    expect(week.v).toBe(expectedVol);
  });

  it('uses Monday week_start for unadjusted 1W bars and skips cache when splits.parquet is unreadable', async () => {
    const store = createHistoricalStore({
      storageUri: massiveDir,
      refdataUri: refdataDir,
    });
    const wkUnadj = await store.getBars({
      symbol: 'NVDA',
      preset: 'custom',
      from: '2024-01-02',
      to: '2024-01-05',
      barSize: '1W',
      adjusted: false,
    });
    expect(wkUnadj.ok).toBe(true);
    expect(wkUnadj.bars).toHaveLength(1);
    expect(wkUnadj.bars[0].tradingDate).toBe('2024-01-01');

    // Corrupt splits.parquet -> degraded read must NOT be cached across calls.
    const badRef = path.join(tmpDir, 'refdata-bad');
    fs.mkdirSync(path.join(badRef, 'silver'), { recursive: true });
    const badSplitsPath = path.join(badRef, 'silver', 'splits.parquet');
    fs.writeFileSync(badSplitsPath, 'NOT_A_PARQUET_FILE');

    const degradedStore = createHistoricalStore({
      storageUri: massiveDir,
      refdataUri: badRef,
      splitsErrorCacheMs: 0,
    });
    const first = await degradedStore.getBars({
      symbol: 'NVDA',
      preset: '60td',
      asOf: '2024-01-05',
      adjusted: true,
    });
    expect(first.ok).toBe(true);
    // Replace corrupt file with valid fixture splits.parquet; next call must NOT return stale cached result.
    fs.copyFileSync(path.join(refdataDir, 'silver', 'splits.parquet'), badSplitsPath);
    const second = await degradedStore.getBars({
      symbol: 'NVDA',
      preset: '60td',
      asOf: '2024-01-05',
      adjusted: true,
    });
    expect(second.ok).toBe(true);
    const jan2 = second.bars.find((b: { tradingDate: string }) => b.tradingDate === '2024-01-02');
    expect(jan2.c).toBeCloseTo(48.2, 5);
  });

  it('excludes mismatch splits and scopes reused-ticker splits by composite_figi', async () => {
    const mDir = path.join(tmpDir, 'massive-h4');
    const rDir = path.join(tmpDir, 'refdata-h4');
    fs.mkdirSync(path.join(rDir, 'silver'), { recursive: true });
    const inst = await DuckDBInstance.create(':memory:');
    const conn = await inst.connect();
    try {
      for (const [d, c] of [
        ['2023-12-29', 100.0],
        ['2024-01-02', 200.0],
        ['2024-01-04', 100.0],
      ] as const) {
        const [y, m] = d.split('-');
        const dir = path.join(mDir, `silver/us_stocks_sip/day_aggs_v1/year=${y}/month=${m}/date=${d}`);
        fs.mkdirSync(dir, { recursive: true });
        const wsNs = BigInt(Date.parse(`${d}T05:00:00Z`)) * 1_000_000n;
        await conn.run(`
          COPY (
            SELECT 'REUS'::VARCHAR AS ticker, 1000::BIGINT AS volume,
                   ${c}::DOUBLE AS open, ${c}::DOUBLE AS close,
                   ${c}::DOUBLE AS high, ${c}::DOUBLE AS low,
                   ${wsNs.toString()}::BIGINT AS window_start, 10::UINTEGER AS transactions
          ) TO '${path.join(dir, 'data.parquet')}'
          (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
        `);
      }
      await conn.run(`
        COPY (
          SELECT * FROM (VALUES
            ('SP500', 'REUS', DATE '2020-01-01', DATE '2024-01-01', 'BBG_OLD'),
            ('SP500', 'REUS', DATE '2024-01-01', NULL::DATE, 'BBG_NEW')
          ) AS t(universe_id, ticker, valid_from, valid_to, composite_figi)
        ) TO '${path.join(rDir, 'silver', 'universe_memberships.parquet')}'
        (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
      `);
      await conn.run(`
        COPY (
          SELECT * FROM (VALUES
            ('REUS', 'BBG_NEW', DATE '2024-01-03', 0.5::DOUBLE, 2.0::DOUBLE, 'verified'),
            ('REUS', 'BBG_NEW', DATE '2024-01-04', 0.1::DOUBLE, 10.0::DOUBLE, 'mismatch')
          ) AS t(ticker, composite_figi, execution_date, price_factor, volume_factor, validation_status)
        ) TO '${path.join(rDir, 'silver', 'splits.parquet')}'
        (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
      `);
    } finally {
      conn.closeSync();
      inst.closeSync();
    }

    const store = createHistoricalStore({ storageUri: mDir, refdataUri: rDir });
    const res = await store.getBars({
      symbol: 'REUS',
      preset: 'custom',
      from: '2023-12-29',
      to: '2024-01-04',
      barSize: '1D',
      adjusted: true,
    });
    expect(res.ok).toBe(true);
    const byDate = new Map(res.bars.map((b: { tradingDate: string; c: number }) => [b.tradingDate, b.c]));
    // 2023-12-29 belongs to BBG_OLD -> must NOT receive BBG_NEW's 2024-01-03 split!
    expect(byDate.get('2023-12-29')).toBeCloseTo(100.0, 5);
    // 2024-01-02 belongs to BBG_NEW -> receives verified 0.5x split, ignores mismatch 0.1x split!
    expect(byDate.get('2024-01-02')).toBeCloseTo(100.0, 5);
    expect(byDate.get('2024-01-04')).toBeCloseTo(100.0, 5);
  });

  it('falls back to byTicker when legacy splits.parquet omits composite_figi even with memberships present', async () => {
    const mDir = path.join(tmpDir, 'massive-legacy-splits');
    const rDir = path.join(tmpDir, 'refdata-legacy-splits');
    fs.mkdirSync(path.join(rDir, 'silver'), { recursive: true });
    const inst = await DuckDBInstance.create(':memory:');
    const conn = await inst.connect();
    try {
      for (const [d, c] of [
        ['2024-01-02', 200.0],
        ['2024-01-04', 100.0],
      ] as const) {
        const [y, m] = d.split('-');
        const dir = path.join(mDir, `silver/us_stocks_sip/day_aggs_v1/year=${y}/month=${m}/date=${d}`);
        fs.mkdirSync(dir, { recursive: true });
        const wsNs = BigInt(Date.parse(`${d}T05:00:00Z`)) * 1_000_000n;
        await conn.run(`
          COPY (
            SELECT 'LGCF'::VARCHAR AS ticker, 1000::BIGINT AS volume,
                   ${c}::DOUBLE AS open, ${c}::DOUBLE AS close,
                   ${c}::DOUBLE AS high, ${c}::DOUBLE AS low,
                   ${wsNs.toString()}::BIGINT AS window_start, 10::UINTEGER AS transactions
          ) TO '${path.join(dir, 'data.parquet')}'
          (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
        `);
      }
      await conn.run(`
        COPY (
          SELECT 'SP500' AS universe_id, 'LGCF' AS ticker,
                 DATE '2020-01-01' AS valid_from, NULL::DATE AS valid_to,
                 'BBG_LEGACY' AS composite_figi
        ) TO '${path.join(rDir, 'silver', 'universe_memberships.parquet')}'
        (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
      `);
      // Legacy splits schema without composite_figi or validation_status.
      await conn.run(`
        COPY (
          SELECT 'LGCF' AS ticker, DATE '2024-01-03' AS execution_date,
                 0.5::DOUBLE AS price_factor, 2.0::DOUBLE AS volume_factor
        ) TO '${path.join(rDir, 'silver', 'splits.parquet')}'
        (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
      `);
    } finally {
      conn.closeSync();
      inst.closeSync();
    }

    const store = createHistoricalStore({ storageUri: mDir, refdataUri: rDir });
    const res = await store.getBars({
      symbol: 'LGCF',
      preset: 'custom',
      from: '2024-01-02',
      to: '2024-01-04',
      barSize: '1D',
      adjusted: true,
    });
    expect(res.ok).toBe(true);
    const byDate = new Map(res.bars.map((b: { tradingDate: string; c: number }) => [b.tradingDate, b.c]));
    expect(byDate.get('2024-01-02')).toBeCloseTo(100.0, 5);
    expect(byDate.get('2024-01-04')).toBeCloseTo(100.0, 5);
  });

  it('ignores empty FORUP_MASSIVE_URI and FORUP_REFDATA_URI env strings', () => {
    const prevMassive = process.env.FORUP_MASSIVE_URI;
    const prevRef = process.env.FORUP_REFDATA_URI;
    const prevRoot = process.env.FORUP_STORAGE_URI;
    try {
      process.env.FORUP_STORAGE_URI = 'gs://example-lake';
      process.env.FORUP_MASSIVE_URI = '   ';
      process.env.FORUP_REFDATA_URI = '';
      const store = createHistoricalStore();
      expect(store.storageUri).toBe('gs://example-lake/massive');
      expect(store.refdataUri).toBe('gs://example-lake/refdata');
    } finally {
      if (prevMassive === undefined) delete process.env.FORUP_MASSIVE_URI;
      else process.env.FORUP_MASSIVE_URI = prevMassive;
      if (prevRef === undefined) delete process.env.FORUP_REFDATA_URI;
      else process.env.FORUP_REFDATA_URI = prevRef;
      if (prevRoot === undefined) delete process.env.FORUP_STORAGE_URI;
      else process.env.FORUP_STORAGE_URI = prevRoot;
    }
  });
});


