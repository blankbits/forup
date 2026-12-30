import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
// @ts-expect-error ESM JS module tested directly from Vitest
import { createHistoricalStore } from '../../../historicalStore.js';
// @ts-expect-error ESM JS module tested directly from Vitest
import { applySplitsForSymbol } from '../../../splitResolution.js';
import { applyLiveEventToBars } from '../liveBarUpdater';

describe('Audit 3 price-chart fixes (PC-1, PC-2, PC-3)', () => {
  let tmpDir = '';

  beforeAll(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pc-audit3-'));
  });

  afterAll(() => {
    if (tmpDir) fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('skips Form T (12) during RTH and applies regular OHLC+vol outside RTH when extendedHours=true (PC-1)', () => {
    const rthTs = Date.parse('2024-06-14T15:00:00Z'); // 11:00 ET (RTH)
    const pmTs = Date.parse('2024-06-14T12:00:00Z'); // 08:00 ET (pre-market)
    const baseOpts = { symbol: 'AAPL', timespan: 'minute' as const, bucketSec: 60, extendedHours: true };

    const skippedRth = applyLiveEventToBars(
      [],
      { ev: 'T', sym: 'AAPL', p: 200, s: 100, t: rthTs, c: [12] },
      baseOpts
    );
    expect(skippedRth).toHaveLength(0);

    const appliedPm = applyLiveEventToBars(
      [],
      { ev: 'T', sym: 'AAPL', p: 199.5, s: 50, t: pmTs, c: [12] },
      baseOpts
    );
    expect(appliedPm).toHaveLength(1);
    expect(appliedPm[0]).toMatchObject({ o: 199.5, h: 199.5, l: 199.5, c: 199.5, v: 50 });
  });

  it('adjusts out_of_scope ETF splits while excluding mismatch (PC-2)', async () => {
    const mDir = path.join(tmpDir, 'massive-pc2');
    const rDir = path.join(tmpDir, 'refdata-pc2');
    fs.mkdirSync(path.join(rDir, 'silver'), { recursive: true });
    const inst = await DuckDBInstance.create(':memory:');
    const conn = await inst.connect();
    try {
      for (const [d, px] of [
        ['2024-01-02', 200.0],
        ['2024-01-04', 100.0],
      ] as const) {
        const [y, m] = d.split('-');
        const dir = path.join(mDir, `silver/us_stocks_sip/day_aggs_v1/year=${y}/month=${m}/date=${d}`);
        fs.mkdirSync(dir, { recursive: true });
        const wsNs = BigInt(Date.parse(`${d}T05:00:00Z`)) * 1_000_000n;
        await conn.run(`
          COPY (
            SELECT 'QQQM'::VARCHAR AS ticker, 100::BIGINT AS volume,
                   ${px}::DOUBLE AS open, ${px}::DOUBLE AS close,
                   ${px}::DOUBLE AS high, ${px}::DOUBLE AS low,
                   ${wsNs.toString()}::BIGINT AS window_start, 10::UINTEGER AS transactions
          ) TO '${path.join(dir, 'data.parquet')}'
          (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'ZSTD');
        `);
      }
      await conn.run(`
        COPY (
          SELECT * FROM (VALUES
            ('QQQM', NULL::VARCHAR, DATE '2024-01-03', 0.5::DOUBLE, 2.0::DOUBLE, 'out_of_scope'),
            ('QQQM', NULL::VARCHAR, DATE '2024-01-04', 0.1::DOUBLE, 10.0::DOUBLE, 'mismatch')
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
      symbol: 'QQQM',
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

  it('handles single-FIGI pre-validFrom, reused-ticker gap, and non-membership multi-FIGI (PC-3)', () => {
    const bar = (tradingDate: string, c: number) => ({ tradingDate, o: c, h: c, l: c, c, v: 10 });

    // Single-FIGI pre-validFrom adjusts via intervals[0].figi
    const singleRes = applySplitsForSymbol(
      [bar('2020-01-02', 200), bar('2020-01-05', 100)],
      'NEWCO',
      '2020-01-05',
      {
        hasFigi: true,
        membershipsByTicker: new Map([['NEWCO', [{ validFrom: '2021-01-01', validTo: null, figi: 'F1' }]]]),
        byFigi: new Map([['F1', [{ executionDate: '2020-01-03', priceFactor: 0.5, volumeFactor: 2 }]]]),
        byTicker: new Map(),
      }
    );
    expect(singleRes[0].c).toBeCloseTo(100, 5);

    // Reused ticker gap [2022-01-01, 2024-01-01) belongs to next issuer F_NEW without leaking F_OLD splits
    const gapRes = applySplitsForSymbol(
      [bar('2021-12-30', 50), bar('2023-06-01', 200), bar('2023-07-01', 100)],
      'REU',
      '2023-07-01',
      {
        hasFigi: true,
        membershipsByTicker: new Map([
          [
            'REU',
            [
              { validFrom: '2018-01-01', validTo: '2022-01-01', figi: 'F_OLD' },
              { validFrom: '2024-01-01', validTo: null, figi: 'F_NEW' },
            ],
          ],
        ]),
        byFigi: new Map([
          ['F_OLD', [{ executionDate: '2020-06-01', priceFactor: 0.25, volumeFactor: 4 }]],
          ['F_NEW', [{ executionDate: '2023-06-15', priceFactor: 0.5, volumeFactor: 2 }]],
        ]),
        byTicker: new Map(),
      }
    );
    expect(gapRes[0].c).toBeCloseTo(50, 5);
    expect(gapRes[1].c).toBeCloseTo(100, 5);
    expect(gapRes[2].c).toBeCloseTo(100, 5);

    // Non-membership ticker with multiple distinct FIGIs avoids cross-issuer mixing
    const multiRes = applySplitsForSymbol([bar('2024-01-02', 100)], 'DUP', '2024-01-05', {
      hasFigi: true,
      membershipsByTicker: new Map(),
      byFigi: new Map(),
      byTicker: new Map([
        [
          'DUP',
          [
            { executionDate: '2024-01-03', priceFactor: 0.5, volumeFactor: 2, compositeFigi: 'FA' },
            { executionDate: '2024-01-04', priceFactor: 0.5, volumeFactor: 2, compositeFigi: 'FB' },
          ],
        ],
      ]),
    });
    expect(multiRes[0].c).toBeCloseTo(100, 5);
  });
});
