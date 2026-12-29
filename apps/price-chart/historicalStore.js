import fs from 'node:fs';
import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { GoogleAuth } from 'google-auth-library';
import {
  DEFAULT_LAKE_URI,
  createDuckDbLakeClient,
  encodeObjectPath,
  formatLakeObjectUri,
  nsToMs,
  parseGsUri,
  resolveEnvDuckDbOptions,
  resolveLakeDomainUri,
  scanLocalParquetDates,
  sqlString,
  sqlStringList,
  toBigIntOrNull,
  toNum,
} from 'forup-node-lake';
import { getIsoMondayDate } from 'forup-node-lake/browser';
import {
  BAR_SIZES,
  computePeriodSummary,
  DEFAULT_PRESET,
  getMaxTradingDaysForBarSize,
  getNyDateString,
  getNyRthBoundsNs,
  isValidBarSize,
  isValidDateString,
  isValidPreset,
  resolveBarSpec,
} from './barScaling.js';

export { DEFAULT_LAKE_URI };
export const DEFAULT_HISTORICAL_STORAGE_URI = `${DEFAULT_LAKE_URI}/massive`;
export const DEFAULT_REFDATA_STORAGE_URI = `${DEFAULT_LAKE_URI}/refdata`;

const DAY_AGGS_DATASET = 'us_stocks_sip/day_aggs_v1';
const MINUTE_AGGS_DATASET = 'us_stocks_sip/minute_aggs_v1';
const SPLITS_REL_PATH = 'silver/splits.parquet';
const MEMBERSHIPS_REL_PATH = 'silver/universe_memberships.parquet';
const SYMBOL_RE = /^[A-Z0-9.:/_-]{1,20}$/;

const AVAILABILITY_CACHE_MS = 5 * 60 * 1000;
const SPLITS_CACHE_MS = 15 * 60 * 1000;
const QUERY_CACHE_TTL_MS = 10 * 60 * 1000;
const QUERY_CACHE_MAX_SIZE = 128;

const TRADING_DAY_SLICE = {
  today: 1,
  '1td': 1,
  '5td': 5,
  '20td': 20,
  '60td': 60,
  '1y': 252,
};

function dateToUtcMidnightMs(dateStr) {
  const [y, m, d] = dateStr.split('-').map(Number);
  return Date.UTC(y, m - 1, d);
}

export function aggregateDailyBarsToWeekly(dailyBars) {
  const buckets = new Map();
  for (const bar of dailyBars) {
    if (!bar || !bar.tradingDate) continue;
    const weekStart = getIsoMondayDate(bar.tradingDate);
    const existing = buckets.get(weekStart);
    if (!existing) {
      buckets.set(weekStart, {
        t: dateToUtcMidnightMs(weekStart),
        tradingDate: weekStart,
        o: bar.o,
        h: bar.h,
        l: bar.l,
        c: bar.c,
        v: bar.v,
        n: bar.n,
      });
    } else {
      existing.h = Math.max(existing.h, bar.h);
      existing.l = Math.min(existing.l, bar.l);
      existing.c = bar.c;
      existing.v += bar.v;
      existing.n += bar.n;
    }
  }
  return Array.from(buckets.values()).sort((a, b) => a.t - b.t);
}

function formatIsoDate(value) {
  if (value === null || value === undefined) return '';
  if (value instanceof Date) return value.toISOString().slice(0, 10);
  if (typeof value === 'object' && typeof value.toString === 'function') {
    const s = String(value.toString()).trim();
    const m = /^(\d{4}-\d{2}-\d{2})/.exec(s);
    if (m) return m[1];
  }
  const s = String(value).trim();
  const m = /^(\d{4}-\d{2}-\d{2})/.exec(s);
  return m ? m[1] : s;
}

/**
 * GCS-backed historical OHLCV bar store reading `massive-ingest` Silver Parquet V2
 * (`us_stocks_sip/day_aggs_v1` and `us_stocks_sip/minute_aggs_v1`) plus optional
 * point-in-time split factors from `refdata/silver/splits.parquet`.
 *
 * Strictly zero Massive API calls.
 */
export function createHistoricalStore(options = {}) {
  const rawUri = String(
    options.storageUri ??
      resolveLakeDomainUri(
        'massive',
        process.env.FORUP_MASSIVE_URI?.trim() || process.env.FORUP_HISTORICAL_STORAGE_URI?.trim(),
        DEFAULT_HISTORICAL_STORAGE_URI
      )
  ).trim();

  const rawRefUri = String(
    options.refdataUri ??
      resolveLakeDomainUri(
        'refdata',
        process.env.FORUP_REFDATA_URI?.trim() || process.env.FORUP_REFDATA_STORAGE_URI?.trim(),
        DEFAULT_REFDATA_STORAGE_URI
      )
  ).trim();

  const gsInfo = parseGsUri(rawUri);
  const refGsInfo = parseGsUri(rawRefUri);
  const isGcs = Boolean(gsInfo);
  const isRemoteHttp = Boolean(options.httpBaseUrl) || isGcs || Boolean(refGsInfo);
  const localRoot = isGcs ? '' : path.resolve(rawUri);
  const localRefRoot = refGsInfo ? '' : path.resolve(rawRefUri);
  const envDuckDb = resolveEnvDuckDbOptions('384MB', 6);
  const memoryLimit = options.memoryLimit || envDuckDb.memoryLimit;
  const threads =
    Number.isInteger(options.threads) && options.threads > 0 ? options.threads : envDuckDb.threads;
  const availabilityCacheMs =
    typeof options.availabilityCacheMs === 'number'
      ? options.availabilityCacheMs
      : AVAILABILITY_CACHE_MS;
  const splitsErrorCacheMs =
    typeof options.splitsErrorCacheMs === 'number' ? options.splitsErrorCacheMs : 60_000;

  const lakeClient = createDuckDbLakeClient({
    DuckDBInstance,
    GoogleAuth,
    isRemoteHttp,
    httpBaseUrl: options.httpBaseUrl ?? null,
    getBearerToken: options.getBearerToken ?? null,
    memoryLimit,
    threads,
  });
  const { listGcsDatasetObjects, withDuckDb } = lakeClient;

  /** @type {{ expiresAtMs: number; days: Map<string, string>; minutes: Map<string, string>; dayDates: string[]; minuteDates: string[] } | null} */
  let availabilityCache = null;

  /** @type {{ expiresAtMs: number; byTicker: Map<string, Array<{ executionDate: string; priceFactor: number; volumeFactor: number }>>; byFigi: Map<string, Array<{ executionDate: string; priceFactor: number; volumeFactor: number }>>; membershipsByTicker: Map<string, Array<{ validFrom: string; validTo: string | null; figi: string }>>; hasFigi?: boolean; degraded?: boolean } | null} */
  let splitsCache = null;

  /** @type {Map<string, { expiresAtMs: number; payload: Record<string, unknown> }>} */
  const queryCache = new Map();

  function formatObjectUri(bucketInfo, rawPath, localBase) {
    return formatLakeObjectUri(bucketInfo, rawPath, localBase, options.httpBaseUrl);
  }

  function resolveRefdataFileUri(relPath, overrideHttpPath) {
    if (overrideHttpPath) {
      return formatObjectUri(null, overrideHttpPath, localRefRoot);
    }
    if (refGsInfo) {
      const objPath = refGsInfo.prefix ? `${refGsInfo.prefix}/${relPath}` : relPath;
      return `https://storage.googleapis.com/${refGsInfo.bucket}/${encodeObjectPath(objPath)}`;
    }
    const localPath = path.join(localRefRoot, relPath);
    return fs.existsSync(localPath) ? localPath : null;
  }

  function resolveSplitsUri() {
    return resolveRefdataFileUri(SPLITS_REL_PATH, options.splitsHttpPath);
  }

  function resolveMembershipsUri() {
    return resolveRefdataFileUri(MEMBERSHIPS_REL_PATH, options.membershipsHttpPath);
  }

  async function getAvailabilityMaps(forceRefresh = false) {
    const now = Date.now();
    if (!forceRefresh && availabilityCache && now < availabilityCache.expiresAtMs) {
      return availabilityCache;
    }
    if (forceRefresh) {
      queryCache.clear();
      splitsCache = null;
    }

    let days;
    let minutes;
    if (isGcs) {
      [days, minutes] = await Promise.all([
        listGcsDatasetObjects(gsInfo, DAY_AGGS_DATASET),
        listGcsDatasetObjects(gsInfo, MINUTE_AGGS_DATASET),
      ]);
    } else {
      days = scanLocalParquetDates(path.join(localRoot, 'silver', DAY_AGGS_DATASET));
      minutes = scanLocalParquetDates(path.join(localRoot, 'silver', MINUTE_AGGS_DATASET));
    }

    const dayDates = Array.from(days.keys()).sort();
    const minuteDates = Array.from(minutes.keys()).sort();

    availabilityCache = {
      expiresAtMs: now + availabilityCacheMs,
      days,
      minutes,
      dayDates,
      minuteDates,
    };
    return availabilityCache;
  }

  async function loadSplitsMap() {
    const now = Date.now();
    if (splitsCache && now < splitsCache.expiresAtMs) {
      return {
        byTicker: splitsCache.byTicker,
        byFigi: splitsCache.byFigi,
        membershipsByTicker: splitsCache.membershipsByTicker,
        hasFigi: Boolean(splitsCache.hasFigi),
        degraded: Boolean(splitsCache.degraded),
      };
    }

    const splitsUri = resolveSplitsUri();
    const membershipsUri = resolveMembershipsUri();
    /** @type {Map<string, Array<{ executionDate: string; priceFactor: number; volumeFactor: number }>>} */
    const byTicker = new Map();
    /** @type {Map<string, Array<{ executionDate: string; priceFactor: number; volumeFactor: number }>>} */
    const byFigi = new Map();
    /** @type {Map<string, Array<{ validFrom: string; validTo: string | null; figi: string }>>} */
    const membershipsByTicker = new Map();
    let hasFigi = false;

    if (!splitsUri) {
      splitsCache = {
        expiresAtMs: now + SPLITS_CACHE_MS,
        byTicker,
        byFigi,
        membershipsByTicker,
        hasFigi: false,
        degraded: false,
      };
      return { byTicker, byFigi, membershipsByTicker, hasFigi: false, degraded: false };
    }

    try {
      await withDuckDb(async (conn) => {
        const descReader = await conn.runAndReadAll(
          `DESCRIBE SELECT * FROM read_parquet(${sqlString(splitsUri)})`
        );
        const cols = new Set(descReader.getRowObjects().map((r) => String(r.column_name || '')));
        const hasStatus = cols.has('validation_status');
        hasFigi = cols.has('composite_figi');
        const figiSelect = hasFigi ? 'composite_figi' : 'NULL::VARCHAR AS composite_figi';
        const statusFilter = hasStatus
          ? "AND COALESCE(validation_status, '') NOT IN ('mismatch', 'out_of_scope')"
          : '';
        const reader = await conn.runAndReadAll(
          `
          SELECT
            UPPER(ticker) AS ticker,
            ${figiSelect},
            CAST(execution_date AS VARCHAR) AS execution_date,
            price_factor,
            volume_factor
          FROM read_parquet(${sqlString(splitsUri)})
          WHERE ticker IS NOT NULL
            AND execution_date IS NOT NULL
            AND price_factor > 0
            AND volume_factor > 0
            AND isfinite(price_factor)
            AND isfinite(volume_factor)
            ${statusFilter}
          ORDER BY execution_date ASC
          `
        );
        for (const row of reader.getRowObjects()) {
          const ticker = String(row.ticker || '').trim().toUpperCase();
          const figi = row.composite_figi ? String(row.composite_figi).trim() : '';
          const executionDate = formatIsoDate(row.execution_date);
          const priceFactor = toNum(row.price_factor, 0);
          const volumeFactor = toNum(row.volume_factor, 0);
          if (!ticker || !isValidDateString(executionDate) || priceFactor <= 0 || volumeFactor <= 0) {
            continue;
          }
          const rec = { executionDate, priceFactor, volumeFactor };
          let list = byTicker.get(ticker);
          if (!list) {
            list = [];
            byTicker.set(ticker, list);
          }
          list.push(rec);
          if (figi) {
            let fList = byFigi.get(figi);
            if (!fList) {
              fList = [];
              byFigi.set(figi, fList);
            }
            fList.push(rec);
          }
        }

        if (membershipsUri) {
          try {
            const memReader = await conn.runAndReadAll(
              `
              SELECT
                UPPER(ticker) AS ticker,
                CAST(valid_from AS VARCHAR) AS valid_from,
                CAST(valid_to AS VARCHAR) AS valid_to,
                composite_figi
              FROM read_parquet(${sqlString(membershipsUri)})
              WHERE ticker IS NOT NULL
                AND valid_from IS NOT NULL
                AND composite_figi IS NOT NULL
              ORDER BY UPPER(ticker), valid_from ASC
              `
            );
            for (const row of memReader.getRowObjects()) {
              const ticker = String(row.ticker || '').trim().toUpperCase();
              const validFrom = formatIsoDate(row.valid_from);
              const validToRaw = row.valid_to ? formatIsoDate(row.valid_to) : '';
              const validTo = isValidDateString(validToRaw) ? validToRaw : null;
              const figi = String(row.composite_figi || '').trim();
              if (!ticker || !isValidDateString(validFrom) || !figi) continue;
              let list = membershipsByTicker.get(ticker);
              if (!list) {
                list = [];
                membershipsByTicker.set(ticker, list);
              }
              list.push({ validFrom, validTo, figi });
            }
          } catch {
            // Optional memberships enrichment unavailable; fall back to ticker-keyed validated splits.
          }
        }
      });
    } catch {
      // Splits enrichment failed transiently; avoid caching unadjusted bars under adjusted=1
      if (splitsErrorCacheMs > 0) {
        splitsCache = {
          expiresAtMs: now + splitsErrorCacheMs,
          byTicker,
          byFigi,
          membershipsByTicker,
          hasFigi: false,
          degraded: true,
        };
      }
      return { byTicker, byFigi, membershipsByTicker, hasFigi: false, degraded: true };
    }

    splitsCache = {
      expiresAtMs: now + SPLITS_CACHE_MS,
      byTicker,
      byFigi,
      membershipsByTicker,
      hasFigi,
      degraded: false,
    };
    return { byTicker, byFigi, membershipsByTicker, hasFigi, degraded: false };
  }

  function resolveMemberFigiAtDate(intervals, dateStr, allowFallback = true) {
    if (!intervals || intervals.length === 0) return null;
    for (let i = 0; i < intervals.length; i++) {
      const iv = intervals[i];
      if (iv.validFrom <= dateStr && (iv.validTo === null || dateStr < iv.validTo)) {
        return iv.figi;
      }
    }
    if (!allowFallback) return null;
    let fallback = null;
    for (let i = 0; i < intervals.length; i++) {
      const iv = intervals[i];
      if (iv.validFrom <= dateStr) {
        fallback = iv.figi;
      }
    }
    return fallback;
  }

  function applySplitsForSymbol(bars, symbol, windowEndDate, splitsResult) {
    if (!bars || bars.length === 0) return bars;
    const intervals = splitsResult.membershipsByTicker.get(symbol);
    if (splitsResult.hasFigi && intervals && intervals.length > 0) {
      const distinctFigis = new Set(intervals.map((iv) => iv.figi));
      const isReused = distinctFigis.size > 1;
      const targetFigi = resolveMemberFigiAtDate(intervals, windowEndDate, !isReused);
      if (!targetFigi) {
        // Pre-valid_from or inter-membership gap for a known symbol: never leak byTicker splits.
        return bars;
      }
      const figiSplits = splitsResult.byFigi.get(targetFigi);
      if (!figiSplits || figiSplits.length === 0) return bars;
      if (!isReused) {
        return applySplitAdjustments(bars, figiSplits, windowEndDate);
      }
      // Reused ticker: strict [validFrom, validTo) matching so gaps never inherit prior issuer splits.
      const relevant = figiSplits.filter((s) => s.executionDate <= windowEndDate);
      if (relevant.length === 0) return bars;
      return bars.map((bar) => {
        const barFigi = resolveMemberFigiAtDate(intervals, bar.tradingDate, false);
        if (barFigi !== targetFigi) return bar;
        return adjustBarWithRelevantSplits(bar, relevant);
      });
    }
    const tickerSplits = splitsResult.byTicker.get(symbol);
    return tickerSplits ? applySplitAdjustments(bars, tickerSplits, windowEndDate) : bars;
  }

  function adjustBarWithRelevantSplits(bar, relevant) {
    let priceMult = 1;
    let volMult = 1;
    for (let i = 0; i < relevant.length; i++) {
      const sp = relevant[i];
      if (bar.tradingDate < sp.executionDate) {
        priceMult *= sp.priceFactor;
        volMult *= sp.volumeFactor;
      }
    }
    if (priceMult === 1 && volMult === 1) return bar;
    return {
      ...bar,
      o: bar.o * priceMult,
      h: bar.h * priceMult,
      l: bar.l * priceMult,
      c: bar.c * priceMult,
      v: Math.round(bar.v * volMult),
    };
  }

  function applySplitAdjustments(bars, splitsForTicker, windowEndDate) {
    if (!splitsForTicker || splitsForTicker.length === 0 || bars.length === 0) return bars;
    const relevant = splitsForTicker.filter((s) => s.executionDate <= windowEndDate);
    if (relevant.length === 0) return bars;

    return bars.map((bar) => adjustBarWithRelevantSplits(bar, relevant));
  }

  function cacheGet(key) {
    const entry = queryCache.get(key);
    if (!entry) return null;
    if (Date.now() >= entry.expiresAtMs) {
      queryCache.delete(key);
      return null;
    }
    queryCache.delete(key);
    queryCache.set(key, entry);
    return entry.payload;
  }

  function cacheSet(key, payload) {
    if (queryCache.has(key)) {
      queryCache.delete(key);
    } else if (queryCache.size >= QUERY_CACHE_MAX_SIZE) {
      const oldest = queryCache.keys().next().value;
      if (oldest !== undefined) queryCache.delete(oldest);
    }
    queryCache.set(key, { expiresAtMs: Date.now() + QUERY_CACHE_TTL_MS, payload });
  }

  async function getAvailability(forceRefresh = false) {
    const avail = await getAvailabilityMaps(forceRefresh);
    return {
      ok: true,
      minDate: avail.dayDates.length > 0 ? avail.dayDates[0] : null,
      maxDate: avail.dayDates.length > 0 ? avail.dayDates[avail.dayDates.length - 1] : null,
      minuteMinDate: avail.minuteDates.length > 0 ? avail.minuteDates[0] : null,
      minuteMaxDate:
        avail.minuteDates.length > 0 ? avail.minuteDates[avail.minuteDates.length - 1] : null,
      dayCount: avail.dayDates.length,
      minuteCount: avail.minuteDates.length,
      dates: avail.dayDates,
    };
  }

  async function getBars({
    symbol,
    preset = DEFAULT_PRESET,
    barSize = '',
    asOf = '',
    from = '',
    to = '',
    adjusted = true,
    extendedHours = false,
    signal,
  }) {
    const cleanSym = String(symbol || '').trim().toUpperCase();
    if (!SYMBOL_RE.test(cleanSym)) {
      return { ok: false, status: 400, message: 'Enter a valid ticker symbol (1–20 characters).' };
    }

    const rawPreset = typeof preset === 'string' ? preset.trim() : '';
    if (rawPreset && !isValidPreset(rawPreset)) {
      return {
        ok: false,
        status: 400,
        message: `Invalid preset "${rawPreset}".`,
      };
    }
    const cleanPreset = rawPreset || DEFAULT_PRESET;
    const cleanBarSize = typeof barSize === 'string' ? barSize.trim() : '';
    if (cleanBarSize && cleanBarSize !== 'auto' && !isValidBarSize(cleanBarSize)) {
      return {
        ok: false,
        status: 400,
        message: `Invalid barSize "${cleanBarSize}". Expected one of: ${BAR_SIZES.join(', ')}.`,
      };
    }

    const cleanAsOf = String(asOf || '').trim();
    const cleanFrom = String(from || '').trim();
    const cleanTo = String(to || '').trim();

    if (cleanPreset === 'custom') {
      if (!isValidDateString(cleanFrom) || !isValidDateString(cleanTo)) {
        return {
          ok: false,
          status: 400,
          message: 'Provide valid From and To dates (YYYY-MM-DD) for a Custom range.',
        };
      }
      if (cleanFrom > cleanTo) {
        return {
          ok: false,
          status: 400,
          message: 'From date must be on or before To date.',
        };
      }
    }

    const avail = await getAvailabilityMaps(false);
    if (avail.dayDates.length === 0) {
      return {
        ok: false,
        status: 404,
        message: 'No historical Parquet trading dates available in storage.',
      };
    }

    let targetDates = [];
    if (cleanPreset === 'custom') {
      targetDates = avail.dayDates.filter((d) => d >= cleanFrom && d <= cleanTo);
    } else {
      if (cleanAsOf && !isValidDateString(cleanAsOf)) {
        return {
          ok: false,
          status: 400,
          message: 'Invalid asOf date (expected YYYY-MM-DD).',
        };
      }
      const anchorCap = cleanAsOf || avail.dayDates[avail.dayDates.length - 1];
      const eligible = avail.dayDates.filter((d) => d <= anchorCap);
      const count = TRADING_DAY_SLICE[cleanPreset] ?? 60;
      targetDates = eligible.slice(Math.max(0, eligible.length - count));
    }

    if (targetDates.length === 0) {
      return {
        ok: false,
        status: 404,
        message: 'No historical trading dates match the selected range.',
      };
    }

    const windowStartDate = targetDates[0];
    const windowEndDate = targetDates[targetDates.length - 1];
    let barSpec = resolveBarSpec({
      preset: cleanPreset,
      tradingDayCount: targetDates.length,
      barSize: cleanBarSize,
    });
    if (!barSpec) {
      return {
        ok: false,
        status: 400,
        message: `Invalid barSize "${cleanBarSize}". Expected one of: ${BAR_SIZES.join(', ')}.`,
      };
    }

    if (cleanBarSize && cleanBarSize !== 'auto') {
      const maxDays = getMaxTradingDaysForBarSize(barSpec.barSize, 'historical');
      if (maxDays !== null && targetDates.length > maxDays) {
        return {
          ok: false,
          status: 400,
          message: `${barSpec.barSize} bars support up to ${maxDays} trading days in Historical mode (selected ${targetDates.length}td). Choose a larger bar size or shorter range.`,
        };
      }
    }

    let fallbackToDaily = false;
    if (barSpec.dataset === 'minute_aggs_v1') {
      const allCoveredByMinutes = targetDates.every((d) => avail.minutes.has(d));
      if (!allCoveredByMinutes) {
        fallbackToDaily = true;
        barSpec =
          targetDates.length > 400
            ? {
                barSize: '1W',
                multiplier: 1,
                timespan: 'week',
                dataset: 'day_aggs_v1',
                bucketSec: 604800,
              }
            : {
                barSize: '1D',
                multiplier: 1,
                timespan: 'day',
                dataset: 'day_aggs_v1',
                bucketSec: 86400,
              };
      }
    }

    const reqBarKey = cleanBarSize || 'auto';
    const cacheKey = `${cleanSym}|${cleanPreset}|${windowStartDate}|${windowEndDate}|${reqBarKey}|${barSpec.barSize}|${fallbackToDaily ? 1 : 0}|${adjusted ? 1 : 0}|${extendedHours ? 1 : 0}`;
    const cached = cacheGet(cacheKey);
    if (cached) return cached;

    const uris = targetDates
      .map((d) => {
        const raw =
          barSpec.dataset === 'minute_aggs_v1' ? avail.minutes.get(d) : avail.days.get(d);
        return raw ? formatObjectUri(gsInfo, raw, localRoot) : null;
      })
      .filter(Boolean);

    if (uris.length === 0) {
      return {
        ok: false,
        status: 404,
        message: 'No historical Parquet files found for the selected range.',
      };
    }

    const queryDailyBars = () =>
      withDuckDb(async (conn) => {
        const reader = await conn.runAndReadAll(
          `
          SELECT
            regexp_extract(filename, 'date(?:=|%3[Dd])([0-9]{4}-[0-9]{2}-[0-9]{2})', 1) AS trading_date,
            open,
            high,
            low,
            close,
            COALESCE(volume, 0)::BIGINT AS volume,
            COALESCE(transactions, 0)::BIGINT AS transactions
          FROM read_parquet(${sqlStringList(uris)}, filename=true)
          WHERE ticker = ${sqlString(cleanSym)}
            AND open IS NOT NULL
            AND high IS NOT NULL
            AND low IS NOT NULL
            AND close IS NOT NULL
            AND isfinite(open)
            AND isfinite(high)
            AND isfinite(low)
            AND isfinite(close)
          ORDER BY trading_date ASC
          `
        );
        return reader
          .getRowObjects()
          .map((r) => {
            const tradingDate = String(r.trading_date || '').trim();
            if (!isValidDateString(tradingDate)) return null;
            return {
              t: dateToUtcMidnightMs(tradingDate),
              tradingDate,
              o: toNum(r.open),
              h: toNum(r.high),
              l: toNum(r.low),
              c: toNum(r.close),
              v: toNum(r.volume, 0),
              n: toNum(r.transactions, 0),
            };
          })
          .filter(Boolean);
      }, { signal });

    let bars = [];
    let splitsApplied = false;
    let splitsDegraded = false;
    if (barSpec.dataset === 'day_aggs_v1' && barSpec.timespan === 'day') {
      bars = await queryDailyBars();
    } else if (barSpec.dataset === 'day_aggs_v1' && barSpec.timespan === 'week') {
      if (adjusted) {
        let dailyBars = await queryDailyBars();
        if (dailyBars.length > 0) {
          const splitsResult = await loadSplitsMap();
          splitsDegraded = splitsResult.degraded;
          dailyBars = applySplitsForSymbol(dailyBars, cleanSym, windowEndDate, splitsResult);
        }
        bars = aggregateDailyBarsToWeekly(dailyBars);
        splitsApplied = true;
      } else {
        bars = await withDuckDb(async (conn) => {
          const reader = await conn.runAndReadAll(
            `
            WITH daily AS (
              SELECT
                regexp_extract(filename, 'date(?:=|%3[Dd])([0-9]{4}-[0-9]{2}-[0-9]{2})', 1) AS trading_date,
                open,
                high,
                low,
                close,
                COALESCE(volume, 0)::BIGINT AS volume,
                COALESCE(transactions, 0)::BIGINT AS transactions
              FROM read_parquet(${sqlStringList(uris)}, filename=true)
              WHERE ticker = ${sqlString(cleanSym)}
                AND open IS NOT NULL
                AND high IS NOT NULL
                AND low IS NOT NULL
                AND close IS NOT NULL
                AND isfinite(open)
                AND isfinite(high)
                AND isfinite(low)
                AND isfinite(close)
            )
            SELECT
              CAST(date_trunc('week', CAST(trading_date AS DATE)) AS VARCHAR) AS week_start,
              MIN(trading_date) AS first_date,
              ARG_MIN(open, trading_date) AS open,
              MAX(high) AS high,
              MIN(low) AS low,
              ARG_MAX(close, trading_date) AS close,
              SUM(volume)::BIGINT AS volume,
              SUM(transactions)::BIGINT AS transactions
            FROM daily
            WHERE trading_date != ''
            GROUP BY week_start
            ORDER BY week_start ASC
            `
          );
          return reader
            .getRowObjects()
            .map((r) => {
              const tradingDate = formatIsoDate(r.week_start || r.first_date);
              if (!isValidDateString(tradingDate)) return null;
              return {
                t: dateToUtcMidnightMs(tradingDate),
                tradingDate,
                o: toNum(r.open),
                h: toNum(r.high),
                l: toNum(r.low),
                c: toNum(r.close),
                v: toNum(r.volume, 0),
                n: toNum(r.transactions, 0),
              };
            })
            .filter(Boolean);
        }, { signal });
      }
    } else {
      const bucketNs = BigInt(barSpec.bucketSec) * 1_000_000_000n;
      let rthFilterSql = '';
      if (!extendedHours) {
        const boundsClauses = targetDates
          .filter((d) => avail.minutes.has(d))
          .map((d) => {
            const { startNs, endNs } = getNyRthBoundsNs(d);
            return `(window_start >= ${startNs.toString()}::BIGINT AND window_start < ${endNs.toString()}::BIGINT)`;
          });
        rthFilterSql = boundsClauses.length > 0 ? `AND (${boundsClauses.join(' OR ')})` : 'AND FALSE';
      }
      bars = await withDuckDb(async (conn) => {
        const reader = await conn.runAndReadAll(
          `
          SELECT
            ((window_start // ${bucketNs.toString()}::BIGINT) * ${bucketNs.toString()}::BIGINT) AS bucket_ns,
            ARG_MIN(open, window_start) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            ARG_MAX(close, window_start) AS close,
            SUM(COALESCE(volume, 0))::BIGINT AS volume,
            SUM(COALESCE(transactions, 0))::BIGINT AS transactions
          FROM read_parquet(${sqlStringList(uris)})
          WHERE ticker = ${sqlString(cleanSym)}
            AND window_start IS NOT NULL
            AND open IS NOT NULL
            AND high IS NOT NULL
            AND low IS NOT NULL
            AND close IS NOT NULL
            AND isfinite(open)
            AND isfinite(high)
            AND isfinite(low)
            AND isfinite(close)
            ${rthFilterSql}
          GROUP BY bucket_ns
          ORDER BY bucket_ns ASC
          `
        );
        return reader
          .getRowObjects()
          .map((r) => {
            const ns = toBigIntOrNull(r.bucket_ns);
            if (ns === null) return null;
            const ms = nsToMs(ns);
            return {
              t: ms,
              tradingDate: getNyDateString(ms),
              o: toNum(r.open),
              h: toNum(r.high),
              l: toNum(r.low),
              c: toNum(r.close),
              v: toNum(r.volume, 0),
              n: toNum(r.transactions, 0),
            };
          })
          .filter(Boolean);
      }, { signal });
    }

    if (adjusted && !splitsApplied && bars.length > 0) {
      const splitsResult = await loadSplitsMap();
      splitsDegraded = splitsResult.degraded;
      bars = applySplitsForSymbol(bars, cleanSym, windowEndDate, splitsResult);
    }

    const summary = computePeriodSummary(bars);
    const payload = {
      ok: true,
      mode: 'historical',
      symbol: cleanSym,
      preset: cleanPreset,
      barSize: barSpec.barSize,
      multiplier: barSpec.multiplier,
      timespan: barSpec.timespan,
      bucketSec: barSpec.bucketSec,
      adjusted: Boolean(adjusted),
      extendedHours: Boolean(extendedHours),
      extendedFallback: false,
      fallbackToDaily,
      fromDate: bars.length > 0 ? bars[0].tradingDate : windowStartDate,
      toDate: bars.length > 0 ? bars[bars.length - 1].tradingDate : windowEndDate,
      tradingDays: summary.tradingDays,
      periodHigh: summary.periodHigh,
      periodLow: summary.periodLow,
      totalVolume: summary.totalVolume,
      bars,
    };

    if (!(adjusted && splitsDegraded)) {
      cacheSet(cacheKey, payload);
    }
    return payload;
  }

  return {
    storageUri: rawUri,
    refdataUri: rawRefUri,
    getAvailability,
    getBars,
    close: () => lakeClient.close(),
  };
}
