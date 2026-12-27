import fs from 'node:fs';
import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { GoogleAuth } from 'google-auth-library';
import {
  BAR_SIZES,
  computePeriodSummary,
  DEFAULT_PRESET,
  getMaxTradingDaysForBarSize,
  getNyDateString,
  isNyRthBar,
  isValidBarSize,
  isValidDateString,
  isValidPreset,
  resolveBarSpec,
} from './barScaling.js';

export const DEFAULT_LAKE_URI = './data';
export const DEFAULT_HISTORICAL_STORAGE_URI = `${DEFAULT_LAKE_URI}/massive`;
export const DEFAULT_REFDATA_STORAGE_URI = `${DEFAULT_LAKE_URI}/refdata`;

const DAY_AGGS_DATASET = 'us_stocks_sip/day_aggs_v1';
const MINUTE_AGGS_DATASET = 'us_stocks_sip/minute_aggs_v1';
const SPLITS_REL_PATH = 'silver/splits.parquet';
const SYMBOL_RE = /^[A-Z0-9.:/_-]{1,20}$/;
const DATE_PATH_RE = /\/date=(\d{4}-\d{2}-\d{2})\/[^/]+\.parquet$/i;

const AVAILABILITY_CACHE_MS = 5 * 60 * 1000;
const SPLITS_CACHE_MS = 15 * 60 * 1000;
const QUERY_CACHE_TTL_MS = 10 * 60 * 1000;
const QUERY_CACHE_MAX_SIZE = 128;
const TOKEN_REFRESH_BUFFER_MS = 60 * 1000;
const TOKEN_FALLBACK_TTL_MS = 30 * 60 * 1000;

const TRADING_DAY_SLICE = {
  today: 1,
  '1td': 1,
  '5td': 5,
  '20td': 20,
  '60td': 60,
  '1y': 252,
};

function sqlString(value) {
  return `'${String(value).replace(/'/g, "''")}'`;
}

function sqlStringList(values) {
  return `[${values.map((v) => sqlString(v)).join(', ')}]`;
}

function encodeObjectPath(objPath) {
  return objPath
    .split('/')
    .map((seg) => encodeURIComponent(seg))
    .join('/');
}

function parseGsUri(uri) {
  const m = /^gs:\/\/([^/]+)\/?(.*)$/.exec(uri);
  if (!m) return null;
  return {
    bucket: m[1],
    prefix: m[2].replace(/^\/+|\/+$/g, ''),
  };
}

function toBigIntOrNull(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return null;
    return BigInt(Math.trunc(value));
  }
  const s = String(value).trim();
  if (!s) return null;
  try {
    return BigInt(s);
  } catch {
    return null;
  }
}

function toNum(value, fallback = 0) {
  if (value === null || value === undefined) return fallback;
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function nsToMs(ns) {
  return Number(ns / 1_000_000n);
}

function dateToUtcMidnightMs(dateStr) {
  const [y, m, d] = dateStr.split('-').map(Number);
  return Date.UTC(y, m - 1, d);
}

function scanLocalParquetDates(datasetDir) {
  /** @type {Map<string, string>} */
  const map = new Map();
  if (!fs.existsSync(datasetDir)) return map;

  const walk = (dir) => {
    let entries;
    try {
      entries = fs.readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      const fullPath = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        walk(fullPath);
      } else if (entry.isFile() && entry.name.endsWith('.parquet')) {
        const normalized = fullPath.split(path.sep).join('/');
        const match = DATE_PATH_RE.exec(normalized);
        if (match) {
          map.set(match[1], fullPath);
        }
      }
    }
  };

  walk(datasetDir);
  return map;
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
function resolveLakeDomainUri(domain, explicitOverride, fallbackUri) {
  const override = String(explicitOverride ?? '').trim();
  if (override) return override.replace(/\/+$/, '');
  const lakeRoot = String(process.env.FORUP_STORAGE_URI ?? '').trim().replace(/\/+$/, '');
  if (lakeRoot) {
    for (const suffix of ['/massive', '/refdata', '/derived']) {
      if (lakeRoot.endsWith(suffix)) {
        const suggested = lakeRoot.slice(0, -suffix.length) || './data';
        throw new Error(
          `FORUP_STORAGE_URI must point to the lake root (e.g. '${suggested}'), not '${lakeRoot}'.`
        );
      }
    }
    return `${lakeRoot}/${domain}`;
  }
  return fallbackUri;
}

export function createHistoricalStore(options = {}) {
  const rawUri = String(
    options.storageUri ??
      resolveLakeDomainUri(
        'massive',
        process.env.FORUP_HISTORICAL_STORAGE_URI,
        DEFAULT_HISTORICAL_STORAGE_URI
      )
  ).trim();

  const rawRefUri = String(
    options.refdataUri ??
      resolveLakeDomainUri(
        'refdata',
        process.env.FORUP_REFDATA_STORAGE_URI ?? process.env.FORUP_REFDATA_URI,
        DEFAULT_REFDATA_STORAGE_URI
      )
  ).trim();

  const gsInfo = parseGsUri(rawUri);
  const refGsInfo = parseGsUri(rawRefUri);
  const isGcs = Boolean(gsInfo);
  const isRemoteHttp = Boolean(options.httpBaseUrl) || isGcs;
  const localRoot = isGcs ? '' : path.resolve(rawUri);
  const localRefRoot = refGsInfo ? '' : path.resolve(rawRefUri);
  const memoryLimit = options.memoryLimit || '384MB';
  const threads = Number.isInteger(options.threads) && options.threads > 0 ? options.threads : 6;
  const availabilityCacheMs =
    typeof options.availabilityCacheMs === 'number'
      ? options.availabilityCacheMs
      : AVAILABILITY_CACHE_MS;

  /** @type {GoogleAuth | null} */
  let auth = null;
  let cachedToken = '';
  let cachedTokenExpiryMs = 0;

  /** @type {Promise<DuckDBInstance> | null} */
  let instancePromise = null;
  let httpfsReady = false;
  let activeSecretToken = '';
  let activeSecretScope = '';

  /** @type {Promise<void>} */
  let queryChain = Promise.resolve();

  /** @type {{ expiresAtMs: number; days: Map<string, string>; minutes: Map<string, string>; dayDates: string[]; minuteDates: string[] } | null} */
  let availabilityCache = null;

  /** @type {{ expiresAtMs: number; byTicker: Map<string, Array<{ executionDate: string; priceFactor: number; volumeFactor: number }>> } | null} */
  let splitsCache = null;

  /** @type {Map<string, { expiresAtMs: number; payload: Record<string, unknown> }>} */
  const queryCache = new Map();

  function getAuthToken() {
    if (options.getBearerToken) {
      return (async () => {
        if (cachedToken && Date.now() + TOKEN_REFRESH_BUFFER_MS < cachedTokenExpiryMs) {
          return cachedToken;
        }
        const res = await options.getBearerToken();
        cachedToken = String(res?.token || '').trim();
        cachedTokenExpiryMs =
          typeof res?.expiryMs === 'number' && Number.isFinite(res.expiryMs)
            ? res.expiryMs
            : Date.now() + TOKEN_FALLBACK_TTL_MS;
        return cachedToken;
      })();
    }

    return (async () => {
      if (cachedToken && Date.now() + TOKEN_REFRESH_BUFFER_MS < cachedTokenExpiryMs) {
        return cachedToken;
      }
      if (!auth) {
        auth = new GoogleAuth({
          scopes: ['https://www.googleapis.com/auth/devstorage.read_only'],
        });
      }
      const client = await auth.getClient();
      const tokenRes = await client.getAccessToken();
      const token =
        typeof tokenRes === 'string' ? tokenRes : tokenRes?.token ? String(tokenRes.token) : '';
      if (!token) {
        throw new Error('Failed to acquire Google Cloud access token for historical storage');
      }
      cachedToken = token;
      const credExpiry = client.credentials?.expiry_date;
      cachedTokenExpiryMs =
        typeof credExpiry === 'number' && Number.isFinite(credExpiry)
          ? credExpiry
          : Date.now() + TOKEN_FALLBACK_TTL_MS;
      return cachedToken;
    })();
  }

  function getHttpScope() {
    if (options.httpBaseUrl) {
      return options.httpBaseUrl.replace(/\/+$/, '');
    }
    return 'https://storage.googleapis.com';
  }

  function formatObjectUri(bucketInfo, rawPath, localBase) {
    if (options.httpBaseUrl) {
      const base = options.httpBaseUrl.replace(/\/+$/, '');
      const rel = path.isAbsolute(rawPath) ? path.relative(localBase, rawPath) : rawPath;
      return `${base}/${encodeObjectPath(rel.split(path.sep).join('/'))}`;
    }
    if (bucketInfo) {
      return `https://storage.googleapis.com/${bucketInfo.bucket}/${encodeObjectPath(rawPath)}`;
    }
    return rawPath;
  }

  function resolveSplitsUri() {
    if (options.splitsHttpPath) {
      return formatObjectUri(null, options.splitsHttpPath, localRefRoot);
    }
    if (refGsInfo) {
      const objPath = refGsInfo.prefix
        ? `${refGsInfo.prefix}/${SPLITS_REL_PATH}`
        : SPLITS_REL_PATH;
      return `https://storage.googleapis.com/${refGsInfo.bucket}/${encodeObjectPath(objPath)}`;
    }
    const localPath = path.join(localRefRoot, SPLITS_REL_PATH);
    return fs.existsSync(localPath) ? localPath : null;
  }

  async function listGcsDatasetObjects(dataset) {
    /** @type {Map<string, string>} */
    const map = new Map();
    if (!gsInfo) return map;
    const token = await getAuthToken();
    const prefix = gsInfo.prefix
      ? `${gsInfo.prefix}/silver/${dataset}/`
      : `silver/${dataset}/`;

    let pageToken = '';
    do {
      const qs = new URLSearchParams({
        prefix,
        fields: 'items(name,size),nextPageToken',
        pageSize: '1000',
      });
      if (pageToken) qs.set('pageToken', pageToken);
      const url = `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(
        gsInfo.bucket
      )}/o?${qs.toString()}`;
      const resp = await fetch(url, {
        headers: { Authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(15_000),
      });
      if (!resp.ok) {
        const body = await resp.text().catch(() => '');
        throw new Error(
          `GCS list failed for ${dataset} (HTTP ${resp.status}): ${body.slice(0, 200)}`
        );
      }
      const data = await resp.json();
      const items = Array.isArray(data?.items) ? data.items : [];
      for (const item of items) {
        const name = typeof item?.name === 'string' ? item.name : '';
        if (!name.endsWith('.parquet')) continue;
        const match = DATE_PATH_RE.exec(name);
        if (match) {
          map.set(match[1], name);
        }
      }
      pageToken = typeof data?.nextPageToken === 'string' ? data.nextPageToken : '';
    } while (pageToken);

    return map;
  }

  async function getAvailabilityMaps(forceRefresh = false) {
    const now = Date.now();
    if (!forceRefresh && availabilityCache && now < availabilityCache.expiresAtMs) {
      return availabilityCache;
    }

    let days;
    let minutes;
    if (isGcs) {
      [days, minutes] = await Promise.all([
        listGcsDatasetObjects(DAY_AGGS_DATASET),
        listGcsDatasetObjects(MINUTE_AGGS_DATASET),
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

  async function ensureDuckDb() {
    if (!instancePromise) {
      instancePromise = DuckDBInstance.create(':memory:');
    }
    return instancePromise;
  }

  async function withDuckDb(fn) {
    const prev = queryChain;
    let release;
    queryChain = new Promise((resolve) => {
      release = resolve;
    });
    await prev;

    const instance = await ensureDuckDb();
    const conn = await instance.connect();
    try {
      await conn.run(`SET home_directory = '/tmp';`);
      await conn.run(`SET extension_directory = '/tmp/duckdb_ext';`);
      await conn.run(`SET memory_limit = ${sqlString(memoryLimit)};`);
      await conn.run(`SET threads = ${threads};`);

      if (isRemoteHttp) {
        if (!httpfsReady) {
          await conn.run('LOAD httpfs;').catch(async () => {
            await conn.run('INSTALL httpfs;');
            await conn.run('LOAD httpfs;');
          });
          httpfsReady = true;
        }
        const scope = getHttpScope();
        const token = await getAuthToken();
        if (token !== activeSecretToken || scope !== activeSecretScope) {
          const headersSql = token
            ? `EXTRA_HTTP_HEADERS MAP {'Authorization': ${sqlString(`Bearer ${token}`)}}, `
            : '';
          await conn.run(
            `CREATE OR REPLACE SECRET gcs_http (TYPE HTTP, ${headersSql}SCOPE ${sqlString(scope)});`
          );
          activeSecretToken = token;
          activeSecretScope = scope;
        }
      }

      return await fn(conn);
    } finally {
      conn.closeSync();
      release();
    }
  }

  async function loadSplitsMap() {
    const now = Date.now();
    if (splitsCache && now < splitsCache.expiresAtMs) {
      return splitsCache.byTicker;
    }

    const splitsUri = resolveSplitsUri();
    /** @type {Map<string, Array<{ executionDate: string; priceFactor: number; volumeFactor: number }>>} */
    const byTicker = new Map();

    if (!splitsUri) {
      splitsCache = { expiresAtMs: now + SPLITS_CACHE_MS, byTicker };
      return byTicker;
    }

    try {
      await withDuckDb(async (conn) => {
        const reader = await conn.runAndReadAll(
          `
          SELECT
            UPPER(ticker) AS ticker,
            CAST(execution_date AS VARCHAR) AS execution_date,
            price_factor,
            volume_factor
          FROM read_parquet(${sqlString(splitsUri)})
          WHERE ticker IS NOT NULL
            AND execution_date IS NOT NULL
            AND price_factor > 0
            AND volume_factor > 0
          ORDER BY execution_date ASC
          `
        );
        for (const row of reader.getRowObjects()) {
          const ticker = String(row.ticker || '').trim().toUpperCase();
          const executionDate = formatIsoDate(row.execution_date);
          const priceFactor = toNum(row.price_factor, 0);
          const volumeFactor = toNum(row.volume_factor, 0);
          if (!ticker || !isValidDateString(executionDate) || priceFactor <= 0 || volumeFactor <= 0) {
            continue;
          }
          let list = byTicker.get(ticker);
          if (!list) {
            list = [];
            byTicker.set(ticker, list);
          }
          list.push({ executionDate, priceFactor, volumeFactor });
        }
      });
    } catch {
      // Splits enrichment is optional; degrade gracefully if file is missing or unreadable
      splitsCache = { expiresAtMs: now + 60_000, byTicker };
      return byTicker;
    }

    splitsCache = { expiresAtMs: now + SPLITS_CACHE_MS, byTicker };
    return byTicker;
  }

  function applySplitAdjustments(bars, splitsForTicker, windowEndDate) {
    if (!splitsForTicker || splitsForTicker.length === 0 || bars.length === 0) return bars;
    const relevant = splitsForTicker.filter((s) => s.executionDate <= windowEndDate);
    if (relevant.length === 0) return bars;

    return bars.map((bar) => {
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
    });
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
  }) {
    const cleanSym = String(symbol || '').trim().toUpperCase();
    if (!SYMBOL_RE.test(cleanSym)) {
      return { ok: false, status: 400, message: 'Enter a valid ticker symbol (1–20 characters).' };
    }

    const cleanPreset = isValidPreset(preset) ? preset : DEFAULT_PRESET;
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
      const anchorCap = isValidDateString(cleanAsOf) ? cleanAsOf : avail.dayDates[avail.dayDates.length - 1];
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

    const cacheKey = `${cleanSym}|${cleanPreset}|${windowStartDate}|${windowEndDate}|${barSpec.barSize}|${adjusted ? 1 : 0}|${extendedHours ? 1 : 0}`;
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

    let bars = [];
    if (barSpec.dataset === 'day_aggs_v1' && barSpec.timespan === 'day') {
      bars = await withDuckDb(async (conn) => {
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
      });
    } else if (barSpec.dataset === 'day_aggs_v1' && barSpec.timespan === 'week') {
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
            const tradingDate = formatIsoDate(r.first_date || r.week_start);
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
      });
    } else {
      const bucketNs = BigInt(barSpec.bucketSec) * 1_000_000_000n;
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
      });

      if (!extendedHours && bars.length > 0) {
        const rthBars = bars.filter((b) => isNyRthBar(b.t, barSpec.bucketSec));
        bars = rthBars;
      }
    }

    if (adjusted && bars.length > 0) {
      const splitsByTicker = await loadSplitsMap();
      const tickerSplits = splitsByTicker.get(cleanSym);
      if (tickerSplits) {
        bars = applySplitAdjustments(bars, tickerSplits, windowEndDate);
      }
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

    cacheSet(cacheKey, payload);
    return payload;
  }

  return {
    storageUri: rawUri,
    refdataUri: rawRefUri,
    getAvailability,
    getBars,
  };
}
