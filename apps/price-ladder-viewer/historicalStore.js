import fs from 'node:fs';
import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { GoogleAuth } from 'google-auth-library';

export const DEFAULT_HISTORICAL_STORAGE_URI = 'gs://blankbits-forup-market-data/massive';
const QUOTES_DATASET = 'us_stocks_sip/quotes_v1';
const TRADES_DATASET = 'us_stocks_sip/trades_v1';
const SYMBOL_RE = /^[A-Z0-9._:/-]{1,20}$/;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const NS_PER_MS = 1_000_000n;
const MAX_CHUNK_EVENTS = 12_000;
const BOOTSTRAP_TRADES_LIMIT = 100;
const AVAILABILITY_CACHE_MS = 5 * 60 * 1000;
const TOKEN_REFRESH_BUFFER_MS = 60 * 1000;
const TOKEN_FALLBACK_TTL_MS = 30 * 60 * 1000;
const MAX_BOUNDS_CACHE_SIZE = 256;

const DATE_PATH_RE = /\/date=(\d{4}-\d{2}-\d{2})\/[^/]+\.parquet$/i;

function sqlString(value) {
  return `'${String(value).replace(/'/g, "''")}'`;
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
  return Number(ns / NS_PER_MS);
}

function parseYearMonthDay(dateStr) {
  const [year, month] = dateStr.split('-');
  return { year, month };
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

/**
 * Provider-backed historical market data store reading `massive-ingest` Silver Parquet V2
 * (`us_stocks_sip/quotes_v1` 1s NBBO + `us_stocks_sip/trades_v1`) from either GCS via
 * DuckDB `httpfs` Range requests or a local filesystem directory.
 *
 * @param {{
 *   storageUri?: string;
 *   httpBaseUrl?: string;
 *   getBearerToken?: () => Promise<{ token: string; expiryMs?: number }>;
 *   memoryLimit?: string;
 *   threads?: number;
 *   availabilityCacheMs?: number;
 * }} [options]
 */
export function createHistoricalStore(options = {}) {
  const rawUri = String(
    options.storageUri ??
      process.env.FORUP_HISTORICAL_STORAGE_URI ??
      process.env.FORUP_STORAGE_URI ??
      DEFAULT_HISTORICAL_STORAGE_URI
  ).trim();

  const gsInfo = parseGsUri(rawUri);
  const isGcs = Boolean(gsInfo);
  const isRemoteHttp = Boolean(options.httpBaseUrl) || isGcs;
  const localRoot = isGcs ? '' : path.resolve(rawUri);
  const memoryLimit = options.memoryLimit || '256MB';
  const threads = Number.isInteger(options.threads) && options.threads > 0 ? options.threads : 2;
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

  /** @type {{ expiresAtMs: number; quotes: Map<string, string>; trades: Map<string, string>; dates: string[] } | null} */
  let availabilityCache = null;

  /** @type {Map<string, { quoteCount: number; tradeCount: number; quoteMinNs: bigint | null; quoteMaxNs: bigint | null; tradeMinNs: bigint | null; tradeMaxNs: bigint | null }>} */
  const boundsCache = new Map();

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

  function formatStorageUri(dataset, dateStr, objOrLocalPath) {
    if (options.httpBaseUrl) {
      const base = options.httpBaseUrl.replace(/\/+$/, '');
      const rel = objOrLocalPath.replace(/^\/+/, '');
      return `${base}/${encodeObjectPath(rel)}`;
    }
    if (gsInfo) {
      return `https://storage.googleapis.com/${gsInfo.bucket}/${encodeObjectPath(objOrLocalPath)}`;
    }
    if (objOrLocalPath) return objOrLocalPath;
    const { year, month } = parseYearMonthDay(dateStr);
    return path.join(
      localRoot,
      'silver',
      dataset,
      `year=${year}`,
      `month=${month}`,
      `date=${dateStr}`,
      'data.parquet'
    );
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

    let quotes;
    let trades;
    if (isGcs) {
      [quotes, trades] = await Promise.all([
        listGcsDatasetObjects(QUOTES_DATASET),
        listGcsDatasetObjects(TRADES_DATASET),
      ]);
    } else {
      quotes = scanLocalParquetDates(path.join(localRoot, 'silver', QUOTES_DATASET));
      trades = scanLocalParquetDates(path.join(localRoot, 'silver', TRADES_DATASET));
    }

    const dates = [];
    for (const d of quotes.keys()) {
      if (trades.has(d)) dates.push(d);
    }
    dates.sort();

    availabilityCache = {
      expiresAtMs: now + availabilityCacheMs,
      quotes,
      trades,
      dates,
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

  function resolveParquetRef(avail, dataset, dateStr) {
    const map = dataset === QUOTES_DATASET ? avail.quotes : avail.trades;
    const raw = map.get(dateStr);
    if (!raw) return null;
    if (options.httpBaseUrl) {
      const rel = path.isAbsolute(raw) ? path.relative(localRoot, raw) : raw;
      return formatStorageUri(dataset, dateStr, rel.split(path.sep).join('/'));
    }
    return formatStorageUri(dataset, dateStr, raw);
  }

  function cacheBounds(key, val) {
    if (boundsCache.has(key)) {
      boundsCache.delete(key);
    } else if (boundsCache.size >= MAX_BOUNDS_CACHE_SIZE) {
      const oldestKey = boundsCache.keys().next().value;
      if (oldestKey !== undefined) boundsCache.delete(oldestKey);
    }
    boundsCache.set(key, val);
  }

  async function querySymbolBounds(avail, symbol, dateStr) {
    const key = `${dateStr}:${symbol}`;
    const cached = boundsCache.get(key);
    if (cached) {
      cacheBounds(key, cached);
      return cached;
    }

    const quotesUri = resolveParquetRef(avail, QUOTES_DATASET, dateStr);
    const tradesUri = resolveParquetRef(avail, TRADES_DATASET, dateStr);
    if (!quotesUri || !tradesUri) {
      return {
        quoteCount: 0,
        tradeCount: 0,
        quoteMinNs: null,
        quoteMaxNs: null,
        tradeMinNs: null,
        tradeMaxNs: null,
      };
    }

    const bounds = await withDuckDb(async (conn) => {
      const qReader = await conn.runAndReadAll(
        `
        SELECT
          COUNT(*)::BIGINT AS cnt,
          MIN(bucket_end_ts) AS min_ts,
          MAX(bucket_end_ts) AS max_ts
        FROM read_parquet(${sqlString(quotesUri)})
        WHERE ticker = ${sqlString(symbol)}
          AND bucket_end_ts IS NOT NULL
          AND bid_price > 0
          AND ask_price > 0
          AND bid_size > 0
          AND ask_size > 0
        `
      );
      const qRow = qReader.getRowObjects()[0] || {};

      const tReader = await conn.runAndReadAll(
        `
        SELECT
          COUNT(*)::BIGINT AS cnt,
          MIN(sip_timestamp) AS min_ts,
          MAX(sip_timestamp) AS max_ts
        FROM read_parquet(${sqlString(tradesUri)})
        WHERE ticker = ${sqlString(symbol)}
          AND sip_timestamp IS NOT NULL
          AND price > 0
          AND size > 0
          AND (correction IS NULL OR correction = 0)
        `
      );
      const tRow = tReader.getRowObjects()[0] || {};

      return {
        quoteCount: toNum(qRow.cnt, 0),
        tradeCount: toNum(tRow.cnt, 0),
        quoteMinNs: toBigIntOrNull(qRow.min_ts),
        quoteMaxNs: toBigIntOrNull(qRow.max_ts),
        tradeMinNs: toBigIntOrNull(tRow.min_ts),
        tradeMaxNs: toBigIntOrNull(tRow.max_ts),
      };
    });

    cacheBounds(key, bounds);
    return bounds;
  }

  async function fetchMergedChunkInternal(conn, quotesUri, tradesUri, fromNs, windowSec, maxNs) {
    const safeWindowSec = Math.max(5, Math.min(300, Math.round(windowSec || 60)));
    const windowEndNs = fromNs + BigInt(safeWindowSec) * 1_000_000_000n;
    const limitPlusOne = MAX_CHUNK_EVENTS + 1;

    const qReader = await conn.runAndReadAll(
      `
      SELECT
        bucket_end_ts AS ts_ns,
        bid_price,
        bid_size,
        ask_price,
        ask_size,
        COALESCE(bid_exchange, 0) AS bid_exchange,
        COALESCE(ask_exchange, 0) AS ask_exchange
      FROM read_parquet(${sqlString(quotesUri)})
      WHERE ticker = ${sqlString(thisSymbolHolder.symbol)}
        AND bucket_end_ts >= ${fromNs.toString()}::BIGINT
        AND bucket_end_ts < ${windowEndNs.toString()}::BIGINT
        AND bid_price > 0
        AND ask_price > 0
        AND bid_size > 0
        AND ask_size > 0
      ORDER BY bucket_end_ts ASC
      LIMIT ${limitPlusOne}
      `
    );

    const tReader = await conn.runAndReadAll(
      `
      SELECT
        sip_timestamp AS ts_ns,
        COALESCE(sequence_number, 0) AS seq,
        price,
        size,
        COALESCE(exchange, 0) AS exchange
      FROM read_parquet(${sqlString(tradesUri)})
      WHERE ticker = ${sqlString(thisSymbolHolder.symbol)}
        AND sip_timestamp >= ${fromNs.toString()}::BIGINT
        AND sip_timestamp < ${windowEndNs.toString()}::BIGINT
        AND price > 0
        AND size > 0
        AND (correction IS NULL OR correction = 0)
      ORDER BY sip_timestamp ASC, sequence_number ASC
      LIMIT ${limitPlusOne}
      `
    );

    const qRows = qReader.getRowObjects();
    const tRows = tReader.getRowObjects();

    /** @type {Array<{ ns: bigint; ev: Record<string, number | string> }>} */
    const merged = [];
    let qi = 0;
    let ti = 0;

    while (qi < qRows.length || ti < tRows.length) {
      let pickQuote;
      if (qi >= qRows.length) {
        pickQuote = false;
      } else if (ti >= tRows.length) {
        pickQuote = true;
      } else {
        const qNs = toBigIntOrNull(qRows[qi].ts_ns) ?? 0n;
        const tNs = toBigIntOrNull(tRows[ti].ts_ns) ?? 0n;
        // Quotes before trades on identical nanosecond so Lee-Ready uses the latest NBBO
        pickQuote = qNs <= tNs;
      }

      if (pickQuote) {
        const r = qRows[qi++];
        const ns = toBigIntOrNull(r.ts_ns);
        if (ns === null) continue;
        merged.push({
          ns,
          ev: {
            k: 'q',
            t: nsToMs(ns),
            bp: toNum(r.bid_price),
            bs: toNum(r.bid_size),
            ap: toNum(r.ask_price),
            as: toNum(r.ask_size),
            bx: toNum(r.bid_exchange),
            ax: toNum(r.ask_exchange),
          },
        });
      } else {
        const r = tRows[ti++];
        const ns = toBigIntOrNull(r.ts_ns);
        if (ns === null) continue;
        merged.push({
          ns,
          ev: {
            k: 't',
            t: nsToMs(ns),
            p: toNum(r.price),
            s: toNum(r.size),
            x: toNum(r.exchange),
          },
        });
      }
    }

    let truncated = false;
    let emitCount = merged.length;
    if (
      merged.length > MAX_CHUNK_EVENTS ||
      qRows.length === limitPlusOne ||
      tRows.length === limitPlusOne
    ) {
      truncated = merged.length > MAX_CHUNK_EVENTS;
      if (truncated) {
        // Avoid splitting events that share the exact same nanosecond cutoff
        let cut = MAX_CHUNK_EVENTS;
        const boundaryNs = merged[cut].ns;
        while (cut > 0 && merged[cut - 1].ns === boundaryNs) {
          cut--;
        }
        if (cut > 0) {
          emitCount = cut;
        } else {
          // Every single event up to MAX_CHUNK_EVENTS shares one nanosecond; emit the cap and step past it
          emitCount = MAX_CHUNK_EVENTS;
        }
      }
    }

    const events = new Array(emitCount);
    for (let i = 0; i < emitCount; i++) {
      events[i] = merged[i].ev;
    }

    let nextFromNs = null;
    if (truncated && emitCount > 0) {
      const lastNs = merged[emitCount - 1].ns;
      const candidate =
        emitCount < merged.length && merged[emitCount].ns === lastNs
          ? lastNs + 1n
          : emitCount < merged.length
          ? merged[emitCount].ns
          : lastNs + 1n;
      nextFromNs = candidate <= maxNs ? candidate.toString() : null;
    } else if (windowEndNs <= maxNs) {
      nextFromNs = windowEndNs.toString();
    }

    return {
      fromNs: fromNs.toString(),
      nextFromNs,
      hasMore: nextFromNs !== null,
      events,
    };
  }

  // Internal symbol slot set right before calling fetchMergedChunkInternal inside serialized withDuckDb
  const thisSymbolHolder = { symbol: '' };

  async function queryChunkWithSymbol(conn, symbol, quotesUri, tradesUri, fromNs, windowSec, maxNs) {
    thisSymbolHolder.symbol = symbol;
    return fetchMergedChunkInternal(conn, quotesUri, tradesUri, fromNs, windowSec, maxNs);
  }

  function computeMinMaxMs(bounds) {
    const mins = [];
    const maxs = [];
    if (bounds.quoteMinNs !== null) mins.push(bounds.quoteMinNs);
    if (bounds.tradeMinNs !== null) mins.push(bounds.tradeMinNs);
    if (bounds.quoteMaxNs !== null) maxs.push(bounds.quoteMaxNs);
    if (bounds.tradeMaxNs !== null) maxs.push(bounds.tradeMaxNs);
    if (mins.length === 0 || maxs.length === 0) return null;
    let minNs = mins[0];
    for (const v of mins) if (v < minNs) minNs = v;
    let maxNs = maxs[0];
    for (const v of maxs) if (v > maxNs) maxNs = v;
    return {
      minNs,
      maxNs,
      minTimestampMs: nsToMs(minNs),
      maxTimestampMs: nsToMs(maxNs),
    };
  }

  async function getAvailability(forceRefresh = false) {
    const avail = await getAvailabilityMaps(forceRefresh);
    return {
      ok: true,
      dates: avail.dates,
      minDate: avail.dates.length > 0 ? avail.dates[0] : null,
      maxDate: avail.dates.length > 0 ? avail.dates[avail.dates.length - 1] : null,
      assetClasses: ['stocks'],
      storageConfigured: true,
    };
  }

  async function validate({ symbol, date, startTimeMs, assetClass = 'stocks' }) {
    const cleanClass = String(assetClass || 'stocks').trim().toLowerCase();
    if (cleanClass !== 'stocks') {
      return {
        ok: true,
        valid: false,
        reason: 'unsupported_asset_class',
        message: 'Historical playback currently supports US Equities (Eq) only.',
      };
    }

    const cleanSym = String(symbol || '').trim().toUpperCase();
    if (!SYMBOL_RE.test(cleanSym)) {
      return {
        ok: true,
        valid: false,
        reason: 'invalid_symbol',
        message: 'Enter a valid symbol.',
      };
    }

    const cleanDate = String(date || '').trim();
    const avail = await getAvailabilityMaps(false);
    const minDate = avail.dates.length > 0 ? avail.dates[0] : null;
    const maxDate = avail.dates.length > 0 ? avail.dates[avail.dates.length - 1] : null;

    if (!DATE_RE.test(cleanDate) || !avail.quotes.has(cleanDate) || !avail.trades.has(cleanDate)) {
      return {
        ok: true,
        valid: false,
        reason: 'date_unavailable',
        minDate,
        maxDate,
        message:
          minDate && maxDate
            ? `No historical data for ${cleanDate || 'selected date'} (available: ${minDate} – ${maxDate}).`
            : 'No historical trading dates are available in storage.',
      };
    }

    const parsedStartMs = Number(startTimeMs);
    if (!Number.isFinite(parsedStartMs) || parsedStartMs <= 0) {
      return {
        ok: true,
        valid: false,
        reason: 'invalid_time',
        message: 'Enter a valid start date and time.',
      };
    }

    const bounds = await querySymbolBounds(avail, cleanSym, cleanDate);
    if (bounds.quoteCount === 0 && bounds.tradeCount === 0) {
      return {
        ok: true,
        valid: false,
        reason: 'symbol_not_found',
        symbol: cleanSym,
        date: cleanDate,
        quoteCount: 0,
        tradeCount: 0,
        message: `No historical data for ${cleanSym} on ${cleanDate}.`,
      };
    }

    if (bounds.quoteCount === 0 || bounds.tradeCount === 0) {
      return {
        ok: true,
        valid: false,
        reason: 'incomplete_data',
        symbol: cleanSym,
        date: cleanDate,
        quoteCount: bounds.quoteCount,
        tradeCount: bounds.tradeCount,
        message: `Incomplete historical quotes/trades for ${cleanSym} on ${cleanDate}.`,
      };
    }

    const range = computeMinMaxMs(bounds);
    if (!range) {
      return {
        ok: true,
        valid: false,
        reason: 'symbol_not_found',
        symbol: cleanSym,
        date: cleanDate,
        quoteCount: bounds.quoteCount,
        tradeCount: bounds.tradeCount,
        message: `No historical data for ${cleanSym} on ${cleanDate}.`,
      };
    }

    if (parsedStartMs < range.minTimestampMs || parsedStartMs > range.maxTimestampMs) {
      return {
        ok: true,
        valid: false,
        reason: 'time_out_of_range',
        symbol: cleanSym,
        date: cleanDate,
        startTimeMs: parsedStartMs,
        minTimestampMs: range.minTimestampMs,
        maxTimestampMs: range.maxTimestampMs,
        quoteCount: bounds.quoteCount,
        tradeCount: bounds.tradeCount,
        message: `Selected start time is outside available historical data for ${cleanSym} on ${cleanDate}.`,
      };
    }

    return {
      ok: true,
      valid: true,
      symbol: cleanSym,
      date: cleanDate,
      startTimeMs: parsedStartMs,
      minTimestampMs: range.minTimestampMs,
      maxTimestampMs: range.maxTimestampMs,
      quoteCount: bounds.quoteCount,
      tradeCount: bounds.tradeCount,
    };
  }

  async function getSession({ symbol, date, startTimeMs, assetClass = 'stocks', windowSec = 60 }) {
    const validation = await validate({ symbol, date, startTimeMs, assetClass });
    if (!validation.valid) {
      return validation;
    }

    const avail = await getAvailabilityMaps(false);
    const cleanSym = validation.symbol;
    const cleanDate = validation.date;
    const quotesUri = resolveParquetRef(avail, QUOTES_DATASET, cleanDate);
    const tradesUri = resolveParquetRef(avail, TRADES_DATASET, cleanDate);
    const bounds = await querySymbolBounds(avail, cleanSym, cleanDate);
    const range = computeMinMaxMs(bounds);
    const startTsNs = BigInt(Math.trunc(validation.startTimeMs)) * NS_PER_MS;

    const { bootstrap, chunk } = await withDuckDb(async (conn) => {
      // Causal session aggregates strictly before startTsNs
      const sReader = await conn.runAndReadAll(
        `
        SELECT
          ARG_MIN(price, struct_pack(ts := sip_timestamp, seq := COALESCE(sequence_number, 0))) AS open_price,
          MAX(price) AS high_price,
          MIN(price) AS low_price,
          SUM(size)::BIGINT AS total_volume,
          SUM(price * size) / NULLIF(SUM(size), 0) AS vwap
        FROM read_parquet(${sqlString(tradesUri)})
        WHERE ticker = ${sqlString(cleanSym)}
          AND sip_timestamp < ${startTsNs.toString()}::BIGINT
          AND price > 0
          AND size > 0
          AND (correction IS NULL OR correction = 0)
        `
      );
      const sRow = sReader.getRowObjects()[0] || {};
      const totalVol = toNum(sRow.total_volume, 0);
      const session =
        totalVol > 0
          ? {
              open: toNum(sRow.open_price, 0),
              high: toNum(sRow.high_price, 0),
              low: toNum(sRow.low_price, 0),
              volume: totalVol,
              vwap: toNum(sRow.vwap, 0),
            }
          : null;

      // Latest 1s NBBO snapshot at or before startTsNs
      const qReader = await conn.runAndReadAll(
        `
        SELECT
          bucket_end_ts AS ts_ns,
          bid_price,
          bid_size,
          ask_price,
          ask_size,
          COALESCE(bid_exchange, 0) AS bid_exchange,
          COALESCE(ask_exchange, 0) AS ask_exchange
        FROM read_parquet(${sqlString(quotesUri)})
        WHERE ticker = ${sqlString(cleanSym)}
          AND bucket_end_ts <= ${startTsNs.toString()}::BIGINT
          AND bid_price > 0
          AND ask_price > 0
          AND bid_size > 0
          AND ask_size > 0
        ORDER BY bucket_end_ts DESC
        LIMIT 1
        `
      );
      const qRow = qReader.getRowObjects()[0];
      const quote = qRow
        ? {
            bidPrice: toNum(qRow.bid_price),
            bidSize: toNum(qRow.bid_size),
            askPrice: toNum(qRow.ask_price),
            askSize: toNum(qRow.ask_size),
            bidExchange: toNum(qRow.bid_exchange),
            askExchange: toNum(qRow.ask_exchange),
            timestampMs: nsToMs(toBigIntOrNull(qRow.ts_ns) ?? startTsNs),
          }
        : null;

      // Last 40 trades strictly before startTsNs (reversed into ascending chronological order)
      const tReader = await conn.runAndReadAll(
        `
        SELECT
          sip_timestamp AS ts_ns,
          price,
          size,
          COALESCE(exchange, 0) AS exchange
        FROM read_parquet(${sqlString(tradesUri)})
        WHERE ticker = ${sqlString(cleanSym)}
          AND sip_timestamp < ${startTsNs.toString()}::BIGINT
          AND price > 0
          AND size > 0
          AND (correction IS NULL OR correction = 0)
        ORDER BY sip_timestamp DESC, sequence_number DESC
        LIMIT ${BOOTSTRAP_TRADES_LIMIT}
        `
      );
      const trades = tReader
        .getRowObjects()
        .reverse()
        .map((r) => ({
          price: toNum(r.price),
          size: toNum(r.size),
          exchange: toNum(r.exchange),
          timestampMs: nsToMs(toBigIntOrNull(r.ts_ns) ?? startTsNs),
        }));

      const firstChunk = await queryChunkWithSymbol(
        conn,
        cleanSym,
        quotesUri,
        tradesUri,
        startTsNs,
        windowSec,
        range.maxNs
      );

      return {
        bootstrap: { sessionComplete: true, session, quote, trades },
        chunk: firstChunk,
      };
    });

    return {
      ok: true,
      valid: true,
      symbol: cleanSym,
      date: cleanDate,
      startTimeMs: validation.startTimeMs,
      minTimestampMs: validation.minTimestampMs,
      maxTimestampMs: validation.maxTimestampMs,
      quoteCount: validation.quoteCount,
      tradeCount: validation.tradeCount,
      bootstrap,
      chunk,
    };
  }

  async function getChunk({ symbol, date, fromNs, windowSec = 60 }) {
    const cleanSym = String(symbol || '').trim().toUpperCase();
    const cleanDate = String(date || '').trim();
    const parsedFromNs = toBigIntOrNull(fromNs);

    if (!SYMBOL_RE.test(cleanSym) || !DATE_RE.test(cleanDate) || parsedFromNs === null) {
      return { ok: false, status: 400, message: 'Invalid symbol, date, or fromNs cursor' };
    }

    const avail = await getAvailabilityMaps(false);
    const quotesUri = resolveParquetRef(avail, QUOTES_DATASET, cleanDate);
    const tradesUri = resolveParquetRef(avail, TRADES_DATASET, cleanDate);
    if (!quotesUri || !tradesUri) {
      return { ok: false, status: 404, message: `No historical data for ${cleanDate}` };
    }

    const bounds = await querySymbolBounds(avail, cleanSym, cleanDate);
    const range = computeMinMaxMs(bounds);
    if (!range || parsedFromNs > range.maxNs) {
      return {
        ok: true,
        fromNs: parsedFromNs.toString(),
        nextFromNs: null,
        hasMore: false,
        events: [],
      };
    }

    const chunk = await withDuckDb((conn) =>
      queryChunkWithSymbol(conn, cleanSym, quotesUri, tradesUri, parsedFromNs, windowSec, range.maxNs)
    );

    return { ok: true, ...chunk };
  }

  return {
    storageUri: rawUri,
    isGcs,
    isRemoteHttp,
    getAvailability,
    validate,
    getSession,
    getChunk,
  };
}
