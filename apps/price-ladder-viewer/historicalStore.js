import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';
import { GoogleAuth } from 'google-auth-library';
import {
  DEFAULT_LAKE_URI,
  NS_PER_MS,
  createDuckDbLakeClient,
  formatLakeObjectUri,
  nsToMs,
  parseGsUri,
  parseYearMonthDay,
  resolveEnvDuckDbOptions,
  resolveLakeDomainUri,
  scanLocalParquetDates,
  sqlString,
  toBigIntOrNull,
  toNum,
} from 'forup-node-lake';

export { DEFAULT_LAKE_URI };
export const DEFAULT_HISTORICAL_STORAGE_URI = `${DEFAULT_LAKE_URI}/massive`;
const QUOTES_DATASET = 'us_stocks_sip/quotes_v1';
const TRADES_DATASET = 'us_stocks_sip/trades_v1';
const SYMBOL_RE = /^[A-Z0-9._:/-]{1,20}$/;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const MAX_CHUNK_EVENTS = 12_000;
const BOOTSTRAP_TRADES_LIMIT = 100;
const AVAILABILITY_CACHE_MS = 5 * 60 * 1000;
const MAX_BOUNDS_CACHE_SIZE = 256;
// US equities SIP quotes report sizes in round lots (100 shares); trade prints are in exact shares.
const US_EQUITY_ROUND_LOT_SIZE = 100;
const BASE_EXCLUDED_TRADE_COND_LIST =
  "'15','16','38','42','43','44','46','48','49','50','51','54'";
const BASE_EXCLUDED_TRADE_FILTER_SQL = `
  AND (
    conditions IS NULL
    OR trim(CAST(conditions AS VARCHAR)) = ''
    OR NOT list_bool_or(
      list_transform(
        string_split(trim(CAST(conditions AS VARCHAR)), ','),
        lambda c: trim(c, ' []') IN (${BASE_EXCLUDED_TRADE_COND_LIST})
      )
    )
  )
`;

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
      resolveLakeDomainUri(
        'massive',
        process.env.FORUP_MASSIVE_URI || process.env.FORUP_HISTORICAL_STORAGE_URI,
        DEFAULT_HISTORICAL_STORAGE_URI
      )
  ).trim();

  const gsInfo = parseGsUri(rawUri);
  const isGcs = Boolean(gsInfo);
  const isRemoteHttp = Boolean(options.httpBaseUrl) || isGcs;
  const localRoot = isGcs ? '' : path.resolve(rawUri);
  const envDuckDb = resolveEnvDuckDbOptions('256MB', 2);
  const memoryLimit = options.memoryLimit || envDuckDb.memoryLimit;
  const threads =
    Number.isInteger(options.threads) && options.threads > 0 ? options.threads : envDuckDb.threads;
  const availabilityCacheMs =
    typeof options.availabilityCacheMs === 'number'
      ? options.availabilityCacheMs
      : AVAILABILITY_CACHE_MS;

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

  /** @type {{ expiresAtMs: number; quotes: Map<string, string>; trades: Map<string, string>; dates: string[] } | null} */
  let availabilityCache = null;

  /** @type {Map<string, { quoteCount: number; tradeCount: number; quoteMinNs: bigint | null; quoteMaxNs: bigint | null; tradeMinNs: bigint | null; tradeMaxNs: bigint | null }>} */
  const boundsCache = new Map();
  /** @type {Map<string, boolean>} */
  const quotesHasValidColCache = new Map();

  async function quotesHasIsValidNbbo(conn, quotesUri) {
    if (quotesHasValidColCache.has(quotesUri)) {
      return quotesHasValidColCache.get(quotesUri);
    }
    const descReader = await conn.runAndReadAll(
      `DESCRIBE SELECT * FROM read_parquet(${sqlString(quotesUri)}) LIMIT 0`
    );
    const hasCol = descReader
      .getRowObjects()
      .some((r) => String(r.column_name || '') === 'is_valid_nbbo');
    quotesHasValidColCache.set(quotesUri, hasCol);
    return hasCol;
  }

  function formatStorageUri(dataset, dateStr, objOrLocalPath) {
    if (options.httpBaseUrl || gsInfo || objOrLocalPath) {
      return formatLakeObjectUri(gsInfo, objOrLocalPath, localRoot, options.httpBaseUrl);
    }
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

  async function getAvailabilityMaps(forceRefresh = false) {
    const now = Date.now();
    if (!forceRefresh && availabilityCache && now < availabilityCache.expiresAtMs) {
      return availabilityCache;
    }
    boundsCache.clear();
    quotesHasValidColCache.clear();

    let quotes;
    let trades;
    if (isGcs) {
      [quotes, trades] = await Promise.all([
        listGcsDatasetObjects(gsInfo, QUOTES_DATASET),
        listGcsDatasetObjects(gsInfo, TRADES_DATASET),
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

  async function querySymbolBounds(avail, symbol, dateStr, signal) {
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
      const hasValidCol = await quotesHasIsValidNbbo(conn, quotesUri);
      const validPred = hasValidCol ? 'AND COALESCE(is_valid_nbbo, false)' : '';
      const qReader = await conn.runAndReadAll(
        `
        SELECT
          COUNT(*)::BIGINT AS cnt,
          MIN(bucket_end_ts) AS min_ts,
          MAX(bucket_end_ts) AS max_ts
        FROM read_parquet(${sqlString(quotesUri)})
        WHERE ticker = ${sqlString(symbol)}
          AND bucket_end_ts IS NOT NULL
          AND isfinite(bid_price)
          AND isfinite(ask_price)
          AND bid_price > 0
          AND ask_price > 0
          AND bid_price <= ask_price
          AND bid_size > 0
          AND ask_size > 0
          ${validPred}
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
          AND isfinite(price)
          AND price > 0
          AND size > 0
          AND (correction IS NULL OR correction IN (0, 1))
          ${BASE_EXCLUDED_TRADE_FILTER_SQL}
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
    }, { signal });

    cacheBounds(key, bounds);
    return bounds;
  }

  async function fetchMergedChunkInternal(conn, symbol, quotesUri, tradesUri, fromNs, windowSec, maxNs) {
    const safeWindowSec = Math.max(5, Math.min(300, Math.round(windowSec || 60)));
    const windowEndNs = fromNs + BigInt(safeWindowSec) * 1_000_000_000n;
    const limitPlusOne = MAX_CHUNK_EVENTS + 1;
    const hasValidCol = await quotesHasIsValidNbbo(conn, quotesUri);
    const validSelect = hasValidCol
      ? 'COALESCE(is_valid_nbbo, false) AS is_valid_nbbo'
      : 'true AS is_valid_nbbo';

    const qReader = await conn.runAndReadAll(
      `
      SELECT
        bucket_end_ts AS ts_ns,
        bid_price,
        bid_size,
        ask_price,
        ask_size,
        COALESCE(bid_exchange, 0) AS bid_exchange,
        COALESCE(ask_exchange, 0) AS ask_exchange,
        ${validSelect}
      FROM read_parquet(${sqlString(quotesUri)})
      WHERE ticker = ${sqlString(symbol)}
        AND bucket_end_ts >= ${fromNs.toString()}::BIGINT
        AND bucket_end_ts < ${windowEndNs.toString()}::BIGINT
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
        COALESCE(exchange, 0) AS exchange,
        COALESCE(CAST(conditions AS VARCHAR), '') AS conditions
      FROM read_parquet(${sqlString(tradesUri)})
      WHERE ticker = ${sqlString(symbol)}
        AND sip_timestamp >= ${fromNs.toString()}::BIGINT
        AND sip_timestamp < ${windowEndNs.toString()}::BIGINT
        AND isfinite(price)
        AND price > 0
        AND size > 0
        AND (correction IS NULL OR correction IN (0, 1))
        ${BASE_EXCLUDED_TRADE_FILTER_SQL}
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
        const bp = toNum(r.bid_price, Number.NaN);
        const ap = toNum(r.ask_price, Number.NaN);
        const bs = toNum(r.bid_size, 0);
        const as = toNum(r.ask_size, 0);
        const valid =
          Boolean(r.is_valid_nbbo) &&
          Number.isFinite(bp) &&
          Number.isFinite(ap) &&
          bp > 0 &&
          ap > 0 &&
          bp <= ap &&
          bs > 0 &&
          as > 0;
        merged.push({
          ns,
          ev: valid
            ? {
                k: 'q',
                t: nsToMs(ns),
                bp,
                bs: bs * US_EQUITY_ROUND_LOT_SIZE,
                ap,
                as: as * US_EQUITY_ROUND_LOT_SIZE,
                bx: toNum(r.bid_exchange),
                ax: toNum(r.ask_exchange),
              }
            : {
                k: 'q',
                t: nsToMs(ns),
                bp: 0,
                bs: 0,
                ap: 0,
                as: 0,
                bx: 0,
                ax: 0,
              },
        });
      } else {
        const r = tRows[ti++];
        const ns = toBigIntOrNull(r.ts_ns);
        if (ns === null) continue;
        const condStr = typeof r.conditions === 'string' ? r.conditions.trim() : '';
        /** @type {Record<string, number | string>} */
        const ev = {
          k: 't',
          t: nsToMs(ns),
          p: toNum(r.price),
          s: toNum(r.size),
          x: toNum(r.exchange),
        };
        if (condStr) ev.c = condStr;
        merged.push({ ns, ev });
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

  async function validate({ symbol, date, startTimeMs, assetClass = 'stocks', signal }) {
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

    const bounds = await querySymbolBounds(avail, cleanSym, cleanDate, signal);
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

  async function getSession({ symbol, date, startTimeMs, assetClass = 'stocks', windowSec = 60, signal }) {
    const validation = await validate({ symbol, date, startTimeMs, assetClass, signal });
    if (!validation.valid) {
      return validation;
    }

    const avail = await getAvailabilityMaps(false);
    const cleanSym = validation.symbol;
    const cleanDate = validation.date;
    const quotesUri = resolveParquetRef(avail, QUOTES_DATASET, cleanDate);
    const tradesUri = resolveParquetRef(avail, TRADES_DATASET, cleanDate);
    const bounds = await querySymbolBounds(avail, cleanSym, cleanDate, signal);
    const range = computeMinMaxMs(bounds);
    const startTsNs = BigInt(Math.trunc(validation.startTimeMs)) * NS_PER_MS;

    const { bootstrap, chunk } = await withDuckDb(async (conn) => {
      const hasValidCol = await quotesHasIsValidNbbo(conn, quotesUri);
      const validPred = hasValidCol ? 'AND COALESCE(is_valid_nbbo, false)' : '';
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
          AND isfinite(price)
          AND price > 0
          AND size > 0
          AND (correction IS NULL OR correction IN (0, 1))
          ${BASE_EXCLUDED_TRADE_FILTER_SQL}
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

      // Exact causal session Volume-at-Price split into aggressive buy/sell strictly before startTsNs
      // using Lee-Ready against causal 1s NBBO (ASOF LEFT JOIN) with sequential tick-rule fallback.
      const vReader = await conn.runAndReadAll(
        `
        WITH causal_trades AS (
          SELECT
            sip_timestamp,
            COALESCE(sequence_number, 0) AS seq,
            price,
            CAST(size AS BIGINT) AS sz
          FROM read_parquet(${sqlString(tradesUri)})
          WHERE ticker = ${sqlString(cleanSym)}
            AND sip_timestamp < ${startTsNs.toString()}::BIGINT
            AND isfinite(price)
            AND price > 0
            AND size > 0
            AND (correction IS NULL OR correction IN (0, 1))
            ${BASE_EXCLUDED_TRADE_FILTER_SQL}
        ),
        causal_quotes AS (
          SELECT
            bucket_end_ts,
            CASE
              WHEN isfinite(bid_price) AND isfinite(ask_price)
               AND bid_price > 0 AND ask_price > 0 AND bid_price <= ask_price
               AND bid_size > 0 AND ask_size > 0
               ${validPred}
              THEN bid_price
              ELSE NULL
            END AS bid_price,
            CASE
              WHEN isfinite(bid_price) AND isfinite(ask_price)
               AND bid_price > 0 AND ask_price > 0 AND bid_price <= ask_price
               AND bid_size > 0 AND ask_size > 0
               ${validPred}
              THEN ask_price
              ELSE NULL
            END AS ask_price
          FROM read_parquet(${sqlString(quotesUri)})
          WHERE ticker = ${sqlString(cleanSym)}
            AND bucket_end_ts <= ${startTsNs.toString()}::BIGINT
        ),
        joined AS (
          SELECT
            t.sip_timestamp,
            t.seq,
            t.price,
            t.sz,
            q.bid_price,
            q.ask_price,
            LAG(t.price) OVER (ORDER BY t.sip_timestamp ASC, t.seq ASC) AS prev_price
          FROM causal_trades t
          ASOF LEFT JOIN causal_quotes q ON t.sip_timestamp >= q.bucket_end_ts
        ),
        raw_side AS (
          SELECT
            sip_timestamp,
            seq,
            price,
            sz,
            CASE
              WHEN ask_price IS NOT NULL AND price >= ask_price THEN 1
              WHEN bid_price IS NOT NULL AND price <= bid_price THEN -1
              WHEN ask_price IS NOT NULL AND bid_price IS NOT NULL AND price > (bid_price + ask_price) / 2.0 THEN 1
              WHEN ask_price IS NOT NULL AND bid_price IS NOT NULL AND price < (bid_price + ask_price) / 2.0 THEN -1
              WHEN prev_price IS NOT NULL AND price > prev_price THEN 1
              WHEN prev_price IS NOT NULL AND price < prev_price THEN -1
              ELSE NULL
            END AS raw_aggressor
          FROM joined
        ),
        classified AS (
          SELECT
            price,
            sz,
            COALESCE(
              LAST_VALUE(raw_aggressor IGNORE NULLS) OVER (
                ORDER BY sip_timestamp ASC, seq ASC
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
              ),
              0
            ) AS side
          FROM raw_side
        )
        SELECT
          price,
          SUM(CASE WHEN side > 0 THEN sz WHEN side < 0 THEN 0 ELSE sz // 2 END)::BIGINT AS buy_vol,
          SUM(CASE WHEN side < 0 THEN sz WHEN side > 0 THEN 0 ELSE sz - (sz // 2) END)::BIGINT AS sell_vol
        FROM classified
        GROUP BY price
        ORDER BY price ASC
        `
      );
      const sessionVap = vReader
        .getRowObjects()
        .map((r) => [toNum(r.price), toNum(r.buy_vol), toNum(r.sell_vol)])
        .filter(([p, b, s]) => p > 0 && b + s > 0);

      const validSelect = hasValidCol
        ? 'COALESCE(is_valid_nbbo, false) AS is_valid_nbbo'
        : 'true AS is_valid_nbbo';
      // Latest 1s NBBO snapshot at or before startTsNs (do not skip tombstones so halts block carry-forward)
      const qReader = await conn.runAndReadAll(
        `
        SELECT
          bucket_end_ts AS ts_ns,
          bid_price,
          bid_size,
          ask_price,
          ask_size,
          COALESCE(bid_exchange, 0) AS bid_exchange,
          COALESCE(ask_exchange, 0) AS ask_exchange,
          ${validSelect}
        FROM read_parquet(${sqlString(quotesUri)})
        WHERE ticker = ${sqlString(cleanSym)}
          AND bucket_end_ts <= ${startTsNs.toString()}::BIGINT
        ORDER BY bucket_end_ts DESC
        LIMIT 1
        `
      );
      const qRow = qReader.getRowObjects()[0];
      const qBidPrice = qRow ? toNum(qRow.bid_price, Number.NaN) : Number.NaN;
      const qAskPrice = qRow ? toNum(qRow.ask_price, Number.NaN) : Number.NaN;
      const qBidSize = qRow ? toNum(qRow.bid_size, 0) : 0;
      const qAskSize = qRow ? toNum(qRow.ask_size, 0) : 0;
      const quote =
        qRow &&
        Boolean(qRow.is_valid_nbbo) &&
        Number.isFinite(qBidPrice) &&
        Number.isFinite(qAskPrice) &&
        qBidPrice > 0 &&
        qAskPrice > 0 &&
        qBidPrice <= qAskPrice &&
        qBidSize > 0 &&
        qAskSize > 0
          ? {
              bidPrice: qBidPrice,
              bidSize: qBidSize * US_EQUITY_ROUND_LOT_SIZE,
              askPrice: qAskPrice,
              askSize: qAskSize * US_EQUITY_ROUND_LOT_SIZE,
              bidExchange: toNum(qRow.bid_exchange),
              askExchange: toNum(qRow.ask_exchange),
              timestampMs: nsToMs(toBigIntOrNull(qRow.ts_ns) ?? startTsNs),
            }
          : null;

      // Last 100 trades strictly before startTsNs (reversed into ascending chronological order)
      const tReader = await conn.runAndReadAll(
        `
        SELECT
          sip_timestamp AS ts_ns,
          price,
          size,
          COALESCE(exchange, 0) AS exchange,
          COALESCE(CAST(conditions AS VARCHAR), '') AS conditions
        FROM read_parquet(${sqlString(tradesUri)})
        WHERE ticker = ${sqlString(cleanSym)}
          AND sip_timestamp < ${startTsNs.toString()}::BIGINT
          AND isfinite(price)
          AND price > 0
          AND size > 0
          AND (correction IS NULL OR correction IN (0, 1))
          ${BASE_EXCLUDED_TRADE_FILTER_SQL}
        ORDER BY sip_timestamp DESC, sequence_number DESC
        LIMIT ${BOOTSTRAP_TRADES_LIMIT}
        `
      );
      const trades = tReader
        .getRowObjects()
        .reverse()
        .map((r) => {
          const condStr = typeof r.conditions === 'string' ? r.conditions.trim() : '';
          const tr = {
            price: toNum(r.price),
            size: toNum(r.size),
            exchange: toNum(r.exchange),
            timestampMs: nsToMs(toBigIntOrNull(r.ts_ns) ?? startTsNs),
          };
          if (condStr) tr.conditions = condStr;
          return tr;
        });

      const firstChunk = await fetchMergedChunkInternal(
        conn,
        cleanSym,
        quotesUri,
        tradesUri,
        startTsNs,
        windowSec,
        range.maxNs
      );

      return {
        bootstrap: { sessionComplete: true, vapComplete: true, session, sessionVap, quote, trades },
        chunk: firstChunk,
      };
    }, { signal });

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

  async function getChunk({ symbol, date, fromNs, windowSec = 60, signal }) {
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

    const bounds = await querySymbolBounds(avail, cleanSym, cleanDate, signal);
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

    const chunk = await withDuckDb(
      (conn) =>
        fetchMergedChunkInternal(
          conn,
          cleanSym,
          quotesUri,
          tradesUri,
          parsedFromNs,
          windowSec,
          range.maxNs
        ),
      { signal }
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
    close: () => lakeClient.close(),
  };
}
