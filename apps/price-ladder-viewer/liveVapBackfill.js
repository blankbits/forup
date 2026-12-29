import { createHash } from 'node:crypto';
import { nyWallClockToUtcMs } from 'forup-node-lake/browser';

const NS_PER_MS = 1_000_000n;
const NS_PER_SEC = 1_000_000_000n;
const NS_PER_MIN = 60n * NS_PER_SEC;
const NS_PER_HOUR = 60n * NS_PER_MIN;
export const MAX_VAP_BACKFILL_SPAN_NS = 36n * NS_PER_HOUR;
const IMMUTABLE_LAG_NS = 30n * NS_PER_SEC;
const DEFAULT_MASSIVE_API_ORIGIN = 'https://api.massive.com/';
const SYMBOL_RE = /^[A-Z0-9.:/_-]{1,32}$/;
const BASE_EXCLUDED_TRADE_CONDITIONS = new Set([15, 16, 38, 42, 43, 44, 46, 48, 49, 50, 51, 54]);

const nyPartsFormatter = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York',
  hourCycle: 'h23',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
});

function getNyParts(epochMs) {
  const parts = nyPartsFormatter.formatToParts(new Date(epochMs));
  let year = 1970;
  let month = 1;
  let day = 1;
  let hour = 0;
  let minute = 0;
  let second = 0;
  for (const p of parts) {
    if (p.type === 'year') year = Number(p.value);
    else if (p.type === 'month') month = Number(p.value);
    else if (p.type === 'day') day = Number(p.value);
    else if (p.type === 'hour') hour = Number(p.value) === 24 ? 0 : Number(p.value);
    else if (p.type === 'minute') minute = Number(p.value);
    else if (p.type === 'second') second = Number(p.value);
  }
  return { year, month, day, hour, minute, second };
}

function nyLocalToUtcMs(year, month, day, hour, minute, second = 0) {
  const mm = String(month).padStart(2, '0');
  const dd = String(day).padStart(2, '0');
  return nyWallClockToUtcMs(`${year}-${mm}-${dd}`, hour, minute, second);
}

function addCalendarDays(year, month, day, deltaDays) {
  const d = new Date(Date.UTC(year, month - 1, day + deltaDays));
  return {
    year: d.getUTCFullYear(),
    month: d.getUTCMonth() + 1,
    day: d.getUTCDate(),
  };
}

function nsToEpochMs(ns) {
  return Number(ns / NS_PER_MS);
}

/**
 * Compute the Massive US equity trading session start (21:00:00 ET) containing anchorNs.
 * - If local NY hour < 21, the active session started at 21:00:00 ET on the previous calendar date.
 * - If local NY hour >= 21, the active session started at 21:00:00 ET on the same calendar date.
 *
 * @param {bigint | string | number} anchorNs
 * @returns {bigint}
 */
export function computeSessionStartNs(anchorNs) {
  const tsNs = typeof anchorNs === 'bigint' ? anchorNs : BigInt(String(anchorNs));
  const ms = nsToEpochMs(tsNs);
  const p = getNyParts(ms);
  const startDate =
    p.hour < 21
      ? addCalendarDays(p.year, p.month, p.day, -1)
      : { year: p.year, month: p.month, day: p.day };
  const startUtcMs = nyLocalToUtcMs(startDate.year, startDate.month, startDate.day, 21, 0, 0);
  return BigInt(startUtcMs) * NS_PER_MS;
}

/**
 * Build contiguous, non-overlapping ET-regime time slices covering [sessionStartNs, untilNs):
 * - Overnight (21:00–04:00 ET): 1 slice
 * - Pre-market (04:00–09:30 ET): 60-min slices
 * - RTH (09:30–16:00 ET): 15-min slices
 * - After-hours (16:00–20:00 ET): 60-min slices
 * - Any remaining tail beyond 20:00 ET (e.g., if anchor is later): 60-min slices
 *
 * @param {bigint} sessionStartNs
 * @param {bigint} untilNs
 * @param {number} [nowMs]
 * @returns {Array<{ startNs: bigint; endNs: bigint; immutable: boolean }>}
 */
export function buildTimeSlices(sessionStartNs, untilNs, nowMs = Date.now()) {
  if (untilNs <= sessionStartNs) return [];

  const startMs = nsToEpochMs(sessionStartNs);
  const startParts = getNyParts(startMs);
  // Session day (YYYY-MM-DD) is the day AFTER 21:00 ET reset
  const sessionDay =
    startParts.hour >= 21
      ? addCalendarDays(startParts.year, startParts.month, startParts.day, 1)
      : { year: startParts.year, month: startParts.month, day: startParts.day };

  const ptNs = (h, m) =>
    BigInt(nyLocalToUtcMs(sessionDay.year, sessionDay.month, sessionDay.day, h, m, 0)) * NS_PER_MS;

  /** @type {bigint[]} */
  const boundaries = [sessionStartNs];

  const preStart = ptNs(4, 0);
  if (preStart > boundaries[boundaries.length - 1]) boundaries.push(preStart);

  // Pre-market: 04:00 -> 09:30 in 60-min steps (05:00, 06:00, 07:00, 08:00, 09:00, 09:30)
  for (let h = 5; h <= 9; h++) {
    const b = ptNs(h, 0);
    if (b > boundaries[boundaries.length - 1]) boundaries.push(b);
  }
  const rthStart = ptNs(9, 30);
  if (rthStart > boundaries[boundaries.length - 1]) boundaries.push(rthStart);

  // RTH: 09:30 -> 16:00 in 15-min slices
  const rthEnd = ptNs(16, 0);
  for (let t = rthStart + 15n * NS_PER_MIN; t <= rthEnd; t += 15n * NS_PER_MIN) {
    if (t > boundaries[boundaries.length - 1]) boundaries.push(t);
  }

  // After-hours: 16:00 -> 20:00 in 60-min slices
  for (let h = 17; h <= 20; h++) {
    const b = ptNs(h, 0);
    if (b > boundaries[boundaries.length - 1]) boundaries.push(b);
  }

  // Cover any range past 20:00 ET with 60-min slices (capped to prevent runaway loops)
  const MAX_EXTRA_HOURS = 48;
  let extra = 0;
  while (boundaries[boundaries.length - 1] < untilNs && extra < MAX_EXTRA_HOURS) {
    boundaries.push(boundaries[boundaries.length - 1] + NS_PER_HOUR);
    extra++;
  }

  const nowNs = BigInt(Math.trunc(nowMs)) * NS_PER_MS;
  const slices = [];
  for (let i = 0; i < boundaries.length - 1; i++) {
    const rawStart = boundaries[i];
    const rawEnd = boundaries[i + 1];
    if (rawEnd <= sessionStartNs || rawStart >= untilNs) continue;
    const s = rawStart < sessionStartNs ? sessionStartNs : rawStart;
    const e = rawEnd > untilNs ? untilNs : rawEnd;
    if (e <= s) continue;
    const isFullBoundary = s === rawStart && e === rawEnd;
    const immutable = isFullBoundary && e < untilNs && nowNs - e >= IMMUTABLE_LAG_NS;
    slices.push({ startNs: s, endNs: e, immutable });
  }

  return slices;
}

class Semaphore {
  /** @param {number} max */
  constructor(max) {
    this.max = Math.max(1, max);
    this.active = 0;
    /** @type {Array<{ resolve: () => void; reject: (err: unknown) => void; cleanup: () => void }>} */
    this.waiters = [];
  }

  /** @param {AbortSignal} [signal] */
  acquire(signal) {
    if (signal?.aborted) {
      return Promise.reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
    }
    if (this.active < this.max) {
      this.active++;
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const entry = {
        resolve: () => {
          cleanup();
          resolve();
        },
        reject: (err) => {
          cleanup();
          reject(err);
        },
        cleanup: () => {},
      };
      const onAbort = () => {
        const idx = this.waiters.indexOf(entry);
        if (idx !== -1) this.waiters.splice(idx, 1);
        entry.reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'));
      };
      const cleanup = () => {
        if (signal) signal.removeEventListener('abort', onAbort);
      };
      entry.cleanup = cleanup;
      if (signal) signal.addEventListener('abort', onAbort, { once: true });
      this.waiters.push(entry);
    });
  }

  release() {
    this.active = Math.max(0, this.active - 1);
    while (this.active < this.max && this.waiters.length > 0) {
      const next = this.waiters.shift();
      this.active++;
      next.resolve();
    }
  }
}

function sleep(ms, signal) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
      return;
    }
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'));
    };
    if (signal) signal.addEventListener('abort', onAbort, { once: true });
  });
}

function parseRetryAfterMs(headerVal) {
  if (!headerVal) return 0;
  const secs = Number(headerVal);
  if (Number.isFinite(secs) && secs >= 0) {
    return Math.min(10_000, Math.round(secs * 1000));
  }
  const dateMs = Date.parse(headerVal);
  if (Number.isFinite(dateMs)) {
    return Math.min(10_000, Math.max(0, dateMs - Date.now()));
  }
  return 0;
}

function isAbortError(err) {
  return err?.name === 'AbortError' || err?.code === 'ABORT_ERR';
}

function addVap(map, price, buyDelta, sellDelta) {
  if (!(buyDelta > 0) && !(sellDelta > 0)) return;
  const existing = map.get(price);
  if (existing) {
    existing.buyVol += buyDelta;
    existing.sellVol += sellDelta;
  } else {
    map.set(price, { buyVol: buyDelta, sellVol: sellDelta });
  }
}

function splitNeutral(vol) {
  if (Number.isInteger(vol)) {
    const buy = Math.floor(vol / 2);
    return [buy, vol - buy];
  }
  const half = vol / 2;
  return [half, vol - half];
}

/**
 * Parallel time-sliced Massive /v3/trades Volume-at-Price backfiller with bounded global &
 * per-job concurrency, retry/backoff on 429/5xx, immutable slice LRU caching, and in-flight
 * deduplication so Cloud Run memory and Massive API limits are respected.
 *
 * @param {{
 *   maxGlobalConcurrency?: number;
 *   perJobConcurrency?: number;
 *   pageTimeoutMs?: number;
 *   maxRetries?: number;
 *   maxPagesPerSlice?: number;
 *   maxTotalPages?: number;
 *   maxDurationMs?: number;
 *   maxCachedSlices?: number;
 *   sliceCacheTtlMs?: number;
 *   pageLimit?: number;
 *   fetchFn?: typeof fetch;
 *   nowMsFn?: () => number;
 * }} [options]
 */
export function createLiveVapBackfiller(options = {}) {
  const maxGlobalConcurrency = options.maxGlobalConcurrency ?? 8;
  const perJobConcurrency = options.perJobConcurrency ?? 5;
  const pageTimeoutMs = options.pageTimeoutMs ?? 15_000;
  const maxRetries = options.maxRetries ?? 3;
  const maxPagesPerSlice = options.maxPagesPerSlice ?? 25;
  const maxTotalPages = options.maxTotalPages ?? 160;
  const maxDurationMs = options.maxDurationMs ?? 90_000;
  const maxCachedSlices = options.maxCachedSlices ?? 2000;
  const sliceCacheTtlMs = options.sliceCacheTtlMs ?? 12 * 3600 * 1000;
  const pageLimit = options.pageLimit ?? 50_000;
  const fetchFn = options.fetchFn ?? fetch;
  const nowMsFn = options.nowMsFn ?? (() => Date.now());
  const rawBaseUrl = String(
    options.baseUrl || process.env.MASSIVE_API_BASE_URL || DEFAULT_MASSIVE_API_ORIGIN
  ).trim();
  const apiOrigin = `${rawBaseUrl.replace(/\/+$/, '')}/`;
  const expectedOrigin = new URL(apiOrigin).origin;

  const globalSemaphore = new Semaphore(maxGlobalConcurrency);

  /** @type {Map<string, { expiresAtMs: number; tradeCount: number; pagesFetched: number; truncated: boolean; vapMap: Map<number, { buyVol: number; sellVol: number }>; firstPrice: number; leadingVol: number; lastPrice: number; lastSide: number }>} */
  const sliceCache = new Map();

  /** @type {Map<string, { controller: AbortController; waiters: number; promise: Promise<{ tradeCount: number; pagesFetched: number; truncated: boolean; vapMap: Map<number, { buyVol: number; sellVol: number }>; firstPrice: number; leadingVol: number; lastPrice: number; lastSide: number }> }>} */
  const inFlightSlices = new Map();

  function getCachedSlice(key) {
    const entry = sliceCache.get(key);
    if (!entry) return null;
    if (nowMsFn() >= entry.expiresAtMs) {
      sliceCache.delete(key);
      return null;
    }
    // Refresh LRU order
    sliceCache.delete(key);
    sliceCache.set(key, entry);
    return entry;
  }

  function setCachedSlice(key, data) {
    if (sliceCache.has(key)) {
      sliceCache.delete(key);
    } else if (sliceCache.size >= maxCachedSlices) {
      const oldestKey = sliceCache.keys().next().value;
      if (oldestKey !== undefined) sliceCache.delete(oldestKey);
    }
    sliceCache.set(key, {
      ...data,
      expiresAtMs: nowMsFn() + sliceCacheTtlMs,
    });
  }

  async function fetchPageWithRetry(url, apiKey, signal) {
    let attempt = 0;
    while (true) {
      if (signal?.aborted) {
        throw signal.reason ?? new DOMException('Aborted', 'AbortError');
      }
      if (!url.startsWith(apiOrigin)) {
        throw new Error(`Refusing to send Massive credentials to unexpected URL: ${url}`);
      }

      const timeoutCtrl = new AbortController();
      const timeoutId = setTimeout(() => timeoutCtrl.abort(), pageTimeoutMs);
      const onParentAbort = () => timeoutCtrl.abort(signal?.reason);
      if (signal) signal.addEventListener('abort', onParentAbort, { once: true });

      try {
        const res = await fetchFn(url, {
          headers: {
            Authorization: `Bearer ${apiKey}`,
            Accept: 'application/json',
          },
          signal: timeoutCtrl.signal,
        });

        if (res.status === 429 || res.status >= 500) {
          await res.body?.cancel?.().catch?.(() => {});
          if (attempt >= maxRetries) {
            const err = new Error(`Massive trades API HTTP ${res.status}`);
            err.status = res.status;
            throw err;
          }
          const retryAfterMs = res.status === 429 ? parseRetryAfterMs(res.headers?.get?.('retry-after')) : 0;
          const baseBackoff = Math.min(8000, 350 * Math.pow(2, attempt));
          const jitter = Math.round(Math.random() * 200);
          attempt++;
          await sleep(Math.max(retryAfterMs, baseBackoff + jitter), signal);
          continue;
        }

        const body = await res.json().catch(() => null);
        if (!res.ok) {
          const msg = body?.message || body?.error || `HTTP ${res.status}`;
          const err = new Error(`Massive trades API error (${res.status}): ${msg}`);
          err.status = res.status;
          throw err;
        }
        return body;
      } catch (err) {
        if (signal?.aborted) {
          throw signal.reason ?? new DOMException('Aborted', 'AbortError');
        }
        if (err?.status && err.status >= 400 && err.status < 500 && err.status !== 429) {
          throw err;
        }
        if (attempt >= maxRetries) {
          throw err;
        }
        const baseBackoff = Math.min(8000, 350 * Math.pow(2, attempt));
        const jitter = Math.round(Math.random() * 200);
        attempt++;
        await sleep(baseBackoff + jitter, signal);
      } finally {
        clearTimeout(timeoutId);
        if (signal) signal.removeEventListener('abort', onParentAbort);
      }
    }
  }

  async function fetchSliceData({ symbol, apiKey, slice, signal, budget }) {
    const encSym = encodeURIComponent(symbol);
    let url =
      `${apiOrigin}v3/trades/${encSym}` +
      `?timestamp.gte=${slice.startNs.toString()}` +
      `&timestamp.lt=${slice.endNs.toString()}` +
      `&limit=${pageLimit}&sort=timestamp&order=asc`;

    /** @type {Map<number, { buyVol: number; sellVol: number }>} */
    const vapMap = new Map();
    let firstPrice = 0;
    let leadingVol = 0;
    let prevPrice = 0;
    let prevSide = 0;
    let tradeCount = 0;
    let pagesFetched = 0;
    let truncated = false;

    while (url) {
      if (signal?.aborted) {
        throw signal.reason ?? new DOMException('Aborted', 'AbortError');
      }
      const hasSharedBudgets = Array.isArray(budget.waiterBudgets) || budget.waiterBudgets instanceof Set;
      const activeBudgets = hasSharedBudgets ? Array.from(budget.waiterBudgets) : [budget];
      const nowMs = nowMsFn();
      const allWaitersExhausted = hasSharedBudgets
        ? activeBudgets.length === 0 ||
          activeBudgets.every((b) => b.totalPages >= maxTotalPages || nowMs >= b.deadlineMs)
        : activeBudgets.every((b) => b.totalPages >= maxTotalPages || nowMs >= b.deadlineMs);
      if (pagesFetched >= maxPagesPerSlice || allWaitersExhausted) {
        truncated = true;
        break;
      }

      if (hasSharedBudgets) {
        for (const b of activeBudgets) b.totalPages++;
      } else {
        budget.totalPages++;
      }
      pagesFetched++;

      const body = await fetchPageWithRetry(url, apiKey, signal);
      const results = Array.isArray(body?.results) ? body.results : [];

      for (let i = 0; i < results.length; i++) {
        const t = results[i];
        if (!t) continue;
        if (
          t.correction !== null &&
          t.correction !== undefined &&
          t.correction !== 0 &&
          t.correction !== 1
        ) {
          continue;
        }
        if (
          Array.isArray(t.conditions) &&
          t.conditions.some((c) => BASE_EXCLUDED_TRADE_CONDITIONS.has(Number(c)))
        ) {
          continue;
        }
        const price = Number(t.price);
        const size = Number(t.size);
        if (!Number.isFinite(price) || !Number.isFinite(size) || !(price > 0) || !(size > 0)) continue;

        if (prevPrice === 0) {
          firstPrice = price;
          prevPrice = price;
          leadingVol += size;
        } else if (price > prevPrice) {
          prevSide = 1;
          prevPrice = price;
          addVap(vapMap, price, size, 0);
        } else if (price < prevPrice) {
          prevSide = -1;
          prevPrice = price;
          addVap(vapMap, price, 0, size);
        } else {
          if (prevSide === 0) {
            leadingVol += size;
          } else if (prevSide > 0) {
            addVap(vapMap, price, size, 0);
          } else {
            addVap(vapMap, price, 0, size);
          }
        }
        tradeCount++;
      }

      const rawNext = typeof body?.next_url === 'string' ? body.next_url.trim() : '';
      if (rawNext) {
        try {
          const parsedNext = new URL(rawNext);
          if (parsedNext.origin !== expectedOrigin) {
            truncated = true;
            break;
          }
          parsedNext.searchParams.delete('apiKey');
          url = parsedNext.toString();
        } catch {
          truncated = true;
          break;
        }
      } else {
        url = '';
      }
    }

    return {
      tradeCount,
      pagesFetched,
      truncated,
      vapMap,
      firstPrice,
      leadingVol,
      lastPrice: prevPrice,
      lastSide: prevSide,
    };
  }

  /**
   * Run parallel time-sliced backfill for [sessionStartNs, untilNs).
   *
   * @param {{
   *   symbol: string;
   *   apiKey: string;
   *   sessionStartNs: bigint | string;
   *   untilNs: bigint | string;
   *   signal?: AbortSignal;
   * }} params
   */
  async function backfill({ symbol, apiKey, sessionStartNs, untilNs, signal }) {
    const t0 = nowMsFn();
    const cleanSym = String(symbol || '').trim().toUpperCase();
    if (!SYMBOL_RE.test(cleanSym)) {
      return { ok: false, status: 400, message: 'Invalid symbol' };
    }
    if (!apiKey) {
      return { ok: false, status: 401, message: 'Missing Massive API key' };
    }

    let startNs;
    let endNs;
    try {
      startNs = typeof sessionStartNs === 'bigint' ? sessionStartNs : BigInt(String(sessionStartNs));
      endNs = typeof untilNs === 'bigint' ? untilNs : BigInt(String(untilNs));
    } catch {
      return { ok: false, status: 400, message: 'Invalid nanosecond range' };
    }

    if (endNs <= startNs) {
      return {
        ok: true,
        symbol: cleanSym,
        sessionStartNs: startNs.toString(),
        untilNs: endNs.toString(),
        complete: true,
        truncated: false,
        tradeCount: 0,
        pagesFetched: 0,
        cacheHits: 0,
        elapsedMs: 0,
        entries: [],
      };
    }

    if (endNs - startNs > MAX_VAP_BACKFILL_SPAN_NS) {
      return {
        ok: false,
        status: 400,
        message: 'Live VAP backfill window exceeds maximum 36 hours.',
      };
    }

    const slices = buildTimeSlices(startNs, endNs, t0);
    /** @type {Array<{ tradeCount: number; pagesFetched: number; truncated: boolean; vapMap: Map<number, { buyVol: number; sellVol: number }>; firstPrice: number; leadingVol: number; lastPrice: number; lastSide: number } | null>} */
    const sliceResults = new Array(slices.length).fill(null);
    const budget = {
      totalPages: 0,
      deadlineMs: t0 + maxDurationMs,
    };

    let tradeCount = 0;
    let pagesFetched = 0;
    let cacheHits = 0;
    let truncated = false;
    let firstError = null;
    let nextSliceIdx = 0;

    const apiKeyHash = createHash('sha256').update(String(apiKey)).digest('hex').slice(0, 16);
    const workerCount = Math.min(perJobConcurrency, slices.length);

    const runWorker = async () => {
      while (true) {
        if (signal?.aborted || firstError) return;
        if (budget.totalPages >= maxTotalPages || nowMsFn() >= budget.deadlineMs) {
          truncated = true;
          return;
        }
        const idx = nextSliceIdx++;
        if (idx >= slices.length) return;
        const slice = slices[idx];
        const cacheKey = `${apiKeyHash}:${cleanSym}:${slice.startNs.toString()}:${slice.endNs.toString()}`;

        if (slice.immutable) {
          const cached = getCachedSlice(cacheKey);
          if (cached) {
            cacheHits++;
            tradeCount += cached.tradeCount;
            if (cached.truncated) truncated = true;
            sliceResults[idx] = cached;
            continue;
          }

          let entry = inFlightSlices.get(cacheKey);
          if (!entry) {
            const controller = new AbortController();
            const waiterBudgets = new Set();
            const sliceBudget = { waiterBudgets };
            const promise = (async () => {
              await globalSemaphore.acquire(controller.signal);
              try {
                const res = await fetchSliceData({
                  symbol: cleanSym,
                  apiKey,
                  slice,
                  signal: controller.signal,
                  budget: sliceBudget,
                });
                if (!res.truncated) {
                  setCachedSlice(cacheKey, res);
                }
                return res;
              } finally {
                globalSemaphore.release();
              }
            })();
            entry = { controller, waiters: 0, waiterBudgets, promise };
            inFlightSlices.set(cacheKey, entry);
            const createdEntry = entry;
            promise
              .catch(() => {})
              .finally(() => {
                if (inFlightSlices.get(cacheKey) === createdEntry) {
                  inFlightSlices.delete(cacheKey);
                }
              });
          }

          entry.waiters++;
          entry.waiterBudgets.add(budget);
          let onWaiterAbort = null;
          try {
            const sliceRes = await new Promise((resolve, reject) => {
              if (signal?.aborted) {
                reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
                return;
              }
              onWaiterAbort = () => {
                reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'));
              };
              if (signal) signal.addEventListener('abort', onWaiterAbort, { once: true });
              entry.promise.then(resolve, reject);
            });
            tradeCount += sliceRes.tradeCount;
            pagesFetched += sliceRes.pagesFetched;
            if (sliceRes.truncated) truncated = true;
            sliceResults[idx] = sliceRes;
          } catch (err) {
            if (isAbortError(err) && signal?.aborted) return;
            firstError = firstError ?? err;
            return;
          } finally {
            if (signal && onWaiterAbort) signal.removeEventListener('abort', onWaiterAbort);
            entry.waiterBudgets.delete(budget);
            entry.waiters = Math.max(0, entry.waiters - 1);
            if (entry.waiters === 0 && inFlightSlices.get(cacheKey) === entry) {
              entry.controller.abort();
            }
          }
          continue;
        }

        // Mutable slice (e.g., partial edge slice up to untilNs)
        try {
          await globalSemaphore.acquire(signal);
          try {
            const sliceRes = await fetchSliceData({ symbol: cleanSym, apiKey, slice, signal, budget });
            tradeCount += sliceRes.tradeCount;
            pagesFetched += sliceRes.pagesFetched;
            if (sliceRes.truncated) truncated = true;
            sliceResults[idx] = sliceRes;
          } finally {
            globalSemaphore.release();
          }
        } catch (err) {
          if (isAbortError(err) && signal?.aborted) return;
          firstError = firstError ?? err;
          return;
        }
      }
    };

    const workers = [];
    for (let i = 0; i < workerCount; i++) {
      workers.push(runWorker());
    }
    await Promise.all(workers);

    if (signal?.aborted) {
      throw signal.reason ?? new DOMException('Aborted', 'AbortError');
    }
    if (firstError) {
      const status = firstError?.status || 502;
      return {
        ok: false,
        status,
        message: `Live VAP backfill failed: ${firstError?.message || String(firstError)}`,
      };
    }

    /** @type {Map<number, { buyVol: number; sellVol: number }>} */
    const mergedVap = new Map();
    let carryPrice = 0;
    let carrySide = 0;

    for (let i = 0; i < sliceResults.length; i++) {
      const res = sliceResults[i];
      if (!res || res.tradeCount === 0) continue;

      let leadSide = 0;
      if (carryPrice > 0) {
        if (res.firstPrice > carryPrice) leadSide = 1;
        else if (res.firstPrice < carryPrice) leadSide = -1;
        else leadSide = carrySide;
      }

      if (res.leadingVol > 0) {
        if (leadSide > 0) {
          addVap(mergedVap, res.firstPrice, res.leadingVol, 0);
        } else if (leadSide < 0) {
          addVap(mergedVap, res.firstPrice, 0, res.leadingVol);
        } else {
          const [buyPart, sellPart] = splitNeutral(res.leadingVol);
          addVap(mergedVap, res.firstPrice, buyPart, sellPart);
        }
      }

      for (const [price, v] of res.vapMap.entries()) {
        addVap(mergedVap, price, v.buyVol, v.sellVol);
      }

      carrySide = res.lastSide !== 0 ? res.lastSide : leadSide;
      carryPrice = res.lastPrice;
    }

    const entries = Array.from(mergedVap.entries())
      .sort((a, b) => a[0] - b[0])
      .map(([price, v]) => [price, v.buyVol, v.sellVol]);
    return {
      ok: true,
      symbol: cleanSym,
      sessionStartNs: startNs.toString(),
      untilNs: endNs.toString(),
      complete: !truncated,
      truncated,
      tradeCount,
      pagesFetched,
      cacheHits,
      elapsedMs: Math.max(0, nowMsFn() - t0),
      entries,
    };
  }

  return {
    backfill,
    clearCache: () => {
      sliceCache.clear();
      inFlightSlices.clear();
    },
  };
}
