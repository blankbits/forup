import {
  addCalendarDays,
  computePeriodSummary,
  DEFAULT_PRESET,
  estimateTradingDays,
  getDailyBarTradingDate,
  getNyDateString,
  isNyRthTimestamp,
  isValidDateString,
  isValidPreset,
  resolveBarSpec,
} from './barScaling.js';

const SYMBOL_RE = /^[A-Z0-9.:/_-]{1,20}$/;
const MAX_PAGES = 5;
const MASSIVE_API_ORIGIN = 'https://api.massive.com';

const LOOKBACK_CAL_DAYS = {
  today: 0,
  '1td': 10,
  '5td': 18,
  '20td': 45,
  '60td': 115,
  '1y': 366,
};

const TRADING_DAY_SLICE = {
  today: 1,
  '1td': 1,
  '5td': 5,
  '20td': 20,
  '60td': 60,
};

function sanitizeSymbol(raw) {
  return String(raw || '').trim().toUpperCase();
}

function normalizeBar(row, timespan) {
  const t = Number(row?.t);
  const o = Number(row?.o);
  const h = Number(row?.h);
  const l = Number(row?.l);
  const c = Number(row?.c);
  const v = Number(row?.v ?? 0);
  const n = Number(row?.n ?? 0);
  if (!Number.isFinite(t) || !Number.isFinite(o) || !Number.isFinite(h) || !Number.isFinite(l) || !Number.isFinite(c)) {
    return null;
  }
  const tradingDate =
    timespan === 'day' || timespan === 'week'
      ? getDailyBarTradingDate(t)
      : getNyDateString(t);
  return {
    t,
    tradingDate,
    o,
    h,
    l,
    c,
    v: Number.isFinite(v) ? v : 0,
    n: Number.isFinite(n) ? n : 0,
  };
}

function sliceLastTradingDays(bars, count) {
  if (!count || bars.length === 0) return bars;
  const distinctDates = [];
  let prev = '';
  for (let i = 0; i < bars.length; i++) {
    const d = bars[i].tradingDate;
    if (d !== prev) {
      if (distinctDates.length === 0 || distinctDates[distinctDates.length - 1] !== d) {
        distinctDates.push(d);
      }
      prev = d;
    }
  }
  if (distinctDates.length <= count) return bars;
  const keepSet = new Set(distinctDates.slice(distinctDates.length - count));
  return bars.filter((b) => keepSet.has(b.tradingDate));
}

function buildValidatedNextUrl(rawNextUrl) {
  if (typeof rawNextUrl !== 'string' || !rawNextUrl.trim()) return null;
  try {
    const parsed = new URL(rawNextUrl);
    if (parsed.origin !== MASSIVE_API_ORIGIN) return null;
    parsed.searchParams.delete('apiKey');
    return parsed.toString();
  } catch {
    return null;
  }
}

/**
 * Direct Massive REST API client used strictly in Live mode.
 *
 * @param {{
 *   apiKey?: string;
 *   fetchImpl?: typeof fetch;
 *   nowImpl?: () => number;
 *   timeoutMs?: number;
 * }} [options]
 */
export function createMassiveClient(options = {}) {
  const defaultApiKey = String(options.apiKey ?? process.env.MASSIVE_API_KEY ?? '').trim();
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const nowImpl = options.nowImpl ?? (() => Date.now());
  const timeoutMs = Number.isFinite(options.timeoutMs) ? options.timeoutMs : 10_000;

  async function fetchLiveBars({
    symbol,
    preset = DEFAULT_PRESET,
    from = '',
    to = '',
    adjusted = true,
    extendedHours = false,
    apiKeyOverride = '',
  }) {
    const cleanSym = sanitizeSymbol(symbol);
    if (!SYMBOL_RE.test(cleanSym)) {
      return {
        ok: false,
        status: 400,
        message: 'Enter a valid ticker symbol (1–20 characters).',
      };
    }

    const cleanPreset = isValidPreset(preset) ? preset : DEFAULT_PRESET;
    const apiKey = String(apiKeyOverride || defaultApiKey).trim();
    if (!apiKey) {
      return {
        ok: false,
        status: 401,
        message: 'MASSIVE_API_KEY is not configured on the server.',
      };
    }

    const todayEt = getNyDateString(nowImpl());
    let queryFrom = '';
    let queryTo = todayEt;
    let estTradingDays = 60;

    if (cleanPreset === 'custom') {
      const cleanFrom = String(from || '').trim();
      const cleanTo = String(to || '').trim() || todayEt;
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
      queryFrom = cleanFrom;
      queryTo = cleanTo;
      estTradingDays = Math.max(1, estimateTradingDays(queryFrom, queryTo));
    } else {
      const backDays = LOOKBACK_CAL_DAYS[cleanPreset] ?? 115;
      queryFrom = addCalendarDays(todayEt, -backDays);
      queryTo = todayEt;
      estTradingDays = backDays === 0 ? 1 : estimateTradingDays(queryFrom, queryTo);
    }

    const barSpec = resolveBarSpec({ preset: cleanPreset, tradingDayCount: estTradingDays });
    const encSym = encodeURIComponent(cleanSym);
    const adjustedStr = adjusted ? 'true' : 'false';

    let nextUrl = `${MASSIVE_API_ORIGIN}/v2/aggs/ticker/${encSym}/range/${barSpec.multiplier}/${barSpec.timespan}/${queryFrom}/${queryTo}?adjusted=${adjustedStr}&sort=asc&limit=50000`;
    const rawResults = [];
    let pages = 0;

    try {
      while (nextUrl && pages < MAX_PAGES) {
        pages++;
        const resp = await fetchImpl(nextUrl, {
          headers: {
            Authorization: `Bearer ${apiKey}`,
            Accept: 'application/json',
          },
          signal: AbortSignal.timeout(timeoutMs),
        });

        let body = null;
        try {
          body = await resp.json();
        } catch {
          body = null;
        }

        if (!resp.ok) {
          const msg =
            body?.error ||
            body?.message ||
            (resp.status === 401
              ? 'Massive API key unauthorized (401).'
              : resp.status === 403
                ? 'Massive API plan does not allow this request (403).'
                : resp.status === 429
                  ? 'Massive API rate limit reached (429). Retry shortly.'
                  : `Massive API error (HTTP ${resp.status}).`);
          return {
            ok: false,
            status: resp.status,
            message: msg,
          };
        }

        if (Array.isArray(body?.results)) {
          for (let i = 0; i < body.results.length; i++) {
            rawResults.push(body.results[i]);
          }
        }
        nextUrl = buildValidatedNextUrl(body?.next_url);
      }
    } catch (err) {
      return {
        ok: false,
        status: 502,
        message: `Massive API request failed: ${err?.message || String(err)}`,
      };
    }

    let bars = [];
    for (let i = 0; i < rawResults.length; i++) {
      const normalized = normalizeBar(rawResults[i], barSpec.timespan);
      if (normalized) bars.push(normalized);
    }
    bars.sort((a, b) => a.t - b.t);

    let extendedFallback = false;
    if (barSpec.timespan === 'minute' && !extendedHours && bars.length > 0) {
      const rthBars = bars.filter((b) => isNyRthTimestamp(b.t));
      if (rthBars.length > 0) {
        bars = rthBars;
      } else if (cleanPreset === 'today') {
        extendedFallback = true;
      } else {
        bars = rthBars;
      }
    }

    const sliceCount = TRADING_DAY_SLICE[cleanPreset];
    if (sliceCount) {
      bars = sliceLastTradingDays(bars, sliceCount);
    }

    const summary = computePeriodSummary(bars);
    const fromDate = bars.length > 0 ? bars[0].tradingDate : queryFrom;
    const toDate = bars.length > 0 ? bars[bars.length - 1].tradingDate : queryTo;

    return {
      ok: true,
      mode: 'live',
      symbol: cleanSym,
      preset: cleanPreset,
      barSize: barSpec.barSize,
      multiplier: barSpec.multiplier,
      timespan: barSpec.timespan,
      bucketSec: barSpec.bucketSec,
      adjusted: Boolean(adjusted),
      extendedHours: Boolean(extendedHours),
      extendedFallback,
      fallbackToDaily: false,
      fromDate,
      toDate,
      tradingDays: summary.tradingDays,
      periodHigh: summary.periodHigh,
      periodLow: summary.periodLow,
      totalVolume: summary.totalVolume,
      bars,
    };
  }

  return {
    hasApiKey: Boolean(defaultApiKey),
    fetchLiveBars,
  };
}
