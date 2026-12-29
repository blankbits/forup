import {
  addCalendarDays,
  BAR_SIZES,
  computePeriodSummary,
  DEFAULT_PRESET,
  estimateTradingDays,
  getDailyBarTradingDate,
  getMaxTradingDaysForBarSize,
  getNyDateString,
  isNyRthBar,
  isValidBarSize,
  isValidDateString,
  isValidPreset,
  resolveBarSpec,
} from './barScaling.js';

const SYMBOL_RE = /^[A-Z0-9.:/_-]{1,20}$/;
const MAX_PAGES = 5;
const DEFAULT_MASSIVE_API_ORIGIN = 'https://api.massive.com';

const LOOKBACK_CAL_DAYS = {
  today: 0,
  '1td': 10,
  '5td': 18,
  '20td': 45,
  '60td': 115,
  '1y': 366,
};

const PRESET_NOMINAL_TRADING_DAYS = {
  today: 1,
  '1td': 1,
  '5td': 5,
  '20td': 20,
  '60td': 60,
  '1y': 252,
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

function buildValidatedNextUrl(rawNextUrl, allowedOrigin) {
  if (typeof rawNextUrl !== 'string' || !rawNextUrl.trim()) return null;
  try {
    const parsed = new URL(rawNextUrl);
    if (parsed.origin !== allowedOrigin) return null;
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
 *   baseUrl?: string;
 *   fetchImpl?: typeof fetch;
 *   nowImpl?: () => number;
 *   timeoutMs?: number;
 * }} [options]
 */
export function createMassiveClient(options = {}) {
  const defaultApiKey = String(options.apiKey ?? process.env.MASSIVE_API_KEY ?? '').trim();
  const apiOrigin = String(
    options.baseUrl ?? process.env.MASSIVE_API_BASE_URL ?? DEFAULT_MASSIVE_API_ORIGIN
  )
    .trim()
    .replace(/\/+$/, '');
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const nowImpl = options.nowImpl ?? (() => Date.now());
  const timeoutMs = Number.isFinite(options.timeoutMs) ? options.timeoutMs : 10_000;

  async function fetchLiveBars({
    symbol,
    preset = DEFAULT_PRESET,
    barSize = '',
    from = '',
    to = '',
    adjusted = true,
    extendedHours = false,
    signal,
  }) {
    const cleanSym = sanitizeSymbol(symbol);
    if (!SYMBOL_RE.test(cleanSym)) {
      return {
        ok: false,
        status: 400,
        message: 'Enter a valid ticker symbol (1–20 characters).',
      };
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

    const apiKey = String(defaultApiKey).trim();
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
      estTradingDays = PRESET_NOMINAL_TRADING_DAYS[cleanPreset] ?? 60;
    }

    const barSpec = resolveBarSpec({
      preset: cleanPreset,
      tradingDayCount: estTradingDays,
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
      const maxDays = getMaxTradingDaysForBarSize(barSpec.barSize, 'live');
      if (maxDays !== null && estTradingDays > maxDays) {
        return {
          ok: false,
          status: 400,
          message: `${barSpec.barSize} bars support up to ${maxDays} trading days in Live mode (requested ~${estTradingDays}td). Choose a larger bar size or shorter range.`,
        };
      }
    }

    const encSym = encodeURIComponent(cleanSym);
    const adjustedStr = adjusted ? 'true' : 'false';

    let nextUrl = `${apiOrigin}/v2/aggs/ticker/${encSym}/range/${barSpec.multiplier}/${barSpec.timespan}/${queryFrom}/${queryTo}?adjusted=${adjustedStr}&sort=asc&limit=50000`;
    const allowedOrigin = new URL(apiOrigin).origin;
    const rawResults = [];
    let pages = 0;

    try {
      while (nextUrl && pages < MAX_PAGES) {
        pages++;
        const timeoutSig = AbortSignal.timeout(timeoutMs);
        const fetchSignal = signal ? AbortSignal.any([signal, timeoutSig]) : timeoutSig;
        const resp = await fetchImpl(nextUrl, {
          headers: {
            Authorization: `Bearer ${apiKey}`,
            Accept: 'application/json',
          },
          signal: fetchSignal,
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
        nextUrl = buildValidatedNextUrl(body?.next_url, allowedOrigin);
      }
    } catch (err) {
      return {
        ok: false,
        status: 502,
        message: 'Massive API request failed. Retry shortly.',
      };
    }
    const truncated = Boolean(nextUrl);

    let bars = [];
    for (let i = 0; i < rawResults.length; i++) {
      const normalized = normalizeBar(rawResults[i], barSpec.timespan);
      if (normalized) bars.push(normalized);
    }
    bars.sort((a, b) => a.t - b.t);

    const isIntraday = barSpec.timespan === 'minute' || barSpec.timespan === 'hour';
    let extendedFallback = false;
    if (isIntraday && !extendedHours && bars.length > 0) {
      const rthBars = bars.filter((b) => isNyRthBar(b.t, barSpec.bucketSec));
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
      truncated,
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
