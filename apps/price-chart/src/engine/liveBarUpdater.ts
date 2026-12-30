import type { BarTimespan, OhlcvBar } from '../types/chart';
import { isNyRthBar } from '../../barScaling.js';
import { getIsoMondayDate, getNyDateString } from 'forup-node-lake/browser';

export interface MassiveLiveEvent {
  ev?: string;
  sym?: string;
  /** Trade price */
  p?: number;
  /** Trade size (T) or agg start timestamp in ms (AM) */
  s?: number;
  /** Trade timestamp in ms (T) or agg end/fallback timestamp in ms (AM) */
  t?: number;
  /** Agg end timestamp in ms (AM) */
  e?: number;
  /** Agg OHLCV fields */
  o?: number;
  h?: number;
  l?: number;
  c?: number | number[];
  v?: number;
}

const isNyRth = isNyRthBar;
const getMondayWeekStart = getIsoMondayDate;
// Aligned with derived-market-data bars.py CTA/UTP SIP condition filters.
const BASE_EXCLUDED_TRADE_CONDITIONS = new Set([15, 16, 38, 42, 43, 44, 46, 48, 49, 50, 51, 54]);
const PRICE_EXCLUDED_TRADE_CONDITIONS = new Set([
  2, 5, 7, 10, 12, 13, 20, 21, 22, 29, 30, 32, 33, 35, 37, 52, 53,
]);
const FORM_T_CONDITION = 12;

function classifyTradeCondition(
  event: MassiveLiveEvent,
  extendedHours: boolean,
  inRth: boolean
): 'eligible' | 'odd_lot' | 'skip' {
  if (!Array.isArray(event.c)) return 'eligible';
  let volumeOnly = false;
  for (let i = 0; i < event.c.length; i++) {
    const code = Number(event.c[i]);
    if (BASE_EXCLUDED_TRADE_CONDITIONS.has(code)) {
      return 'skip';
    }
    if (code === FORM_T_CONDITION) {
      if (inRth || !extendedHours) return 'skip';
    } else if (code === 37) {
      volumeOnly = true;
    } else if (PRICE_EXCLUDED_TRADE_CONDITIONS.has(code)) {
      return 'skip';
    }
  }
  return volumeOnly ? 'odd_lot' : 'eligible';
}

/**
 * Fold a live Massive WebSocket `T` (trade) or `AM` (minute aggregate) event
 * into the active chart bars array without mutating inputs.
 */
export function applyLiveEventToBars(
  bars: ReadonlyArray<OhlcvBar>,
  event: MassiveLiveEvent,
  options: {
    symbol: string;
    timespan: BarTimespan;
    bucketSec: number;
    extendedHours: boolean;
  }
): OhlcvBar[] {
  const evType = typeof event.ev === 'string' ? event.ev.toUpperCase() : '';
  const sym = typeof event.sym === 'string' ? event.sym.toUpperCase() : '';
  if (!sym || sym !== options.symbol.toUpperCase()) return bars as OhlcvBar[];
  if (evType !== 'T' && evType !== 'AM') return bars as OhlcvBar[];

  const isDailyOrWeekly = options.timespan === 'day' || options.timespan === 'week';

  if (evType === 'T') {
    const price = Number(event.p);
    const size = Number(event.s ?? 0);
    const ts = Number(event.t);
    if (!Number.isFinite(price) || price <= 0 || !Number.isFinite(ts) || ts <= 0) {
      return bars as OhlcvBar[];
    }
    const inRth = isNyRth(ts, 60);
    if (!options.extendedHours && !inRth) {
      return bars as OhlcvBar[];
    }
    const tradeKind = classifyTradeCondition(event, options.extendedHours, inRth);
    if (tradeKind === 'skip') {
      return bars as OhlcvBar[];
    }
    const oddLotOnly = tradeKind === 'odd_lot';
    const addVol = Number.isFinite(size) ? size : 0;

    const tradingDate = getNyDateString(ts);
    const next = bars.slice();

    if (isDailyOrWeekly) {
      const last = next[next.length - 1];
      if (options.timespan === 'day') {
        if (last && last.tradingDate === tradingDate) {
          next[next.length - 1] = oddLotOnly
            ? { ...last, v: last.v + addVol, n: last.n + 1 }
            : {
                ...last,
                h: Math.max(last.h, price),
                l: Math.min(last.l, price),
                c: price,
                v: last.v + addVol,
                n: last.n + 1,
              };
          return next;
        }
        if (oddLotOnly) return bars as OhlcvBar[];
        if (!last || tradingDate > last.tradingDate) {
          const [y, m, d] = tradingDate.split('-').map(Number);
          next.push({
            t: Date.UTC(y, m - 1, d),
            tradingDate,
            o: price,
            h: price,
            l: price,
            c: price,
            v: addVol,
            n: 1,
          });
          return next;
        }
        return bars as OhlcvBar[];
      }

      // Weekly (1W): roll over cleanly on Monday week-start
      const tradeWeekStart = getMondayWeekStart(tradingDate);
      const lastWeekStart = last ? getMondayWeekStart(last.tradingDate) : '';
      if (last && tradeWeekStart === lastWeekStart && tradingDate >= last.tradingDate) {
        next[next.length - 1] = oddLotOnly
          ? { ...last, v: last.v + addVol, n: last.n + 1 }
          : {
              ...last,
              h: Math.max(last.h, price),
              l: Math.min(last.l, price),
              c: price,
              v: last.v + addVol,
              n: last.n + 1,
            };
        return next;
      }
      if (oddLotOnly) return bars as OhlcvBar[];
      if (!last || tradeWeekStart > lastWeekStart) {
        const [y, m, d] = tradingDate.split('-').map(Number);
        next.push({
          t: Date.UTC(y, m - 1, d),
          tradingDate,
          o: price,
          h: price,
          l: price,
          c: price,
          v: addVol,
          n: 1,
        });
        return next;
      }
      return bars as OhlcvBar[];
    }

    const bucketMs = Math.max(60, options.bucketSec) * 1000;
    const bucketStart = Math.floor(ts / bucketMs) * bucketMs;
    const last = next[next.length - 1];
    if (last && last.t === bucketStart) {
      next[next.length - 1] = oddLotOnly
        ? { ...last, v: last.v + addVol, n: last.n + 1 }
        : {
            ...last,
            h: Math.max(last.h, price),
            l: Math.min(last.l, price),
            c: price,
            v: last.v + addVol,
            n: last.n + 1,
          };
      return next;
    }
    if (oddLotOnly) return bars as OhlcvBar[];
    if (!last || bucketStart > last.t) {
      next.push({
        t: bucketStart,
        tradingDate,
        o: price,
        h: price,
        l: price,
        c: price,
        v: addVol,
        n: 1,
      });
      return next;
    }
    return bars as OhlcvBar[];
  }

  // AM (1-minute completed aggregate) — authoritative for 1m bars
  if (evType === 'AM' && !isDailyOrWeekly && options.bucketSec === 60) {
    const startMs = Number(event.s ?? event.t);
    const o = Number(event.o);
    const h = Number(event.h);
    const l = Number(event.l);
    const c = Number(event.c);
    const v = Number(event.v ?? 0);
    if (
      !Number.isFinite(startMs) ||
      !Number.isFinite(o) ||
      !Number.isFinite(h) ||
      !Number.isFinite(l) ||
      !Number.isFinite(c)
    ) {
      return bars as OhlcvBar[];
    }
    const bucketStart = Math.floor(startMs / 60_000) * 60_000;
    if (!options.extendedHours && !isNyRth(bucketStart)) {
      return bars as OhlcvBar[];
    }
    const tradingDate = getNyDateString(bucketStart);
    const newBar: OhlcvBar = {
      t: bucketStart,
      tradingDate,
      o,
      h,
      l,
      c,
      v: Number.isFinite(v) ? v : 0,
      n: 1,
    };
    const next = bars.slice();
    const scanStart = Math.max(0, next.length - 10);
    for (let i = next.length - 1; i >= scanStart; i--) {
      if (next[i].t === bucketStart) {
        next[i] = {
          ...newBar,
          n: next[i].n > 0 ? next[i].n : newBar.n,
        };
        return next;
      }
      if (next[i].t < bucketStart) {
        next.splice(i + 1, 0, newBar);
        return next;
      }
    }
    const last = next[next.length - 1];
    if (!last || bucketStart > last.t) {
      next.push(newBar);
      return next;
    }
    // Older than the last 10 bars (or older than bars[0] when length <= 10).
    let insertIdx = 0;
    for (let i = scanStart - 1; i >= 0; i--) {
      if (next[i].t === bucketStart) {
        next[i] = {
          ...newBar,
          n: next[i].n > 0 ? next[i].n : newBar.n,
        };
        return next;
      }
      if (next[i].t < bucketStart) {
        insertIdx = i + 1;
        break;
      }
      insertIdx = i;
    }
    next.splice(insertIdx, 0, newBar);
    return next;
  }

  return bars as OhlcvBar[];
}
