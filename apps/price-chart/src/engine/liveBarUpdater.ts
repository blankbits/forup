import type { BarTimespan, OhlcvBar, ViewRange } from '../types/chart';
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
    const last = next[next.length - 1];
    if (!last || bucketStart > last.t) {
      next.push(newBar);
      return next;
    }
    if (last.t === bucketStart) {
      next[next.length - 1] = {
        ...newBar,
        n: last.n > 0 ? last.n : newBar.n,
      };
      return next;
    }
    let i = next.length - 2;
    while (i >= 0 && next[i].t > bucketStart) {
      i -= 1;
    }
    if (i >= 0 && next[i].t === bucketStart) {
      next[i] = {
        ...newBar,
        n: next[i].n > 0 ? next[i].n : newBar.n,
      };
      return next;
    }
    next.splice(i + 1, 0, newBar);
    return next;
  }

  return bars as OhlcvBar[];
}

/**
 * Merge a silent REST backfill snapshot with live WS events buffered while
 * the request was in flight. Completed `AM` bars are always reconciled (since
 * they are authoritative and idempotent); raw `T` trades are only replayed if
 * they arrived at or after `backfillStartedAtMs` to avoid double-counting.
 */
export function mergeBackfillBars(
  fetchedBars: ReadonlyArray<OhlcvBar>,
  bufferedEvents: ReadonlyArray<MassiveLiveEvent>,
  options: {
    symbol: string;
    timespan: BarTimespan;
    bucketSec: number;
    extendedHours: boolean;
  },
  backfillStartedAtMs: number
): OhlcvBar[] {
  let merged: OhlcvBar[] = fetchedBars.slice();
  for (let i = 0; i < bufferedEvents.length; i++) {
    const ev = bufferedEvents[i];
    const evType = typeof ev?.ev === 'string' ? ev.ev.toUpperCase() : '';
    if (evType === 'AM') {
      merged = applyLiveEventToBars(merged, ev, options);
    } else if (evType === 'T') {
      const ts = Number(ev.t);
      if (Number.isFinite(ts) && ts >= backfillStartedAtMs) {
        merged = applyLiveEventToBars(merged, ev, options);
      }
    }
  }
  return merged;
}

/**
 * Recompute the visible index range after a backfill replaces `bars`.
 * When `followTail` is active, expand to the full bar range; when zoomed,
 * anchor to the previous visible timestamp window so the viewport stays put.
 */
export function reconcileViewRangeAfterBackfill(
  prevBars: ReadonlyArray<OhlcvBar>,
  nextBars: ReadonlyArray<OhlcvBar>,
  prevRange: ViewRange,
  followTail: boolean
): ViewRange {
  if (nextBars.length === 0) {
    return { startIndex: 0, endIndex: 0 };
  }
  if (followTail || prevBars.length === 0) {
    return { startIndex: 0, endIndex: nextBars.length - 1 };
  }

  const prevStartIdx = Math.max(0, Math.min(prevRange.startIndex, prevBars.length - 1));
  const prevEndIdx = Math.max(prevStartIdx, Math.min(prevRange.endIndex, prevBars.length - 1));
  const prevStartT = prevBars[prevStartIdx].t;
  const prevEndT = prevBars[prevEndIdx].t;

  let startIndex = nextBars.findIndex((b) => b.t >= prevStartT);
  if (startIndex === -1) {
    startIndex = nextBars.length - 1;
  }

  let endIndex = -1;
  for (let i = nextBars.length - 1; i >= 0; i--) {
    if (nextBars[i].t <= prevEndT) {
      endIndex = i;
      break;
    }
  }
  if (endIndex === -1) {
    endIndex = 0;
  }

  if (startIndex > endIndex) {
    startIndex = endIndex;
  }
  return { startIndex, endIndex };
}
