import type { BarTimespan, OhlcvBar } from '../types/chart';
import { getNyDateString } from './chartMath';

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
  c?: number;
  v?: number;
}

const nyHmFmt = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

function isNyRth(epochMs: number, bucketSec = 60): boolean {
  const parts = nyHmFmt.formatToParts(new Date(epochMs));
  let hour = 0;
  let minute = 0;
  for (const p of parts) {
    if (p.type === 'hour') hour = p.value === '24' ? 0 : Number(p.value);
    else if (p.type === 'minute') minute = Number(p.value);
  }
  const barStartMin = hour * 60 + minute;
  const durationMin = Math.max(1, Math.round(bucketSec / 60));
  return barStartMin < 16 * 60 && barStartMin + durationMin > 9 * 60 + 30;
}

function getMondayWeekStart(tradingDate: string): string {
  const [y, m, d] = tradingDate.split('-').map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  const dow = dt.getUTCDay(); // 0=Sun, 1=Mon, ...
  const diffToMon = dow === 0 ? -6 : 1 - dow;
  dt.setUTCDate(dt.getUTCDate() + diffToMon);
  return dt.toISOString().slice(0, 10);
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
    if (!options.extendedHours && !isNyRth(ts, 60)) {
      return bars as OhlcvBar[];
    }

    const tradingDate = getNyDateString(ts);
    const next = bars.slice();

    if (isDailyOrWeekly) {
      const last = next[next.length - 1];
      if (options.timespan === 'day') {
        if (last && last.tradingDate === tradingDate) {
          next[next.length - 1] = {
            ...last,
            h: Math.max(last.h, price),
            l: Math.min(last.l, price),
            c: price,
            v: last.v + (Number.isFinite(size) ? size : 0),
            n: last.n + 1,
          };
          return next;
        }
        if (!last || tradingDate > last.tradingDate) {
          const [y, m, d] = tradingDate.split('-').map(Number);
          next.push({
            t: Date.UTC(y, m - 1, d),
            tradingDate,
            o: price,
            h: price,
            l: price,
            c: price,
            v: Number.isFinite(size) ? size : 0,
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
        next[next.length - 1] = {
          ...last,
          h: Math.max(last.h, price),
          l: Math.min(last.l, price),
          c: price,
          v: last.v + (Number.isFinite(size) ? size : 0),
          n: last.n + 1,
        };
        return next;
      }
      if (!last || tradeWeekStart > lastWeekStart) {
        const [y, m, d] = tradingDate.split('-').map(Number);
        next.push({
          t: Date.UTC(y, m - 1, d),
          tradingDate,
          o: price,
          h: price,
          l: price,
          c: price,
          v: Number.isFinite(size) ? size : 0,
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
      next[next.length - 1] = {
        ...last,
        h: Math.max(last.h, price),
        l: Math.min(last.l, price),
        c: price,
        v: last.v + (Number.isFinite(size) ? size : 0),
        n: last.n + 1,
      };
      return next;
    }
    if (!last || bucketStart > last.t) {
      next.push({
        t: bucketStart,
        tradingDate,
        o: price,
        h: price,
        l: price,
        c: price,
        v: Number.isFinite(size) ? size : 0,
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
    if (last && last.t === bucketStart) {
      next[next.length - 1] = newBar;
      return next;
    }
    if (!last || bucketStart > last.t) {
      next.push(newBar);
      return next;
    }
  }

  return bars as OhlcvBar[];
}
