import {
  ROW_FLAG_BEST_ASK,
  ROW_FLAG_BEST_BID,
  ROW_FLAG_GHOST_ASK,
  ROW_FLAG_GHOST_BID,
  ROW_FLAG_HIGH,
  ROW_FLAG_LAST_TRADE,
  ROW_FLAG_LOW,
  ROW_FLAG_OPEN,
  ROW_FLAG_POC,
  ROW_FLAG_VWAP,
  ROW_STRIDE,
  type InstrumentSpec,
  type LadderFrameHeader,
  type NormalizedDepthUpdate,
  type NormalizedQuote,
  type NormalizedTrade,
  type TimeSalesPrint,
  type VapTuple,
} from '../types/market';
import {
  groupTickCeil,
  groupTickFloor,
  groupTickNearest,
  priceToTick,
  tickToPrice,
} from './priceUtils';

interface DepthEntry {
  size: number;
  orderCount: number;
  exchange: number;
  updatedMs: number;
  isGhost: boolean;
}

interface VapEntry {
  buyVol: number;
  sellVol: number;
  baseVol: number;
}

interface FlashEntry {
  /** Signed intensity in [-1, 1]: positive = bid/buy flash, negative = ask/sell flash */
  value: number;
  updatedMs: number;
}

const GHOST_TTL_MS = 18_000;
const FLASH_HALF_LIFE_MS = 260;
const MAX_PRINTS = 100;

/**
 * Asset-class-agnostic high-frequency Order Book & Volume Profile Engine.
 * Indexed exclusively by exact integer ticks to eliminate floating-point drift.
 */
export class OrderBookEngine {
  readonly spec: InstrumentSpec;

  private bids = new Map<number, DepthEntry>();
  private asks = new Map<number, DepthEntry>();
  private vap = new Map<number, VapEntry>();
  private flashes = new Map<number, FlashEntry>();

  bestBidTick = -1;
  bestAskTick = -1;
  bestBidExchange = 0;
  bestAskExchange = 0;

  lastPrice = 0;
  lastTick = -1;
  lastSize = 0;
  lastSide: -1 | 0 | 1 = 0;

  openPrice = 0;
  highPrice = 0;
  lowPrice = 0;
  totalVolume = 0;
  notionalSum = 0;
  hasFullSessionStats = false;
  hasFullSessionVap = false;
  vapBackfilling = false;
  pocTick = -1;
  pocVolume = 0;

  isL1Only = true;
  seq = 0;
  lastEventTimestampMs = 0;
  wireLatencyMs = 0;

  private printId = 0;
  private prints: TimeSalesPrint[] = [];

  constructor(spec: InstrumentSpec) {
    this.spec = spec;
  }

  resetBook(): void {
    this.bids.clear();
    this.asks.clear();
    this.flashes.clear();
    this.bestBidTick = -1;
    this.bestAskTick = -1;
  }

  resetSession(): void {
    this.vap.clear();
    this.openPrice = this.lastPrice;
    this.highPrice = this.lastPrice;
    this.lowPrice = this.lastPrice;
    this.totalVolume = 0;
    this.notionalSum = 0;
    this.hasFullSessionStats = false;
    this.hasFullSessionVap = false;
    this.vapBackfilling = false;
    this.pocTick = -1;
    this.pocVolume = 0;
    this.prints = [];
  }

  /** Reset both order book depth and session stats/prints cleanly (e.g., mode switch or replay reload). */
  resetAll(): void {
    this.resetBook();
    this.bestBidExchange = 0;
    this.bestAskExchange = 0;
    this.lastPrice = 0;
    this.lastTick = -1;
    this.lastSize = 0;
    this.lastSide = 0;
    this.lastEventTimestampMs = 0;
    this.wireLatencyMs = 0;
    this.resetSession();
    this.openPrice = 0;
    this.highPrice = 0;
    this.lowPrice = 0;
  }

  /**
   * Seed the order book, session stats, VAP, and Time & Sales from a REST bootstrap snapshot
   * so live ladders display immediate prices, volume, and recent prints before the next WS tick.
   */
  applyBootstrap(data: {
    sessionComplete?: boolean;
    vapComplete?: boolean;
    vapBackfilling?: boolean;
    sessionVap?: VapTuple[];
    session?: {
      open?: number;
      high?: number;
      low?: number;
      volume?: number;
      vwap?: number;
    } | null;
    quote?: NormalizedQuote | null;
    trades?: NormalizedTrade[];
  }): void {
    const s = data.session;
    const complete =
      data.sessionComplete !== undefined
        ? Boolean(data.sessionComplete)
        : Boolean(
            s &&
              ((s.open ?? 0) > 0 ||
                (s.high ?? 0) > 0 ||
                (s.low ?? 0) > 0 ||
                (s.volume ?? 0) > 0)
          );
    this.hasFullSessionStats = complete;

    if (complete && s) {
      if (s.open && s.open > 0) this.openPrice = s.open;
      if (s.high && s.high > 0) this.highPrice = s.high;
      if (s.low && s.low > 0) this.lowPrice = s.low;
    }

    // Parse causal session VAP target before replaying bootstrap trades so replayed
    // Time & Sales prints carry exact cumulative VAP with zero double-counting.
    const bootstrapTradeVolByTick = new Map<number, number>();
    const targetVapByTick = new Map<
      number,
      { buyVol: number; sellVol: number; baseVol: number; hasSplit: boolean }
    >();

    if (Array.isArray(data.sessionVap) && data.sessionVap.length > 0) {
      if (Array.isArray(data.trades)) {
        for (let i = 0; i < data.trades.length; i++) {
          const t = data.trades[i];
          if (t && t.price > 0 && t.size > 0) {
            const tk = priceToTick(t.price, this.spec.tickSize);
            bootstrapTradeVolByTick.set(tk, (bootstrapTradeVolByTick.get(tk) ?? 0) + t.size);
          }
        }
      }

      for (let i = 0; i < data.sessionVap.length; i++) {
        const entry = data.sessionVap[i];
        if (!entry) continue;
        const price = Number(entry[0]);
        if (!(price > 0)) continue;
        const tk = priceToTick(price, this.spec.tickSize);

        let target = targetVapByTick.get(tk);
        if (!target) {
          target = { buyVol: 0, sellVol: 0, baseVol: 0, hasSplit: false };
        }

        if (entry.length >= 3) {
          const buy = Math.max(0, Number(entry[1]) || 0);
          const sell = Math.max(0, Number(entry[2]) || 0);
          if (buy + sell <= 0) continue;
          target.buyVol += buy;
          target.sellVol += sell;
          target.hasSplit = true;
        } else {
          const vol = Math.max(0, Number(entry[1]) || 0);
          if (vol <= 0) continue;
          target.baseVol += vol;
        }
        targetVapByTick.set(tk, target);
      }

      for (const [tk, target] of targetVapByTick.entries()) {
        const targetTotal = target.buyVol + target.sellVol + target.baseVol;
        const alreadyInReplay = bootstrapTradeVolByTick.get(tk) ?? 0;
        const baseDelta = Math.max(0, targetTotal - alreadyInReplay);
        if (baseDelta <= 0) continue;
        let v = this.vap.get(tk);
        if (!v) {
          v = { buyVol: 0, sellVol: 0, baseVol: 0 };
          this.vap.set(tk, v);
        }
        v.baseVol += baseDelta;
      }
    }

    // Apply initial quote first so Lee-Ready trade side inference uses the real BBO
    if (data.quote) {
      this.applyQuote(data.quote);
    }

    if (Array.isArray(data.trades) && data.trades.length > 0) {
      for (let i = 0; i < data.trades.length; i++) {
        this.applyTrade(data.trades[i]);
      }
    }

    // Reconcile causal buy/sell split after replay so replayed bootstrap trades classified
    // against the t0 quote do not drift from the authoritative DuckDB causal split.
    for (const [tk, target] of targetVapByTick.entries()) {
      if (!target.hasSplit) continue;
      const targetTotal = target.buyVol + target.sellVol + target.baseVol;
      if ((bootstrapTradeVolByTick.get(tk) ?? 0) <= targetTotal) {
        this.vap.set(tk, {
          buyVol: target.buyVol,
          sellVol: target.sellVol,
          baseVol: target.baseVol,
        });
      }
    }

    this.recomputePoc();
    this.vapBackfilling = Boolean(data.vapBackfilling);
    this.hasFullSessionVap =
      Boolean(data.vapComplete) ||
      (Array.isArray(data.sessionVap) && data.sessionVap.length > 0 && !this.vapBackfilling);

    // Preserve official full-session volume & VWAP when larger than the replayed recent prints
    if (complete && s && s.volume && s.volume > this.totalVolume) {
      this.totalVolume = s.volume;
      if (s.vwap && s.vwap > 0) {
        this.notionalSum = s.vwap * s.volume;
      }
    }
    if (complete && s) {
      if (s.high && s.high > this.highPrice) this.highPrice = s.high;
      if (s.low && s.low > 0 && (this.lowPrice === 0 || s.low < this.lowPrice)) {
        this.lowPrice = s.low;
      }
      if (s.open && s.open > 0 && this.openPrice === 0) {
        this.openPrice = s.open;
      }
    }
  }

  /**
   * Merge exact session VAP backfill entries into the live engine, updating POC and
   * adjusting existing Time & Sales cumAtPrice values with zero double-counting.
   */
  mergeSessionVap(entries: VapTuple[], complete = true): void {
    const deltaByTick = new Map<number, { buy: number; sell: number; base: number }>();
    if (Array.isArray(entries)) {
      for (let i = 0; i < entries.length; i++) {
        const entry = entries[i];
        if (!entry) continue;
        const price = Number(entry[0]);
        if (!(price > 0)) continue;
        const tk = priceToTick(price, this.spec.tickSize);

        let d = deltaByTick.get(tk);
        if (!d) {
          d = { buy: 0, sell: 0, base: 0 };
        }
        if (entry.length >= 3) {
          const buy = Math.max(0, Number(entry[1]) || 0);
          const sell = Math.max(0, Number(entry[2]) || 0);
          if (buy + sell <= 0) continue;
          d.buy += buy;
          d.sell += sell;
        } else {
          const vol = Math.max(0, Number(entry[1]) || 0);
          if (vol <= 0) continue;
          d.base += vol;
        }
        deltaByTick.set(tk, d);
      }
    }

    for (const [tk, d] of deltaByTick.entries()) {
      let v = this.vap.get(tk);
      if (!v) {
        v = { buyVol: 0, sellVol: 0, baseVol: 0 };
        this.vap.set(tk, v);
      }
      v.buyVol += d.buy;
      v.sellVol += d.sell;
      v.baseVol += d.base;
    }

    for (let i = 0; i < this.prints.length; i++) {
      const p = this.prints[i];
      const d = deltaByTick.get(priceToTick(p.price, this.spec.tickSize));
      if (d) {
        p.cumAtPrice += d.buy + d.sell + d.base;
      }
    }

    this.recomputePoc();
    this.vapBackfilling = false;
    this.hasFullSessionVap = complete;
  }

  setVapBackfilling(loading: boolean): void {
    this.vapBackfilling = loading;
  }

  /** Apply an L1 NBBO / BBO quote. */
  applyQuote(q: NormalizedQuote): void {
    this.seq++;
    this.isL1Only = true;
    const now = q.receivedAtMs;
    this.lastEventTimestampMs = q.timestampMs;
    const lat = now - q.timestampMs;
    if (lat >= 0 && lat < 30_000) {
      this.wireLatencyMs = this.wireLatencyMs === 0 ? lat : this.wireLatencyMs * 0.85 + lat * 0.15;
    }

    const prevBestBid = this.bestBidTick;
    const prevBestAsk = this.bestAskTick;

    // Demote previous live touch to ghost trail so trader sees recent BBO footprints
    if (prevBestBid >= 0) {
      const old = this.bids.get(prevBestBid);
      if (old && !old.isGhost) {
        old.isGhost = true;
        old.updatedMs = now;
      }
    }
    if (prevBestAsk >= 0) {
      const old = this.asks.get(prevBestAsk);
      if (old && !old.isGhost) {
        old.isGhost = true;
        old.updatedMs = now;
      }
    }

    if (q.bidPrice !== null && q.bidPrice > 0 && q.bidSize > 0) {
      const bTick = priceToTick(q.bidPrice, this.spec.tickSize);
      const existing = this.bids.get(bTick);
      const prevSize = existing && !existing.isGhost ? existing.size : 0;
      const diff = q.bidSize - prevSize;
      this.bids.set(bTick, {
        size: q.bidSize,
        orderCount: 1,
        exchange: q.bidExchange,
        updatedMs: now,
        isGhost: false,
      });
      this.bestBidTick = bTick;
      this.bestBidExchange = q.bidExchange;
      // Remove any stale ghost ask at or below the new bid
      for (const [aTick, aEntry] of this.asks) {
        if (aTick <= bTick && aEntry.isGhost) this.asks.delete(aTick);
      }
      if (bTick !== prevBestBid || diff !== 0) {
        this.flashes.set(bTick, { value: diff >= 0 ? 0.65 : 0.35, updatedMs: now });
      }
    }

    if (q.askPrice !== null && q.askPrice > 0 && q.askSize > 0) {
      const aTick = priceToTick(q.askPrice, this.spec.tickSize);
      const existing = this.asks.get(aTick);
      const prevSize = existing && !existing.isGhost ? existing.size : 0;
      const diff = q.askSize - prevSize;
      this.asks.set(aTick, {
        size: q.askSize,
        orderCount: 1,
        exchange: q.askExchange,
        updatedMs: now,
        isGhost: false,
      });
      this.bestAskTick = aTick;
      this.bestAskExchange = q.askExchange;
      // Remove any stale ghost bid at or above the new ask
      for (const [bTick, bEntry] of this.bids) {
        if (bTick >= aTick && bEntry.isGhost) this.bids.delete(bTick);
      }
      if (aTick !== prevBestAsk || diff !== 0) {
        this.flashes.set(aTick, { value: diff >= 0 ? -0.65 : -0.35, updatedMs: now });
      }
    }

    // Prune expired ghosts periodically
    if ((this.seq & 31) === 0) {
      this.pruneGhosts(now);
    }
  }

  /** Apply a full L2 / Market-by-Price snapshot or incremental depth update. */
  applyDepth(update: NormalizedDepthUpdate): void {
    this.seq++;
    this.isL1Only = false;
    const now = update.receivedAtMs;
    this.lastEventTimestampMs = update.timestampMs;

    if (update.snapshot) {
      const nextBids = new Map<number, DepthEntry>();
      for (let i = 0; i < update.bids.length; i++) {
        const lvl = update.bids[i];
        if (lvl.size <= 0) continue;
        const tick = priceToTick(lvl.price, this.spec.tickSize);
        const prev = this.bids.get(tick);
        const diff = prev ? lvl.size - prev.size : 0;
        nextBids.set(tick, {
          size: lvl.size,
          orderCount: lvl.orderCount ?? 1,
          exchange: 0,
          updatedMs: now,
          isGhost: false,
        });
        if (diff !== 0) {
          this.flashes.set(tick, { value: diff > 0 ? 0.55 : 0.25, updatedMs: now });
        }
      }
      this.bids = nextBids;

      const nextAsks = new Map<number, DepthEntry>();
      for (let i = 0; i < update.asks.length; i++) {
        const lvl = update.asks[i];
        if (lvl.size <= 0) continue;
        const tick = priceToTick(lvl.price, this.spec.tickSize);
        const prev = this.asks.get(tick);
        const diff = prev ? lvl.size - prev.size : 0;
        nextAsks.set(tick, {
          size: lvl.size,
          orderCount: lvl.orderCount ?? 1,
          exchange: 0,
          updatedMs: now,
          isGhost: false,
        });
        if (diff !== 0) {
          this.flashes.set(tick, { value: diff > 0 ? -0.55 : -0.25, updatedMs: now });
        }
      }
      this.asks = nextAsks;
    } else {
      for (let i = 0; i < update.bids.length; i++) {
        const lvl = update.bids[i];
        const tick = priceToTick(lvl.price, this.spec.tickSize);
        if (lvl.size <= 0) {
          this.bids.delete(tick);
        } else {
          const prev = this.bids.get(tick);
          const diff = prev ? lvl.size - prev.size : lvl.size;
          this.bids.set(tick, {
            size: lvl.size,
            orderCount: lvl.orderCount ?? prev?.orderCount ?? 1,
            exchange: 0,
            updatedMs: now,
            isGhost: false,
          });
          if (diff !== 0) {
            this.flashes.set(tick, { value: diff > 0 ? 0.55 : 0.25, updatedMs: now });
          }
        }
      }
      for (let i = 0; i < update.asks.length; i++) {
        const lvl = update.asks[i];
        const tick = priceToTick(lvl.price, this.spec.tickSize);
        if (lvl.size <= 0) {
          this.asks.delete(tick);
        } else {
          const prev = this.asks.get(tick);
          const diff = prev ? lvl.size - prev.size : lvl.size;
          this.asks.set(tick, {
            size: lvl.size,
            orderCount: lvl.orderCount ?? prev?.orderCount ?? 1,
            exchange: 0,
            updatedMs: now,
            isGhost: false,
          });
          if (diff !== 0) {
            this.flashes.set(tick, { value: diff > 0 ? -0.55 : -0.25, updatedMs: now });
          }
        }
      }
    }

    this.recomputeTopOfBook();
  }

  /** Apply an executed trade tick, updating VAP, VWAP, POC, session H/L, and Time & Sales. */
  applyTrade(tr: NormalizedTrade): void {
    this.seq++;
    const now = tr.receivedAtMs;
    this.lastEventTimestampMs = tr.timestampMs;

    const tick = priceToTick(tr.price, this.spec.tickSize);

    // Infer aggressor side via Lee-Ready quote rule when exchange doesn't supply side
    let side: -1 | 0 | 1 = tr.sideHint;
    if (side === 0) {
      if (this.bestAskTick >= 0 && tick >= this.bestAskTick) {
        side = 1; // Lifted the ask
      } else if (this.bestBidTick >= 0 && tick <= this.bestBidTick) {
        side = -1; // Hit the bid
      } else if (this.lastPrice > 0) {
        if (tr.price > this.lastPrice) side = 1;
        else if (tr.price < this.lastPrice) side = -1;
        else side = this.lastSide;
      }
    }

    this.lastPrice = tr.price;
    this.lastTick = tick;
    this.lastSize = tr.size;
    this.lastSide = side;

    if (this.openPrice === 0) this.openPrice = tr.price;
    if (this.highPrice === 0 || tr.price > this.highPrice) this.highPrice = tr.price;
    if (this.lowPrice === 0 || tr.price < this.lowPrice) this.lowPrice = tr.price;

    this.totalVolume += tr.size;
    this.notionalSum += tr.price * tr.size;

    // Update VAP
    let v = this.vap.get(tick);
    if (!v) {
      v = { buyVol: 0, sellVol: 0, baseVol: 0 };
      this.vap.set(tick, v);
    }
    if (side > 0) {
      v.buyVol += tr.size;
    } else if (side < 0) {
      v.sellVol += tr.size;
    } else {
      const buyPart = Number.isInteger(tr.size) ? Math.floor(tr.size / 2) : tr.size / 2;
      v.buyVol += buyPart;
      v.sellVol += tr.size - buyPart;
    }

    const totalAtTick = v.baseVol + v.buyVol + v.sellVol;
    if (totalAtTick > this.pocVolume) {
      this.pocVolume = totalAtTick;
      this.pocTick = tick;
    }

    // Strong flash on trade print
    this.flashes.set(tick, { value: side >= 0 ? 1.0 : -1.0, updatedMs: now });

    // Append to recent Time & Sales ring
    this.prints.unshift({
      id: ++this.printId,
      price: tr.price,
      size: tr.size,
      cumAtPrice: totalAtTick,
      side,
      ...(tr.conditions && tr.conditions.length > 0 ? { conditions: tr.conditions } : {}),
      timestampMs: tr.timestampMs,
      exchange: tr.exchange,
    });
    if (this.prints.length > MAX_PRINTS) {
      this.prints.length = MAX_PRINTS;
    }
  }

  getMidTick(): number {
    if (this.bestBidTick >= 0 && this.bestAskTick >= 0) {
      return Math.round((this.bestBidTick + this.bestAskTick) / 2);
    }
    if (this.lastTick >= 0) return this.lastTick;
    return priceToTick(this.spec.referencePrice, this.spec.tickSize);
  }

  private recomputePoc(): void {
    let bestTick = -1;
    let bestVol = 0;
    for (const [tk, v] of this.vap.entries()) {
      const total = v.baseVol + v.buyVol + v.sellVol;
      if (total > bestVol) {
        bestVol = total;
        bestTick = tk;
      }
    }
    this.pocTick = bestTick;
    this.pocVolume = bestVol;
  }

  private recomputeTopOfBook(): void {
    let bestBid = -1;
    for (const [tick, entry] of this.bids) {
      if (!entry.isGhost && entry.size > 0 && tick > bestBid) {
        bestBid = tick;
      }
    }
    let bestAsk = Number.MAX_SAFE_INTEGER;
    for (const [tick, entry] of this.asks) {
      if (!entry.isGhost && entry.size > 0 && tick < bestAsk) {
        bestAsk = tick;
      }
    }
    this.bestBidTick = bestBid;
    this.bestAskTick = bestAsk === Number.MAX_SAFE_INTEGER ? -1 : bestAsk;
  }

  private pruneGhosts(now: number): void {
    for (const [tick, entry] of this.bids) {
      if (entry.isGhost && now - entry.updatedMs > GHOST_TTL_MS) {
        this.bids.delete(tick);
      }
    }
    for (const [tick, entry] of this.asks) {
      if (entry.isGhost && now - entry.updatedMs > GHOST_TTL_MS) {
        this.asks.delete(tick);
      }
    }
    for (const [tick, fl] of this.flashes) {
      if (now - fl.updatedMs > 1200) {
        this.flashes.delete(tick);
      }
    }
  }

  /**
   * Pack the visible price ladder window into a contiguous Float64Array
   * ready for zero-copy transfer to the main-thread Canvas renderer.
   */
  packFrame(
    ladderId: string,
    centerTick: number,
    rowCount: number,
    groupMult: number,
    showGhostTrail: boolean,
    nowMs: number,
    msgPerSec: number,
    workerProcessUs: number
  ): { header: LadderFrameHeader; rows: Float64Array; recentPrints: TimeSalesPrint[] } {
    const mult = Math.max(1, Math.floor(groupMult));
    const alignedCenter = groupTickNearest(centerTick, mult);
    const half = Math.floor(rowCount / 2);
    const topTick = alignedCenter + half * mult;

    const rows = new Float64Array(rowCount * ROW_STRIDE);

    const bestBidGrouped = this.bestBidTick >= 0 ? groupTickFloor(this.bestBidTick, mult) : -1;
    const bestAskGrouped = this.bestAskTick >= 0 ? groupTickCeil(this.bestAskTick, mult) : -1;
    const lastGrouped = this.lastTick >= 0 ? groupTickNearest(this.lastTick, mult) : -1;
    const pocGrouped = this.pocTick >= 0 ? groupTickNearest(this.pocTick, mult) : -1;
    const hasFull = this.hasFullSessionStats;
    const highGrouped =
      hasFull && this.highPrice > 0
        ? groupTickNearest(priceToTick(this.highPrice, this.spec.tickSize), mult)
        : -1;
    const lowGrouped =
      hasFull && this.lowPrice > 0
        ? groupTickNearest(priceToTick(this.lowPrice, this.spec.tickSize), mult)
        : -1;
    const vwapPrice = hasFull && this.totalVolume > 0 ? this.notionalSum / this.totalVolume : 0;
    const vwapGrouped =
      vwapPrice > 0 ? groupTickNearest(priceToTick(vwapPrice, this.spec.tickSize), mult) : -1;
    const openGrouped =
      hasFull && this.openPrice > 0
        ? groupTickNearest(priceToTick(this.openPrice, this.spec.tickSize), mult)
        : -1;

    let maxRowDepth = 1;
    let maxRowVap = 1;

    for (let i = 0; i < rowCount; i++) {
      const rowTick = topTick - i * mult;
      const base = i * ROW_STRIDE;

      let bidSize = 0;
      let askSize = 0;
      let bidOrders = 0;
      let askOrders = 0;
      let vapBuy = 0;
      let vapSell = 0;
      let vapBase = 0;
      let hasLiveBid = false;
      let hasLiveAsk = false;
      let hasGhostBid = false;
      let hasGhostAsk = false;
      let flashVal = 0;

      // Aggregate sub-ticks within this grouped price bucket
      for (let sub = 0; sub < mult; sub++) {
        const t = rowTick + sub;
        const b = this.bids.get(t);
        if (b && b.size > 0) {
          if (!b.isGhost) {
            bidSize += b.size;
            bidOrders += b.orderCount;
            hasLiveBid = true;
          } else if (showGhostTrail && nowMs - b.updatedMs <= GHOST_TTL_MS) {
            bidSize += b.size;
            hasGhostBid = true;
          }
        }

        const a = this.asks.get(t);
        if (a && a.size > 0) {
          if (!a.isGhost) {
            askSize += a.size;
            askOrders += a.orderCount;
            hasLiveAsk = true;
          } else if (showGhostTrail && nowMs - a.updatedMs <= GHOST_TTL_MS) {
            askSize += a.size;
            hasGhostAsk = true;
          }
        }

        const v = this.vap.get(t);
        if (v) {
          vapBuy += v.buyVol;
          vapSell += v.sellVol;
          vapBase += v.baseVol;
        }

        const fl = this.flashes.get(t);
        if (fl) {
          const dt = nowMs - fl.updatedMs;
          if (dt < 1000) {
            const decayed = fl.value * Math.exp(-dt / FLASH_HALF_LIFE_MS);
            if (Math.abs(decayed) > Math.abs(flashVal)) {
              flashVal = decayed;
            }
          }
        }
      }

      let flags = 0;
      if (rowTick === bestBidGrouped) flags |= ROW_FLAG_BEST_BID;
      if (rowTick === bestAskGrouped) flags |= ROW_FLAG_BEST_ASK;
      if (rowTick === lastGrouped) flags |= ROW_FLAG_LAST_TRADE;
      if (rowTick === pocGrouped) flags |= ROW_FLAG_POC;
      if (rowTick === highGrouped) flags |= ROW_FLAG_HIGH;
      if (rowTick === lowGrouped) flags |= ROW_FLAG_LOW;
      if (rowTick === vwapGrouped) flags |= ROW_FLAG_VWAP;
      if (rowTick === openGrouped) flags |= ROW_FLAG_OPEN;
      if (!hasLiveBid && hasGhostBid) flags |= ROW_FLAG_GHOST_BID;
      if (!hasLiveAsk && hasGhostAsk) flags |= ROW_FLAG_GHOST_ASK;

      if (bidSize > maxRowDepth) maxRowDepth = bidSize;
      if (askSize > maxRowDepth) maxRowDepth = askSize;
      const rowVap = vapBuy + vapSell + vapBase;
      if (rowVap > maxRowVap) maxRowVap = rowVap;

      rows[base] = rowTick;
      rows[base + 1] = tickToPrice(rowTick, this.spec.tickSize);
      rows[base + 2] = bidSize;
      rows[base + 3] = askSize;
      rows[base + 4] = bidOrders;
      rows[base + 5] = askOrders;
      rows[base + 6] = vapBuy;
      rows[base + 7] = vapSell;
      rows[base + 8] = vapBase;
      rows[base + 9] = 0;
      rows[base + 10] = flags;
      rows[base + 11] = flashVal;
    }

    const bestBidEntry = this.bestBidTick >= 0 ? this.bids.get(this.bestBidTick) : undefined;
    const bestAskEntry = this.bestAskTick >= 0 ? this.asks.get(this.bestAskTick) : undefined;

    const header: LadderFrameHeader = {
      ladderId,
      symbol: this.spec.symbol,
      assetClass: this.spec.assetClass,
      tickSize: this.spec.tickSize,
      groupMult: mult,
      rowCount,
      centerTick: alignedCenter,
      bestBidTick: this.bestBidTick,
      bestAskTick: this.bestAskTick,
      bestBidPrice: this.bestBidTick >= 0 ? tickToPrice(this.bestBidTick, this.spec.tickSize) : 0,
      bestAskPrice: this.bestAskTick >= 0 ? tickToPrice(this.bestAskTick, this.spec.tickSize) : 0,
      bestBidSize: bestBidEntry && !bestBidEntry.isGhost ? bestBidEntry.size : 0,
      bestAskSize: bestAskEntry && !bestAskEntry.isGhost ? bestAskEntry.size : 0,
      bestBidExchange: this.bestBidExchange,
      bestAskExchange: this.bestAskExchange,
      lastPrice: this.lastPrice,
      lastSize: this.lastSize,
      lastSide: this.lastSide,
      openPrice: hasFull ? this.openPrice : 0,
      highPrice: hasFull ? this.highPrice : 0,
      lowPrice: hasFull ? this.lowPrice : 0,
      vwap: vwapPrice,
      hasFullSessionStats: hasFull,
      hasFullSessionVap: this.hasFullSessionVap,
      vapBackfilling: this.vapBackfilling,
      pocTick: this.pocTick,
      pocVolume: this.pocVolume,
      totalVolume: hasFull ? this.totalVolume : 0,
      maxRowDepth,
      maxRowVap,
      isL1Only: this.isL1Only,
      seq: this.seq,
      workerTimestampMs: nowMs,
      lastEventTimestampMs: this.lastEventTimestampMs,
      wireLatencyMs: this.wireLatencyMs,
      msgPerSec,
      workerProcessUs,
    };

    return { header, rows, recentPrints: this.prints.slice(0, MAX_PRINTS) };
  }
}
