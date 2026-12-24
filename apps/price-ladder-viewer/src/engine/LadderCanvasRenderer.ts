import {
  ROW_FLAG_BEST_ASK,
  ROW_FLAG_BEST_BID,
  ROW_FLAG_GHOST_ASK,
  ROW_FLAG_GHOST_BID,
  ROW_FLAG_HIGH,
  ROW_FLAG_LAST_TRADE,
  ROW_FLAG_LOW,
  ROW_FLAG_OPEN,
  ROW_FLAG_VWAP,
  ROW_STRIDE,
  type InstrumentSpec,
  type LadderDisplayConfig,
  type PackedLadderFrame,
} from '../types/market';
import { formatPrice, formatSize, PriceLabelCache } from './priceUtils';

export interface ColumnLayout {
  markerX: number;
  markerW: number;
  bidSizeX: number;
  bidSizeW: number;
  bidTradeX: number;
  bidTradeW: number;
  priceX: number;
  priceW: number;
  askTradeX: number;
  askTradeW: number;
  askSizeX: number;
  askSizeW: number;
  vapX: number;
  vapW: number;
  headerHeight: number;
}

export interface RenderTelemetry {
  fps: number;
  paintMs: number;
  endToEndMs: number;
}

const COLORS = {
  bg: '#090d12',
  headerBg: '#101620',
  headerBorder: '#243042',
  headerText: '#8ea1bc',
  gridLine: '#151c27',
  colDivider: '#1e2838',

  priceBg: '#0f141d',
  priceText: '#d6e1f0',

  bidZoneBg: '#091526',
  bidBestBg: '#1d4ed8',
  bidBestBorder: '#60a5fa',
  bidBar: 'rgba(37, 99, 235, 0.36)',
  bidGhostBar: 'rgba(59, 130, 246, 0.16)',
  bidText: '#93c5fd',
  bidBestText: '#ffffff',
  bidGhostText: '#4c6790',

  askZoneBg: '#1f0c11',
  askBestBg: '#b91c1c',
  askBestBorder: '#f87171',
  askBar: 'rgba(220, 38, 38, 0.36)',
  askGhostBar: 'rgba(239, 68, 68, 0.16)',
  askText: '#fca5a5',
  askBestText: '#ffffff',
  askGhostText: '#8f525a',

  tradeBidText: '#fca5a5',
  tradeAskText: '#6ee7b7',

  vapBuyBar: 'rgba(16, 185, 129, 0.44)',
  vapSellBar: 'rgba(239, 68, 68, 0.44)',
  vapText: '#c7d4e6',

  lastBuyBg: '#059669',
  lastSellBg: '#dc2626',
  lastNeutralBg: '#475569',
  lastText: '#ffffff',

  hoverBg: 'rgba(148, 163, 184, 0.12)',
  hoverBorder: 'rgba(148, 163, 184, 0.35)',

  markerHigh: '#38bdf8',
  markerHighGlow: 'rgba(56, 189, 248, 0.24)',
  markerLow: '#fb923c',
  markerLowGlow: 'rgba(251, 146, 60, 0.24)',
  markerVwap: '#fbbf24',
  markerOpen: '#94a3b8',
};

/**
 * Ultra-low-latency HTML5 Canvas 2D price ladder renderer inspired by TT MD Trader.
 * Renders directly from flat Float64Array snapshots with zero DOM mutations per tick.
 */
export class LadderCanvasRenderer {
  private canvas: HTMLCanvasElement;
  private ctx: CanvasRenderingContext2D;
  private display: LadderDisplayConfig;
  private priceCache: PriceLabelCache;

  private width = 0;
  private height = 0;
  private dpr = 1;
  private samplePriceChars = 6;
  private measuredPriceW = 68;
  private layout: ColumnLayout;

  private latestFrame: PackedLadderFrame | null = null;
  private hoverRowIndex = -1;
  private dirty = false;

  private rafId: number | null = null;
  private paintMsEwma = 0.4;
  private endToEndMsEwma = 0.8;
  private frameCounter = 0;
  private lastFpsStamp = performance.now();
  private currentFps = 60;

  constructor(
    canvas: HTMLCanvasElement,
    spec: InstrumentSpec,
    display: LadderDisplayConfig
  ) {
    this.canvas = canvas;
    const context = canvas.getContext('2d', { alpha: false, desynchronized: true });
    if (!context) {
      throw new Error('Unable to acquire 2D canvas context');
    }
    this.ctx = context;
    this.display = { ...display };
    this.priceCache = new PriceLabelCache(spec.tickSize, spec.decimals, spec.priceFormat);
    this.measurePriceSample(formatPrice(spec.referencePrice, spec.decimals, spec.priceFormat));
    this.layout = this.computeLayout(400);
    this.startLoop();
  }

  private measurePriceSample(label: string): boolean {
    const len = label.length;
    const fontSize = Math.max(10, Math.min(13, this.display.rowHeight - 8));
    this.ctx.font = `700 ${fontSize}px "JetBrains Mono", ui-monospace, monospace`;
    const measured = Math.max(52, this.ctx.measureText(label).width);
    if (len !== this.samplePriceChars || Math.abs(measured - this.measuredPriceW) > 2) {
      this.samplePriceChars = len;
      this.measuredPriceW = measured;
      return true;
    }
    return false;
  }

  setSpec(spec: InstrumentSpec): void {
    this.priceCache.configure(spec.tickSize, spec.decimals, spec.priceFormat);
    this.samplePriceChars = 0;
    this.measuredPriceW = 52;
    this.measurePriceSample(formatPrice(spec.referencePrice, spec.decimals, spec.priceFormat));
    if (this.width > 0) {
      this.layout = this.computeLayout(this.width);
    }
    this.dirty = true;
  }

  setDisplay(display: LadderDisplayConfig): void {
    this.display = { ...display };
    this.layout = this.computeLayout(this.width);
    this.dirty = true;
  }

  setHoverY(offsetY: number | null): number {
    if (offsetY === null || offsetY < this.layout.headerHeight) {
      if (this.hoverRowIndex !== -1) {
        this.hoverRowIndex = -1;
        this.dirty = true;
      }
      return -1;
    }
    const idx = Math.floor((offsetY - this.layout.headerHeight) / this.display.rowHeight);
    if (idx !== this.hoverRowIndex) {
      this.hoverRowIndex = idx;
      this.dirty = true;
    }
    return idx;
  }

  resize(cssWidth: number, cssHeight: number): number {
    const w = Math.max(240, Math.floor(cssWidth));
    const h = Math.max(160, Math.floor(cssHeight));
    const dpr = Math.min(window.devicePixelRatio || 1, 2.5);
    if (w !== this.width || h !== this.height || dpr !== this.dpr) {
      this.width = w;
      this.height = h;
      this.dpr = dpr;
      this.canvas.width = Math.floor(w * dpr);
      this.canvas.height = Math.floor(h * dpr);
      this.layout = this.computeLayout(w);
      this.dirty = true;
    }
    const usableH = Math.max(this.display.rowHeight, h - this.layout.headerHeight);
    return Math.max(9, Math.floor(usableH / this.display.rowHeight));
  }

  pushFrame(frame: PackedLadderFrame): void {
    this.latestFrame = frame;
    const e2e = Math.max(0, Date.now() - frame.header.workerTimestampMs);
    this.endToEndMsEwma = this.endToEndMsEwma * 0.85 + e2e * 0.15;
    this.dirty = true;
  }

  getTelemetry(): RenderTelemetry {
    return {
      fps: this.currentFps,
      paintMs: this.paintMsEwma,
      endToEndMs: this.endToEndMsEwma,
    };
  }

  destroy(): void {
    if (this.rafId !== null) {
      cancelAnimationFrame(this.rafId);
      this.rafId = null;
    }
  }

  private computeLayout(totalW: number): ColumnLayout {
    const headerHeight = 24;
    const markerW = totalW < 380 ? 18 : 22;
    const priceW = Math.max(
      66,
      Math.min(Math.round(totalW * 0.34), Math.ceil(this.measuredPriceW) + 14)
    );
    const tradeW = this.display.showTradeCols
      ? Math.max(34, Math.min(54, Math.round(totalW * 0.105)))
      : 0;
    const vapW = this.display.showVapCol
      ? Math.max(58, Math.min(92, Math.round(totalW * 0.18)))
      : 0;

    const remaining = Math.max(84, totalW - markerW - tradeW * 2 - priceW - vapW);
    const bidSizeW = Math.floor(remaining / 2);
    const askSizeW = remaining - bidSizeW;

    let x = 0;
    const markerX = x;
    x += markerW;
    const bidSizeX = x;
    x += bidSizeW;
    const bidTradeX = x;
    x += tradeW;
    const priceX = x;
    x += priceW;
    const askTradeX = x;
    x += tradeW;
    const askSizeX = x;
    x += askSizeW;
    const vapX = x;

    return {
      markerX,
      markerW,
      bidSizeX,
      bidSizeW,
      bidTradeX,
      bidTradeW: tradeW,
      priceX,
      priceW,
      askTradeX,
      askTradeW: tradeW,
      askSizeX,
      askSizeW,
      vapX,
      vapW,
      headerHeight,
    };
  }

  private startLoop(): void {
    const tick = (now: number) => {
      this.rafId = requestAnimationFrame(tick);

      if (this.dirty) {
        this.render();
        this.dirty = false;
        this.frameCounter++;
      }

      const fpsElapsed = now - this.lastFpsStamp;
      if (fpsElapsed >= 500) {
        this.currentFps = Math.min(240, Math.round((this.frameCounter * 1000) / fpsElapsed));
        this.frameCounter = 0;
        this.lastFpsStamp = now;
      }
    };
    this.rafId = requestAnimationFrame(tick);
  }

  private render(): void {
    const t0 = performance.now();
    const ctx = this.ctx;
    const w = this.width;
    const h = this.height;
    const rowH = this.display.rowHeight;
    const fontSize = Math.max(10, Math.min(13, rowH - 8));

    ctx.save();
    ctx.scale(this.dpr, this.dpr);

    // 1. Background clear
    ctx.fillStyle = COLORS.bg;
    ctx.fillRect(0, 0, w, h);

    const frame = this.latestFrame;
    let l = this.layout;
    if (frame && frame.header.rowCount > 0) {
      const sampleTop = this.priceCache.get(frame.rows[0]);
      const sampleBot = this.priceCache.get(frame.rows[(frame.header.rowCount - 1) * ROW_STRIDE]);
      const longest = sampleTop.length >= sampleBot.length ? sampleTop : sampleBot;
      if (longest.length > this.samplePriceChars) {
        if (this.measurePriceSample(longest)) {
          this.layout = this.computeLayout(this.width);
          l = this.layout;
        }
      }
    }

    // 2. Column Headers (TT MD Trader style)
    ctx.fillStyle = COLORS.headerBg;
    ctx.fillRect(0, 0, w, l.headerHeight);
    ctx.fillStyle = COLORS.headerText;
    ctx.font = `600 10px "Inter", system-ui, sans-serif`;
    ctx.textBaseline = 'middle';

    const hdrY = l.headerHeight * 0.5 + 0.5;
    ctx.textAlign = 'center';
    ctx.fillText('M', l.markerX + l.markerW / 2, hdrY, Math.max(8, l.markerW - 2));
    ctx.fillText('BIDS', l.bidSizeX + l.bidSizeW / 2, hdrY, Math.max(12, l.bidSizeW - 4));
    if (l.bidTradeW > 0) {
      ctx.fillText('TRD B', l.bidTradeX + l.bidTradeW / 2, hdrY, Math.max(12, l.bidTradeW - 4));
    }
    ctx.fillText('PRICE', l.priceX + l.priceW / 2, hdrY, Math.max(16, l.priceW - 4));
    if (l.askTradeW > 0) {
      ctx.fillText('TRD A', l.askTradeX + l.askTradeW / 2, hdrY, Math.max(12, l.askTradeW - 4));
    }
    ctx.fillText('ASKS', l.askSizeX + l.askSizeW / 2, hdrY, Math.max(12, l.askSizeW - 4));
    if (l.vapW > 0) {
      ctx.fillText('VAP / LTQ', l.vapX + l.vapW / 2, hdrY, Math.max(16, l.vapW - 4));
    }

    // Header bottom rule
    ctx.strokeStyle = COLORS.headerBorder;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(0, l.headerHeight - 0.5);
    ctx.lineTo(w, l.headerHeight - 0.5);
    ctx.stroke();

    if (!frame) {
      ctx.fillStyle = '#64748b';
      ctx.font = `500 12px "JetBrains Mono", monospace`;
      ctx.textAlign = 'center';
      ctx.fillText('Waiting for market data stream…', w / 2, h / 2, Math.max(80, w - 24));
      ctx.restore();
      return;
    }

    const { header, rows } = frame;
    const rowCount = header.rowCount;
    const maxDepth = Math.max(1, header.maxRowDepth);
    const maxVap = Math.max(1, header.maxRowVap);
    const assetClass = header.assetClass;
    const monoFont = `500 ${fontSize}px "JetBrains Mono", ui-monospace, monospace`;
    const monoBold = `700 ${fontSize}px "JetBrains Mono", ui-monospace, monospace`;
    const smallMono = `500 ${Math.max(9, fontSize - 1)}px "JetBrains Mono", ui-monospace, monospace`;

    // Column zone backdrops
    ctx.fillStyle = COLORS.priceBg;
    ctx.fillRect(l.priceX, l.headerHeight, l.priceW, h - l.headerHeight);

    const bestBidTick = header.bestBidTick;
    const bestAskTick = header.bestAskTick;
    let highRowY = -1;
    let lowRowY = -1;

    // 3. Paint visible price rows
    for (let i = 0; i < rowCount; i++) {
      const y = l.headerHeight + i * rowH;
      if (y > h) break;

      const base = i * ROW_STRIDE;
      const tick = rows[base];
      const bidSize = rows[base + 2];
      const askSize = rows[base + 3];
      const vapBuy = rows[base + 6];
      const vapSell = rows[base + 7];
      const rBidTrd = rows[base + 8];
      const rAskTrd = rows[base + 9];
      const flags = rows[base + 10];
      const flash = rows[base + 11];

      const isBestBid = (flags & ROW_FLAG_BEST_BID) !== 0;
      const isBestAsk = (flags & ROW_FLAG_BEST_ASK) !== 0;
      const isLast = (flags & ROW_FLAG_LAST_TRADE) !== 0;
      const isHigh = (flags & ROW_FLAG_HIGH) !== 0;
      const isLow = (flags & ROW_FLAG_LOW) !== 0;
      const isVwap = (flags & ROW_FLAG_VWAP) !== 0;
      const isOpen = (flags & ROW_FLAG_OPEN) !== 0;
      const isGhostBid = (flags & ROW_FLAG_GHOST_BID) !== 0;
      const isGhostAsk = (flags & ROW_FLAG_GHOST_ASK) !== 0;

      if (isHigh) highRowY = y;
      if (isLow) lowRowY = y;

      const textY = y + rowH * 0.5 + 0.5;

      // Zone tinting (bids below ask, asks above bid)
      if (bidSize > 0) {
        ctx.fillStyle = isBestBid ? COLORS.bidBestBg : COLORS.bidZoneBg;
        ctx.fillRect(l.bidSizeX, y, l.bidSizeW, rowH);
      }
      if (askSize > 0) {
        ctx.fillStyle = isBestAsk ? COLORS.askBestBg : COLORS.askZoneBg;
        ctx.fillRect(l.askSizeX, y, l.askSizeW, rowH);
      }

      // Flash glow overlay on active trade or quote change
      if (Math.abs(flash) > 0.06) {
        const alpha = Math.min(0.32, Math.abs(flash) * 0.28);
        ctx.fillStyle =
          flash > 0 ? `rgba(56, 189, 248, ${alpha})` : `rgba(248, 113, 113, ${alpha})`;
        if (flash > 0) {
          ctx.fillRect(l.bidSizeX, y, l.bidSizeW + l.bidTradeW, rowH);
        } else {
          ctx.fillRect(l.askTradeX, y, l.askTradeW + l.askSizeW, rowH);
        }
      }

      // Proportional Depth Bars anchored to center Price column (TT style)
      if (this.display.showDepthBars) {
        if (bidSize > 0 && !isBestBid) {
          const barW = Math.max(2, Math.round((bidSize / maxDepth) * (l.bidSizeW - 2)));
          ctx.fillStyle = isGhostBid ? COLORS.bidGhostBar : COLORS.bidBar;
          ctx.fillRect(l.bidSizeX + l.bidSizeW - barW, y + 1, barW, rowH - 2);
        }
        if (askSize > 0 && !isBestAsk) {
          const barW = Math.max(2, Math.round((askSize / maxDepth) * (l.askSizeW - 2)));
          ctx.fillStyle = isGhostAsk ? COLORS.askGhostBar : COLORS.askBar;
          ctx.fillRect(l.askSizeX, y + 1, barW, rowH - 2);
        }
      }

      // Inside touch accent bars
      if (isBestBid) {
        ctx.fillStyle = COLORS.bidBestBorder;
        ctx.fillRect(l.bidSizeX, y, 3, rowH);
      }
      if (isBestAsk) {
        ctx.fillStyle = COLORS.askBestBorder;
        ctx.fillRect(l.askSizeX + l.askSizeW - 3, y, 3, rowH);
      }

      // Price cell background (last trade pill)
      if (isLast) {
        ctx.fillStyle =
          header.lastSide > 0
            ? COLORS.lastBuyBg
            : header.lastSide < 0
              ? COLORS.lastSellBg
              : COLORS.lastNeutralBg;
        ctx.fillRect(l.priceX + 2, y + 1, l.priceW - 4, rowH - 2);
      }

      // Marker column badges (H / L / VW / O)
      ctx.textAlign = 'center';
      ctx.font = `700 9px "JetBrains Mono", monospace`;
      if (isHigh) {
        ctx.fillStyle = COLORS.markerHigh;
        ctx.fillText('H', l.markerX + l.markerW / 2, textY, Math.max(8, l.markerW - 2));
      } else if (isLow) {
        ctx.fillStyle = COLORS.markerLow;
        ctx.fillText('L', l.markerX + l.markerW / 2, textY, Math.max(8, l.markerW - 2));
      } else if (isVwap) {
        ctx.fillStyle = COLORS.markerVwap;
        ctx.fillText('VW', l.markerX + l.markerW / 2, textY, Math.max(10, l.markerW - 2));
      } else if (isOpen) {
        ctx.fillStyle = COLORS.markerOpen;
        ctx.fillText('O', l.markerX + l.markerW / 2, textY, Math.max(8, l.markerW - 2));
      }

      // Bid Size
      if (bidSize > 0) {
        ctx.font = isBestBid ? monoBold : monoFont;
        ctx.textAlign = 'right';
        ctx.fillStyle = isBestBid
          ? COLORS.bidBestText
          : isGhostBid
            ? COLORS.bidGhostText
            : COLORS.bidText;
        ctx.fillText(
          formatSize(bidSize, assetClass),
          l.bidSizeX + l.bidSizeW - 5,
          textY,
          Math.max(12, l.bidSizeW - 8)
        );
      }

      // Recent Bid Trades (hitting the bid)
      if (l.bidTradeW > 0 && rBidTrd > 0) {
        ctx.font = smallMono;
        ctx.textAlign = 'right';
        ctx.fillStyle = COLORS.tradeBidText;
        ctx.fillText(
          formatSize(rBidTrd, assetClass),
          l.bidTradeX + l.bidTradeW - 4,
          textY,
          Math.max(12, l.bidTradeW - 6)
        );
      }

      // Price Label (cached zero-allocation lookup)
      ctx.font = isLast || isBestBid || isBestAsk ? monoBold : monoFont;
      ctx.textAlign = 'center';
      ctx.fillStyle = isLast ? COLORS.lastText : COLORS.priceText;
      ctx.fillText(
        this.priceCache.get(tick),
        l.priceX + l.priceW / 2,
        textY,
        Math.max(16, l.priceW - 8)
      );

      // Recent Ask Trades (lifting the ask)
      if (l.askTradeW > 0 && rAskTrd > 0) {
        ctx.font = smallMono;
        ctx.textAlign = 'left';
        ctx.fillStyle = COLORS.tradeAskText;
        ctx.fillText(
          formatSize(rAskTrd, assetClass),
          l.askTradeX + 4,
          textY,
          Math.max(12, l.askTradeW - 6)
        );
      }

      // Ask Size
      if (askSize > 0) {
        ctx.font = isBestAsk ? monoBold : monoFont;
        ctx.textAlign = 'left';
        ctx.fillStyle = isBestAsk
          ? COLORS.askBestText
          : isGhostAsk
            ? COLORS.askGhostText
            : COLORS.askText;
        ctx.fillText(
          formatSize(askSize, assetClass),
          l.askSizeX + 5,
          textY,
          Math.max(12, l.askSizeW - 8)
        );
      }

      // VAP Histogram + LTQ callout
      if (l.vapW > 0) {
        const totalVap = vapBuy + vapSell;
        if (totalVap > 0) {
          const fullW = Math.max(2, Math.round((totalVap / maxVap) * (l.vapW - 4)));
          const buyW = Math.round((vapBuy / totalVap) * fullW);
          const sellW = fullW - buyW;

          if (buyW > 0) {
            ctx.fillStyle = COLORS.vapBuyBar;
            ctx.fillRect(l.vapX + 2, y + 2, buyW, rowH - 4);
          }
          if (sellW > 0) {
            ctx.fillStyle = COLORS.vapSellBar;
            ctx.fillRect(l.vapX + 2 + buyW, y + 2, sellW, rowH - 4);
          }

          ctx.font = smallMono;
          ctx.textAlign = 'right';
          ctx.fillStyle = COLORS.vapText;
          ctx.fillText(
            formatSize(totalVap, assetClass),
            l.vapX + l.vapW - 4,
            textY,
            Math.max(12, l.vapW - 8)
          );
        }

        // LTQ pill overlay on last-trade row
        if (isLast && header.lastSize > 0) {
          const ltqText = formatSize(header.lastSize, assetClass);
          ctx.font = `700 10px "JetBrains Mono", monospace`;
          const pillW = Math.min(l.vapW - 6, Math.max(22, ctx.measureText(ltqText).width + 8));
          ctx.fillStyle = header.lastSide >= 0 ? '#065f46' : '#991b1b';
          ctx.fillRect(l.vapX + 2, y + 2, pillW, rowH - 4);
          ctx.fillStyle = '#ffffff';
          ctx.textAlign = 'center';
          ctx.fillText(ltqText, l.vapX + 2 + pillW / 2, textY, Math.max(10, pillW - 4));
        }
      }

      // Hover crosshair row highlight + tick distance badge
      if (i === this.hoverRowIndex) {
        ctx.fillStyle = COLORS.hoverBg;
        ctx.fillRect(0, y, w, rowH);
        ctx.strokeStyle = COLORS.hoverBorder;
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(0, y + 0.5);
        ctx.lineTo(w, y + 0.5);
        ctx.moveTo(0, y + rowH - 0.5);
        ctx.lineTo(w, y + rowH - 0.5);
        ctx.stroke();

        const refTick = bestBidTick >= 0 && bestAskTick >= 0 ? Math.round((bestBidTick + bestAskTick) / 2) : header.centerTick;
        const diffTicks = Math.round((tick - refTick) / Math.max(1, header.groupMult));
        if (diffTicks !== 0) {
          const distLabel = `${diffTicks > 0 ? '+' : ''}${diffTicks}t`;
          ctx.font = `600 9px "JetBrains Mono", monospace`;
          ctx.fillStyle = '#e2e8f0';
          ctx.textAlign = 'center';
          ctx.fillText(distLabel, l.markerX + l.markerW / 2, textY, Math.max(8, l.markerW - 2));
        }
      }
    }

    // 3b. Batched horizontal gridlines (single GPU stroke call)
    ctx.strokeStyle = COLORS.gridLine;
    ctx.lineWidth = 1;
    ctx.beginPath();
    for (let i = 0; i < rowCount; i++) {
      const gy = l.headerHeight + (i + 1) * rowH - 0.5;
      if (gy > h) break;
      ctx.moveTo(0, gy);
      ctx.lineTo(w, gy);
    }
    ctx.stroke();

    // 4. Vertical column hairlines
    ctx.strokeStyle = COLORS.colDivider;
    ctx.lineWidth = 1;
    const dividers = [
      l.bidSizeX,
      l.bidTradeX,
      l.priceX,
      l.askTradeX,
      l.askSizeX,
      l.vapX,
    ];
    ctx.beginPath();
    for (let d = 0; d < dividers.length; d++) {
      const dx = dividers[d];
      if (dx > 0 && dx < w) {
        ctx.moveTo(dx + 0.5, 0);
        ctx.lineTo(dx + 0.5, h);
      }
    }
    ctx.stroke();

    // Session High / Low horizontal laser lines matching column M indicator colors
    if (highRowY >= 0) {
      const ly = Math.max(l.headerHeight + 0.5, highRowY + 0.5);
      ctx.strokeStyle = COLORS.markerHighGlow;
      ctx.lineWidth = 3;
      ctx.beginPath();
      ctx.moveTo(0, ly);
      ctx.lineTo(w, ly);
      ctx.stroke();

      ctx.strokeStyle = COLORS.markerHigh;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(0, ly);
      ctx.lineTo(w, ly);
      ctx.stroke();
    }
    if (lowRowY >= 0) {
      const ly = lowRowY + rowH - 0.5;
      ctx.strokeStyle = COLORS.markerLowGlow;
      ctx.lineWidth = 3;
      ctx.beginPath();
      ctx.moveTo(0, ly);
      ctx.lineTo(w, ly);
      ctx.stroke();

      ctx.strokeStyle = COLORS.markerLow;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(0, ly);
      ctx.lineTo(w, ly);
      ctx.stroke();
    }

    // Mid-spread emphasis rule between Best Ask and Best Bid
    if (bestBidTick >= 0 && bestAskTick >= 0) {
      const topTick = rows[0];
      const mult = Math.max(1, header.groupMult);
      const askIdx = Math.round((topTick - bestAskTick) / mult);
      const bidIdx = Math.round((topTick - bestBidTick) / mult);
      if (askIdx >= 0 && bidIdx < rowCount && bidIdx === askIdx + 1) {
        const midY = l.headerHeight + bidIdx * rowH;
        ctx.strokeStyle = 'rgba(251, 191, 36, 0.55)';
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.moveTo(l.bidSizeX, midY);
        ctx.lineTo(l.askSizeX + l.askSizeW, midY);
        ctx.stroke();
      }
    }

    ctx.restore();

    const paintMs = performance.now() - t0;
    this.paintMsEwma = this.paintMsEwma * 0.85 + paintMs * 0.15;
  }
}
