import {
  ROW_FLAG_BEST_ASK,
  ROW_FLAG_BEST_BID,
  ROW_FLAG_HIGH,
  ROW_FLAG_LAST_TRADE,
  ROW_FLAG_LOW,
  ROW_FLAG_OPEN,
  ROW_FLAG_POC,
  ROW_FLAG_VWAP,
  ROW_STRIDE,
  type InstrumentSpec,
  type LadderDisplayConfig,
  type PackedLadderFrame,
} from '../types/market';
import {
  formatPrice,
  formatSize,
  PriceLabelCache,
} from './priceUtils';

export interface ColumnLayout {
  markerX: number;
  markerW: number;
  bidSizeX: number;
  bidSizeW: number;
  priceX: number;
  priceW: number;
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
  bidText: '#93c5fd',
  bidBestText: '#ffffff',

  askZoneBg: '#1f0c11',
  askBestBg: '#b91c1c',
  askBestBorder: '#f87171',
  askBar: 'rgba(220, 38, 38, 0.36)',
  askText: '#fca5a5',
  askBestText: '#ffffff',

  vapBuyBar: 'rgba(16, 185, 129, 0.44)',
  vapSellBar: 'rgba(239, 68, 68, 0.44)',
  vapBaseBar: 'rgba(100, 116, 139, 0.30)',
  vapText: '#e2e8f0',
  vapLoadingHeader: '#7dd3fc',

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
  markerPoc: '#e879f9',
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
    this.layout = this.computeLayout(334);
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
    const markerW = totalW < 360 ? 24 : 26;
    const priceW = Math.max(
      66,
      Math.min(Math.round(totalW * 0.34), Math.ceil(this.measuredPriceW) + 14)
    );
    const vapW = this.display.showVapCol
      ? Math.max(68, Math.min(104, Math.round(totalW * 0.25)))
      : 0;

    const remaining = Math.max(84, totalW - markerW - priceW - vapW);
    const bidSizeW = Math.floor(remaining / 2);
    const askSizeW = remaining - bidSizeW;

    let x = 0;
    const markerX = x;
    x += markerW;
    const bidSizeX = x;
    x += bidSizeW;
    const priceX = x;
    x += priceW;
    const askSizeX = x;
    x += askSizeW;
    const vapX = x;

    return {
      markerX,
      markerW,
      bidSizeX,
      bidSizeW,
      priceX,
      priceW,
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
    ctx.fillText('BID', l.bidSizeX + l.bidSizeW / 2, hdrY, Math.max(12, l.bidSizeW - 4));
    ctx.fillText('PRICE', l.priceX + l.priceW / 2, hdrY, Math.max(16, l.priceW - 4));
    ctx.fillText('ASK', l.askSizeX + l.askSizeW / 2, hdrY, Math.max(12, l.askSizeW - 4));
    if (l.vapW > 0) {
      const vapLoading = Boolean(frame?.header.vapBackfilling);
      ctx.fillStyle = vapLoading ? COLORS.vapLoadingHeader : COLORS.headerText;
      ctx.fillText(
        vapLoading ? 'VAP …' : 'VAP',
        l.vapX + l.vapW / 2,
        hdrY,
        Math.max(16, l.vapW - 4)
      );
      ctx.fillStyle = COLORS.headerText;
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
      const vapBase = rows[base + 8];
      const totalVap = vapBuy + vapSell + vapBase;
      const tradeFlash = rows[base + 9];
      const flags = rows[base + 10];
      const quoteFlash = rows[base + 11];

      const isBestBid = (flags & ROW_FLAG_BEST_BID) !== 0;
      const isBestAsk = (flags & ROW_FLAG_BEST_ASK) !== 0;
      const isLast = (flags & ROW_FLAG_LAST_TRADE) !== 0;
      const isPoc = (flags & ROW_FLAG_POC) !== 0;
      const isHigh = (flags & ROW_FLAG_HIGH) !== 0;
      const isLow = (flags & ROW_FLAG_LOW) !== 0;
      const isVwap = (flags & ROW_FLAG_VWAP) !== 0;
      const isOpen = (flags & ROW_FLAG_OPEN) !== 0;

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

      // Quote update flash glow on the updated quote's own side
      if (Math.abs(quoteFlash) > 0.06) {
        const alpha = Math.min(0.22, Math.abs(quoteFlash) * 0.2);
        ctx.fillStyle =
          quoteFlash > 0 ? `rgba(56, 189, 248, ${alpha})` : `rgba(248, 113, 113, ${alpha})`;
        if (quoteFlash > 0) {
          ctx.fillRect(l.bidSizeX, y, l.bidSizeW, rowH);
        } else {
          ctx.fillRect(l.askSizeX, y, l.askSizeW, rowH);
        }
      }

      // Directional trade flash: buy aggressor lifting ask flashes ASK (green); sell hitting bid flashes BID (red)
      if (Math.abs(tradeFlash) > 0.06) {
        const alpha = Math.min(0.36, Math.abs(tradeFlash) * 0.32);
        if (tradeFlash > 0) {
          ctx.fillStyle = `rgba(34, 197, 94, ${alpha})`;
          ctx.fillRect(l.askSizeX, y, l.askSizeW, rowH);
        } else {
          ctx.fillStyle = `rgba(239, 68, 68, ${alpha})`;
          ctx.fillRect(l.bidSizeX, y, l.bidSizeW, rowH);
        }
      }

      // Proportional Depth Bars anchored to center Price column (TT style)
      if (this.display.showDepthBars) {
        if (bidSize > 0 && !isBestBid) {
          const barW = Math.max(2, Math.round((bidSize / maxDepth) * (l.bidSizeW - 2)));
          ctx.fillStyle = COLORS.bidBar;
          ctx.fillRect(l.bidSizeX + l.bidSizeW - barW, y + 1, barW, rowH - 2);
        }
        if (askSize > 0 && !isBestAsk) {
          const barW = Math.max(2, Math.round((askSize / maxDepth) * (l.askSizeW - 2)));
          ctx.fillStyle = COLORS.askBar;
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

      // Marker column badges (H / L / POC / VW / O); suppressed on hovered row when +Nt/-Nt renders
      const refTick =
        bestBidTick >= 0 && bestAskTick >= 0
          ? Math.round((bestBidTick + bestAskTick) / 2)
          : header.centerTick;
      const hoverDiffTicks = i === this.hoverRowIndex ? tick - refTick : 0;
      if (hoverDiffTicks === 0) {
        ctx.textAlign = 'center';
        ctx.font = `700 9px "JetBrains Mono", monospace`;
        if (isHigh) {
          ctx.fillStyle = COLORS.markerHigh;
          ctx.fillText('H', l.markerX + l.markerW / 2, textY, Math.max(8, l.markerW - 2));
        } else if (isLow) {
          ctx.fillStyle = COLORS.markerLow;
          ctx.fillText('L', l.markerX + l.markerW / 2, textY, Math.max(8, l.markerW - 2));
        } else if (isPoc) {
          ctx.font = `700 8.5px "JetBrains Mono", monospace`;
          ctx.fillStyle = COLORS.markerPoc;
          ctx.fillText('POC', l.markerX + l.markerW / 2, textY, Math.max(16, l.markerW - 2));
        } else if (isVwap) {
          ctx.fillStyle = COLORS.markerVwap;
          ctx.fillText('VW', l.markerX + l.markerW / 2, textY, Math.max(10, l.markerW - 2));
        } else if (isOpen) {
          ctx.fillStyle = COLORS.markerOpen;
          ctx.fillText('O', l.markerX + l.markerW / 2, textY, Math.max(8, l.markerW - 2));
        }
      }

      // Bid Size
      if (bidSize > 0) {
        ctx.font = isBestBid ? monoBold : monoFont;
        ctx.textAlign = 'right';
        ctx.fillStyle = isBestBid ? COLORS.bidBestText : COLORS.bidText;
        ctx.fillText(
          formatSize(bidSize, assetClass),
          l.bidSizeX + l.bidSizeW - 5,
          textY,
          Math.max(12, l.bidSizeW - 8)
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

      // Ask Size
      if (askSize > 0) {
        ctx.font = isBestAsk ? monoBold : monoFont;
        ctx.textAlign = 'left';
        ctx.fillStyle = isBestAsk ? COLORS.askBestText : COLORS.askText;
        ctx.fillText(
          formatSize(askSize, assetClass),
          l.askSizeX + 5,
          textY,
          Math.max(12, l.askSizeW - 8)
        );
      }

      // Exact Session Volume-at-Price (VAP) profile column (stacked aggressive buy / sell bars)
      if (l.vapW > 0 && header.hasFullSessionVap && totalVap > 0) {
        const barX = l.vapX + 2;
        const barY = y + 2;
        const barH = Math.max(2, rowH - 4);
        const maxBarW = Math.max(2, l.vapW - 4);
        const fullW = Math.max(2, Math.round((totalVap / maxVap) * maxBarW));

        let buyW = 0;
        let sellW = 0;
        let baseW = 0;

        if (vapBase <= 0) {
          buyW = Math.round((vapBuy / totalVap) * fullW);
          if (vapBuy > 0 && vapSell > 0 && fullW >= 2) {
            if (buyW === 0) buyW = 1;
            else if (buyW === fullW) buyW = fullW - 1;
          }
          sellW = Math.max(0, fullW - buyW);
        } else {
          buyW = Math.round((vapBuy / totalVap) * fullW);
          sellW = Math.round((vapSell / totalVap) * fullW);
          if (buyW + sellW > fullW) {
            if (buyW >= sellW) buyW = Math.max(0, fullW - sellW);
            else sellW = Math.max(0, fullW - buyW);
          }
          baseW = Math.max(0, fullW - buyW - sellW);
        }

        let segX = barX;
        if (buyW > 0) {
          ctx.fillStyle = COLORS.vapBuyBar;
          ctx.fillRect(segX, barY, buyW, barH);
          segX += buyW;
        }
        if (sellW > 0) {
          ctx.fillStyle = COLORS.vapSellBar;
          ctx.fillRect(segX, barY, sellW, barH);
          segX += sellW;
        }
        if (baseW > 0) {
          ctx.fillStyle = COLORS.vapBaseBar;
          ctx.fillRect(segX, barY, baseW, barH);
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
        const diffTicks = tick - refTick;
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
      l.priceX,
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
      const askIdx = topTick - bestAskTick;
      const bidIdx = topTick - bestBidTick;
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
