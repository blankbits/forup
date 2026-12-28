import type { BarTimespan, ChartType, OhlcvBar, ViewRange } from '../types/chart';
import {
  computeNiceTicks,
  computeVisibleExtents,
  computeVolumeProfile,
  DEFAULT_VAP_BINS,
  formatBarCrosshairLabel,
  formatCompactVolume,
  formatPrice,
  inferPriceDecimals,
  inferTickDecimals,
  selectXAxisTicks,
} from './chartMath';

const COLORS = {
  bg: '#090d12',
  grid: '#151c27',
  gridMajor: '#1c2636',
  divider: '#1e2838',
  axisText: '#7f93af',
  axisTextMajor: '#91a4be',
  volAxisText: '#91a4be',
  axisTextStrong: '#d6e1f0',

  // White line chart
  lineStroke: '#ffffff',
  lineFillTop: 'rgba(255, 255, 255, 0.14)',
  lineFillBottom: 'rgba(255, 255, 255, 0.0)',
  lineGlow: 'rgba(255, 255, 255, 0.32)',

  // Candles
  upFill: '#10b981',
  upWick: '#34d399',
  downFill: '#ef4444',
  downWick: '#f87171',

  // Solid flat gray volume bars (used for both bottom time-volume and right-side VAP)
  volumeBar: '#475569',
  volumeBarHover: '#64748b',

  // Exact H/L marker palette from apps/price-ladder-viewer + gray POC marker
  markerHigh: '#38bdf8',
  markerHighGlow: 'rgba(56, 189, 248, 0.24)',
  markerLow: '#fb923c',
  markerLowGlow: 'rgba(251, 146, 60, 0.24)',
  markerPoc: '#94a3b8',
  markerPocBg: '#161e2b',

  // Crosshair & pills
  crosshair: 'rgba(148, 163, 184, 0.42)',
  pillBg: '#1b2638',
  pillBorder: '#334663',
  pillText: '#e5edf8',
};

const BOTTOM_AXIS_H = 24;
const TOP_PAD = 12;
const PANE_GAP = 8;

export interface ChartRenderState {
  bars: ReadonlyArray<OhlcvBar>;
  viewRange: ViewRange;
  chartType: ChartType;
  showHighLow: boolean;
  showVolumeProfile: boolean;
  timespan: BarTimespan;
  timeZone: string;
  hoverBarIndex: number | null;
  hoverY: number | null;
  isLiveActive: boolean;
}

export interface ChartGeometry {
  plotLeft: number;
  plotRight: number;
  plotWidth: number;
  rightAxisW: number;
  priceTop: number;
  priceBottom: number;
  priceHeight: number;
  volTop: number;
  volBottom: number;
  volHeight: number;
  barCount: number;
  stepX: number;
}

export function computeChartGeometry(
  cssWidth: number,
  cssHeight: number,
  viewRange: ViewRange,
  rightAxisWOverride?: number
): ChartGeometry {
  const isCompact = cssWidth < 520;
  const rightAxisW = rightAxisWOverride ?? (isCompact ? 68 : 78);
  const plotLeft = isCompact ? 4 : 8;
  const plotRight = Math.max(plotLeft + 40, cssWidth - rightAxisW);
  const plotWidth = plotRight - plotLeft;

  const usableH = Math.max(138, cssHeight - BOTTOM_AXIS_H - TOP_PAD - PANE_GAP);
  const volHeight = Math.max(64, Math.round(usableH * 0.25));
  const priceHeight = Math.max(74, usableH - volHeight);

  const priceTop = TOP_PAD;
  const priceBottom = priceTop + priceHeight;
  const volTop = priceBottom + PANE_GAP;
  const volBottom = volTop + volHeight;

  const barCount = Math.max(1, viewRange.endIndex - viewRange.startIndex + 1);
  const stepX = plotWidth / barCount;

  return {
    plotLeft,
    plotRight,
    plotWidth,
    rightAxisW,
    priceTop,
    priceBottom,
    priceHeight,
    volTop,
    volBottom,
    volHeight,
    barCount,
    stepX,
  };
}

function drawRoundedRect(
  ctx: CanvasRenderingContext2D,
  x: number,
  y: number,
  w: number,
  h: number,
  r: number
): void {
  const radius = Math.min(r, w / 2, h / 2);
  ctx.beginPath();
  ctx.moveTo(x + radius, y);
  ctx.lineTo(x + w - radius, y);
  ctx.quadraticCurveTo(x + w, y, x + w, y + radius);
  ctx.lineTo(x + w, y + h - radius);
  ctx.quadraticCurveTo(x + w, y + h, x + w - radius, y + h);
  ctx.lineTo(x + radius, y + h);
  ctx.quadraticCurveTo(x, y + h, x, y + h - radius);
  ctx.lineTo(x, y + radius);
  ctx.quadraticCurveTo(x, y, x + radius, y);
  ctx.closePath();
}

export class ChartCanvasRenderer {
  private canvas: HTMLCanvasElement;
  private ctx: CanvasRenderingContext2D;
  private width = 0;
  private height = 0;
  private dpr = 1;
  private rightAxisW = 78;

  constructor(canvas: HTMLCanvasElement) {
    this.canvas = canvas;
    const context = canvas.getContext('2d', { alpha: false });
    if (!context) {
      throw new Error('Unable to acquire 2D canvas context');
    }
    this.ctx = context;
  }

  resize(cssWidth: number, cssHeight: number): void {
    const w = Math.max(240, Math.floor(cssWidth));
    const h = Math.max(180, Math.floor(cssHeight));
    const dpr = Math.min(window.devicePixelRatio || 1, 2.5);
    if (w !== this.width || h !== this.height || dpr !== this.dpr) {
      this.width = w;
      this.height = h;
      this.dpr = dpr;
      this.canvas.width = Math.floor(w * dpr);
      this.canvas.height = Math.floor(h * dpr);
    }
  }

  getBarIndexAtX(cssX: number, viewRange: ViewRange, totalBars: number): number | null {
    if (totalBars <= 0) return null;
    const g = computeChartGeometry(this.width, this.height, viewRange, this.rightAxisW);
    if (cssX < g.plotLeft || cssX > g.plotRight) return null;
    const rel = Math.floor((cssX - g.plotLeft) / g.stepX);
    const idx = Math.max(viewRange.startIndex, Math.min(viewRange.endIndex, viewRange.startIndex + rel));
    return idx >= 0 && idx < totalBars ? idx : null;
  }

  getAnchorFractionAtX(cssX: number, viewRange: ViewRange): number {
    const g = computeChartGeometry(this.width, this.height, viewRange, this.rightAxisW);
    if (g.plotWidth <= 0) return 0.5;
    return Math.max(0, Math.min(1, (cssX - g.plotLeft) / g.plotWidth));
  }

  getPlotWidth(viewRange: ViewRange): number {
    return computeChartGeometry(this.width, this.height, viewRange, this.rightAxisW).plotWidth;
  }

  render(state: ChartRenderState): void {
    const { width, height, dpr, ctx } = this;
    if (width <= 0 || height <= 0) return;

    ctx.save();
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

    // Clear background
    ctx.fillStyle = COLORS.bg;
    ctx.fillRect(0, 0, width, height);

    const {
      bars,
      viewRange: rawViewRange,
      chartType,
      showHighLow,
      showVolumeProfile,
      timespan,
      timeZone,
      hoverBarIndex,
      hoverY,
    } = state;

    const maxIdx = Math.max(0, bars.length - 1);
    const startIndex = Math.max(0, Math.min(maxIdx, rawViewRange.startIndex));
    const endIndex = Math.max(startIndex, Math.min(maxIdx, rawViewRange.endIndex));
    const viewRange: ViewRange = { startIndex, endIndex };

    const extents = computeVisibleExtents(bars, viewRange, chartType);
    if (!extents || bars.length === 0) {
      const emptyG = computeChartGeometry(width, height, viewRange, this.rightAxisW);
      ctx.strokeStyle = COLORS.divider;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(0, emptyG.priceBottom + PANE_GAP / 2 + 0.5);
      ctx.lineTo(width, emptyG.priceBottom + PANE_GAP / 2 + 0.5);
      ctx.moveTo(emptyG.plotRight + 0.5, 0);
      ctx.lineTo(emptyG.plotRight + 0.5, emptyG.volBottom);
      ctx.moveTo(0, emptyG.volBottom + 0.5);
      ctx.lineTo(width, emptyG.volBottom + 0.5);
      ctx.stroke();
      ctx.restore();
      return;
    }

    const { priceMin, priceMax, maxVolume, high, highIndex, low, lowIndex } = extents;
    const usableH = Math.max(138, height - BOTTOM_AXIS_H - TOP_PAD - PANE_GAP);
    const volHeightPre = Math.max(64, Math.round(usableH * 0.25));
    const priceHeightPre = Math.max(74, usableH - volHeightPre);
    const targetPriceTicks = Math.max(3, Math.min(8, Math.floor(priceHeightPre / 52)));
    const priceTicks = computeNiceTicks(priceMin, priceMax, targetPriceTicks);

    // Shared Volume-at-Price (VAP) profile for both optional right-side bars and POC line
    const volumeProfile =
      showVolumeProfile || showHighLow
        ? computeVolumeProfile(bars, viewRange, DEFAULT_VAP_BINS)
        : null;

    const maxAbsPrice = Math.max(Math.abs(priceMin), Math.abs(priceMax));
    const priceDecimals = inferPriceDecimals(bars, viewRange, priceTicks);
    const tickDecimals = inferTickDecimals(priceTicks, priceDecimals, maxAbsPrice);
    const activeCloseBar = bars[viewRange.endIndex];

    // Measure required right-axis width across ticks and worst-case pills (zero hover jitter)
    let neededW = 0;
    ctx.font = '500 10.5px "JetBrains Mono", ui-monospace, monospace';
    for (const tick of priceTicks) {
      neededW = Math.max(neededW, ctx.measureText(formatPrice(tick, tickDecimals)).width + 14);
    }
    ctx.font = '500 10px "JetBrains Mono", ui-monospace, monospace';
    neededW = Math.max(neededW, ctx.measureText(formatCompactVolume(maxVolume)).width + 14);

    ctx.font = '600 10px "JetBrains Mono", ui-monospace, monospace';
    for (const label of [
      formatPrice(priceMax, priceDecimals),
      formatPrice(priceMin, priceDecimals),
      formatPrice(activeCloseBar.c, priceDecimals),
    ]) {
      neededW = Math.max(neededW, ctx.measureText(label).width + 16);
    }

    if (showHighLow) {
      ctx.font = '700 10px "JetBrains Mono", ui-monospace, monospace';
      const markerLabels = [
        `H ${formatPrice(high, priceDecimals)}`,
        `L ${formatPrice(low, priceDecimals)}`,
      ];
      if (volumeProfile) {
        markerLabels.push(`POC ${formatPrice(volumeProfile.pocPrice, priceDecimals)}`);
      }
      for (const label of markerLabels) {
        neededW = Math.max(neededW, ctx.measureText(label).width + 16);
      }
    }

    const isCompact = width < 520;
    const minRightAxisW = isCompact ? 64 : 74;
    const maxRightAxisW = isCompact
      ? Math.max(64, Math.min(116, Math.floor(width * 0.32)))
      : Math.max(74, Math.min(148, Math.floor(width * 0.3)));
    this.rightAxisW = Math.max(minRightAxisW, Math.min(maxRightAxisW, Math.ceil(neededW / 2) * 2));

    const g = computeChartGeometry(width, height, viewRange, this.rightAxisW);

    // Pane divider & axis borders
    ctx.strokeStyle = COLORS.divider;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(0, g.priceBottom + PANE_GAP / 2 + 0.5);
    ctx.lineTo(width, g.priceBottom + PANE_GAP / 2 + 0.5);
    ctx.moveTo(g.plotRight + 0.5, 0);
    ctx.lineTo(g.plotRight + 0.5, g.volBottom);
    ctx.moveTo(0, g.volBottom + 0.5);
    ctx.lineTo(width, g.volBottom + 0.5);
    ctx.stroke();

    const priceSpan = Math.max(1e-9, priceMax - priceMin);
    const priceToY = (p: number) =>
      g.priceTop + (1 - (p - priceMin) / priceSpan) * g.priceHeight;
    const volToY = (v: number) =>
      g.volBottom - Math.max(0, Math.min(1, v / maxVolume)) * (g.volHeight - 10);
    const indexToX = (idx: number) =>
      g.plotLeft + (idx - viewRange.startIndex + 0.5) * g.stepX;

    // Horizontal price grid + right axis ticks (auto-fit font size to axis width)
    const maxTickW = Math.max(20, g.rightAxisW - 10);
    const priceTickFontSizes = [10.5, 9.5, 9, 8.5, 8, 7.5];
    const priceTickLabels = priceTicks.map((tick) => formatPrice(tick, tickDecimals));
    let priceTickFont = '500 10.5px "JetBrains Mono", ui-monospace, monospace';
    for (const sz of priceTickFontSizes) {
      priceTickFont = `500 ${sz}px "JetBrains Mono", ui-monospace, monospace`;
      ctx.font = priceTickFont;
      if (priceTickLabels.every((lbl) => ctx.measureText(lbl).width <= maxTickW)) break;
    }
    ctx.font = priceTickFont;
    ctx.textAlign = 'left';
    ctx.textBaseline = 'middle';

    for (let i = 0; i < priceTicks.length; i++) {
      const y = Math.round(priceToY(priceTicks[i])) + 0.5;
      if (y < g.priceTop + 6 || y > g.priceBottom - 6) continue;
      ctx.strokeStyle = COLORS.grid;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(g.plotLeft, y);
      ctx.lineTo(g.plotRight, y);
      ctx.stroke();

      ctx.fillStyle = COLORS.axisText;
      ctx.fillText(priceTickLabels[i], g.plotRight + 7, y, maxTickW);
    }

    // Volume axis label & top/mid ticks
    ctx.fillStyle = COLORS.volAxisText;
    ctx.font = '600 9.5px "JetBrains Mono", ui-monospace, monospace';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'top';
    ctx.fillText('VOL', g.plotLeft + 2, g.volTop + 2);

    const volMidTick = maxVolume / 2;
    const volTicks = [maxVolume, volMidTick];
    const volTickLabels = volTicks.map((vt) => formatCompactVolume(vt));
    const volTickFontSizes = [10, 9, 8.5, 8, 7.5];
    let volTickFont = '500 10px "JetBrains Mono", ui-monospace, monospace';
    for (const sz of volTickFontSizes) {
      volTickFont = `500 ${sz}px "JetBrains Mono", ui-monospace, monospace`;
      ctx.font = volTickFont;
      if (volTickLabels.every((lbl) => ctx.measureText(lbl).width <= maxTickW)) break;
    }
    ctx.font = volTickFont;
    ctx.textBaseline = 'middle';
    for (let i = 0; i < volTicks.length; i++) {
      const y = Math.round(volToY(volTicks[i])) + 0.5;
      if (y < g.volTop + 6 || y > g.volBottom - 8) continue;
      ctx.strokeStyle = COLORS.grid;
      ctx.beginPath();
      ctx.moveTo(g.plotLeft, y);
      ctx.lineTo(g.plotRight, y);
      ctx.stroke();
      ctx.fillStyle = COLORS.volAxisText;
      ctx.fillText(volTickLabels[i], g.plotRight + 7, y, maxTickW);
    }

    // X-axis vertical grid & labels (aligned to day starts / 12:00 on multi-day intraday)
    const maxLabels = Math.max(3, Math.min(10, Math.floor(g.plotWidth / 96)));
    const xTicks = selectXAxisTicks(bars, viewRange, timespan, timeZone, maxLabels, g.plotWidth);

    ctx.font = '500 10px "JetBrains Mono", ui-monospace, monospace';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';

    let lastLabelRight = -Infinity;
    for (const tick of xTicks) {
      const x = Math.round(indexToX(tick.index)) + 0.5;
      ctx.strokeStyle = tick.isMajor ? COLORS.gridMajor : COLORS.grid;
      ctx.beginPath();
      ctx.moveTo(x, g.priceTop);
      ctx.lineTo(x, g.volBottom);
      ctx.stroke();

      const textW = ctx.measureText(tick.label).width;
      const left = x - textW / 2;
      if (left > lastLabelRight + 8 && x + textW / 2 < g.plotRight + 24) {
        ctx.fillStyle = tick.isMajor ? COLORS.axisTextMajor : COLORS.axisText;
        ctx.fillText(tick.label, x, g.volBottom + BOTTOM_AXIS_H / 2 + 0.5);
        lastLabelRight = x + textW / 2;
      }
    }

    // Clip to plot panes for series rendering
    ctx.save();
    ctx.beginPath();
    ctx.rect(g.plotLeft, g.priceTop, g.plotWidth, g.priceHeight);
    ctx.clip();

    // Optional right-side Volume-at-Price (VAP) horizontal histogram (behind price & lines)
    if (showVolumeProfile && volumeProfile && volumeProfile.maxBinVolume > 0) {
      const maxProfileW = Math.min(140, Math.round(g.plotWidth * 0.24));
      const gapDev = Math.max(1, Math.round(dpr));
      const rightDev = Math.round(g.plotRight * dpr);
      ctx.save();
      ctx.shadowBlur = 0;
      ctx.fillStyle = COLORS.volumeBar;
      for (const bin of volumeProfile.bins) {
        if (!(bin.volume > 0)) continue;
        const topDev = Math.round(priceToY(bin.priceHigh) * dpr);
        const botDev = Math.round(priceToY(bin.priceLow) * dpr);
        const hDev = Math.max(1, botDev - topDev - gapDev);
        const wDev = Math.max(
          1,
          Math.round((bin.volume / volumeProfile.maxBinVolume) * maxProfileW * dpr)
        );
        ctx.fillRect((rightDev - wDev) / dpr, topDev / dpr, wDev / dpr, hDev / dpr);
      }
      ctx.restore();
    }

    // Optional Period High / Low / Point of Control horizontal lines
    const highY = priceToY(high);
    const lowY = priceToY(low);
    const pocY = volumeProfile ? priceToY(volumeProfile.pocPrice) : null;
    if (showHighLow) {
      ctx.save();
      ctx.setLineDash([4, 4]);
      ctx.lineWidth = 1;

      ctx.strokeStyle = COLORS.markerHigh;
      ctx.globalAlpha = 0.72;
      ctx.beginPath();
      ctx.moveTo(g.plotLeft, Math.round(highY) + 0.5);
      ctx.lineTo(g.plotRight, Math.round(highY) + 0.5);
      ctx.stroke();

      if (pocY !== null) {
        ctx.strokeStyle = COLORS.markerPoc;
        ctx.globalAlpha = 0.78;
        ctx.beginPath();
        ctx.moveTo(g.plotLeft, Math.round(pocY) + 0.5);
        ctx.lineTo(g.plotRight, Math.round(pocY) + 0.5);
        ctx.stroke();
      }

      ctx.strokeStyle = COLORS.markerLow;
      ctx.globalAlpha = 0.72;
      ctx.beginPath();
      ctx.moveTo(g.plotLeft, Math.round(lowY) + 0.5);
      ctx.lineTo(g.plotRight, Math.round(lowY) + 0.5);
      ctx.stroke();
      ctx.restore();
    }

    // Price Series (Candlestick default or Line)
    if (chartType === 'line') {
      const grad = ctx.createLinearGradient(0, g.priceTop, 0, g.priceBottom);
      grad.addColorStop(0, COLORS.lineFillTop);
      grad.addColorStop(1, COLORS.lineFillBottom);

      ctx.beginPath();
      for (let i = viewRange.startIndex; i <= viewRange.endIndex; i++) {
        const x = indexToX(i);
        const y = priceToY(bars[i].c);
        if (i === viewRange.startIndex) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      }
      ctx.strokeStyle = COLORS.lineStroke;
      ctx.lineWidth = g.barCount > 240 ? 1.4 : 1.8;
      ctx.lineJoin = 'round';
      ctx.lineCap = 'round';
      ctx.stroke();

      // Area fill under line
      const lastX = indexToX(viewRange.endIndex);
      const firstX = indexToX(viewRange.startIndex);
      ctx.lineTo(lastX, g.priceBottom);
      ctx.lineTo(firstX, g.priceBottom);
      ctx.closePath();
      ctx.fillStyle = grad;
      ctx.fill();
    } else {
      const bodyW = Math.max(1, Math.min(18, Math.floor(g.stepX * 0.68)));
      const halfW = bodyW / 2;

      for (let i = viewRange.startIndex; i <= viewRange.endIndex; i++) {
        const b = bars[i];
        const x = indexToX(i);
        const cx = Math.round(x) + 0.5;
        const isUp = b.c >= b.o;
        const openY = priceToY(b.o);
        const closeY = priceToY(b.c);
        const barHighY = priceToY(b.h);
        const barLowY = priceToY(b.l);

        // Wick
        ctx.strokeStyle = isUp ? COLORS.upWick : COLORS.downWick;
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(cx, barHighY);
        ctx.lineTo(cx, barLowY);
        ctx.stroke();

        // Body
        const bodyTop = Math.min(openY, closeY);
        const bodyH = Math.max(1.2, Math.abs(closeY - openY));
        ctx.fillStyle = isUp ? COLORS.upFill : COLORS.downFill;
        if (bodyW <= 1) {
          ctx.fillRect(Math.floor(x), bodyTop, 1, bodyH);
        } else {
          ctx.fillRect(Math.round(x - halfW), bodyTop, bodyW, bodyH);
        }
      }
    }

    // Live pulsing-style dot at latest bar when Live WS is active (both line and candlestick)
    if (state.isLiveActive && viewRange.endIndex === bars.length - 1) {
      const lx = indexToX(viewRange.endIndex);
      const ly = priceToY(bars[viewRange.endIndex].c);
      ctx.beginPath();
      ctx.arc(lx, ly, 5, 0, Math.PI * 2);
      ctx.fillStyle = COLORS.lineGlow;
      ctx.fill();
      ctx.beginPath();
      ctx.arc(lx, ly, 2.5, 0, Math.PI * 2);
      ctx.fillStyle = COLORS.lineStroke;
      ctx.fill();
    }

    // Subtle extremum rings on the high and low bars
    if (showHighLow) {
      const hx = indexToX(highIndex);
      ctx.beginPath();
      ctx.arc(hx, highY, 4.5, 0, Math.PI * 2);
      ctx.fillStyle = COLORS.markerHighGlow;
      ctx.fill();
      ctx.beginPath();
      ctx.arc(hx, highY, 2.2, 0, Math.PI * 2);
      ctx.fillStyle = COLORS.markerHigh;
      ctx.fill();

      const lx = indexToX(lowIndex);
      ctx.beginPath();
      ctx.arc(lx, lowY, 4.5, 0, Math.PI * 2);
      ctx.fillStyle = COLORS.markerLowGlow;
      ctx.fill();
      ctx.beginPath();
      ctx.arc(lx, lowY, 2.2, 0, Math.PI * 2);
      ctx.fillStyle = COLORS.markerLow;
      ctx.fill();
    }

    ctx.restore(); // End price clip

    // Volume bars aligned 1:1 with price bars above (solid flat gray, no accents/shadows)
    ctx.save();
    ctx.beginPath();
    ctx.rect(g.plotLeft, g.volTop, g.plotWidth, g.volHeight);
    ctx.clip();
    ctx.shadowBlur = 0;

    const volBarW = Math.max(1.5, Math.min(26, g.stepX * 0.72));
    const volHalfW = volBarW / 2;

    for (let i = viewRange.startIndex; i <= viewRange.endIndex; i++) {
      const b = bars[i];
      const x = indexToX(i);
      const isHovered = hoverBarIndex === i;
      const rawTopY = volToY(b.v);
      const barH = b.v > 0 ? Math.max(2, g.volBottom - rawTopY) : 0;
      if (barH <= 0) continue;
      const topY = g.volBottom - barH;
      const drawX = volBarW <= 1.5 ? Math.floor(x) : Math.round(x - volHalfW);
      const drawW = volBarW <= 1.5 ? volBarW : Math.round(volBarW);

      ctx.fillStyle = isHovered ? COLORS.volumeBarHover : COLORS.volumeBar;
      ctx.fillRect(drawX, topY, drawW, barH);
    }
    ctx.restore(); // End volume clip

    const drawRightAxisPill = (
      centerY: number,
      text: string,
      textColor: string,
      bgColor: string,
      borderColor: string,
      weight: '600' | '700',
      pillH: number
    ) => {
      const pillW = g.rightAxisW - 6;
      const pillX = g.plotRight + 3;
      const pillY = Math.round(
        Math.max(g.priceTop, Math.min(g.priceBottom - pillH, centerY - pillH / 2))
      );
      const padX = 4;
      const maxTextW = Math.max(12, pillW - padX * 2);
      drawRoundedRect(ctx, pillX, pillY, pillW, pillH, 3);
      ctx.fillStyle = bgColor;
      ctx.fill();
      ctx.strokeStyle = borderColor;
      ctx.lineWidth = 1;
      ctx.stroke();
      ctx.fillStyle = textColor;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      const fontSizes = [10, 9.5, 9, 8.5, 8, 7.5, 7];
      for (const sz of fontSizes) {
        ctx.font = `${weight} ${sz}px "JetBrains Mono", ui-monospace, monospace`;
        if (ctx.measureText(text).width <= maxTextW) break;
      }
      ctx.fillText(text, pillX + padX, pillY + pillH / 2 + 0.5, maxTextW);
    };

    // Right-axis High / POC / Low pills with vertical separation so they never collide
    const markerPills: Array<{ y: number; text: string; color: string; bg: string }> = [];
    if (showHighLow) {
      markerPills.push({
        y: highY,
        text: `H ${formatPrice(high, priceDecimals)}`,
        color: COLORS.markerHigh,
        bg: '#0a2233',
      });
      if (volumeProfile && pocY !== null) {
        markerPills.push({
          y: pocY,
          text: `POC ${formatPrice(volumeProfile.pocPrice, priceDecimals)}`,
          color: COLORS.markerPoc,
          bg: COLORS.markerPocBg,
        });
      }
      markerPills.push({
        y: lowY,
        text: `L ${formatPrice(low, priceDecimals)}`,
        color: COLORS.markerLow,
        bg: '#2b180b',
      });

      const minGap = 18;
      const minY = g.priceTop + 9;
      const maxY = g.priceBottom - 9;
      markerPills.sort((a, b) => a.y - b.y);
      for (const p of markerPills) p.y = Math.max(minY, Math.min(maxY, p.y));
      for (let i = 1; i < markerPills.length; i++) {
        if (markerPills[i].y - markerPills[i - 1].y < minGap) {
          markerPills[i].y = markerPills[i - 1].y + minGap;
        }
      }
      if (markerPills[markerPills.length - 1].y > maxY) {
        markerPills[markerPills.length - 1].y = maxY;
        for (let i = markerPills.length - 2; i >= 0; i--) {
          if (markerPills[i + 1].y - markerPills[i].y < minGap) {
            markerPills[i].y = markerPills[i + 1].y - minGap;
          }
        }
      }

      for (const p of markerPills) {
        drawRightAxisPill(p.y, p.text, p.color, p.bg, p.color, '700', 16);
      }
    }

    // Latest close pill on right axis (skip if colliding with separated H/POC/L markers)
    const latestY = priceToY(activeCloseBar.c);
    const pillClampedY = Math.max(g.priceTop + 9, Math.min(g.priceBottom - 9, latestY));
    const closeTooCloseToMarker = markerPills.some((p) => Math.abs(pillClampedY - p.y) < 17);
    if (!closeTooCloseToMarker) {
      drawRightAxisPill(
        pillClampedY,
        formatPrice(activeCloseBar.c, priceDecimals),
        COLORS.axisTextStrong,
        '#0e1928',
        COLORS.pillBorder,
        '600',
        16
      );
    }

    // Crosshair
    if (
      hoverBarIndex !== null &&
      hoverBarIndex >= viewRange.startIndex &&
      hoverBarIndex <= viewRange.endIndex
    ) {
      const hb = bars[hoverBarIndex];
      const cx = Math.round(indexToX(hoverBarIndex)) + 0.5;

      ctx.save();
      ctx.strokeStyle = COLORS.crosshair;
      ctx.lineWidth = 1;
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(cx, g.priceTop);
      ctx.lineTo(cx, g.volBottom);
      ctx.stroke();

      if (hoverY !== null && hoverY >= g.priceTop && hoverY <= g.priceBottom) {
        const hy = Math.round(hoverY) + 0.5;
        ctx.beginPath();
        ctx.moveTo(g.plotLeft, hy);
        ctx.lineTo(g.plotRight, hy);
        ctx.stroke();
      }
      ctx.restore();

      // Highlight dot on line chart
      if (chartType === 'line') {
        const cy = priceToY(hb.c);
        ctx.beginPath();
        ctx.arc(cx, cy, 4, 0, Math.PI * 2);
        ctx.fillStyle = COLORS.lineStroke;
        ctx.fill();
        ctx.strokeStyle = COLORS.bg;
        ctx.lineWidth = 1.5;
        ctx.stroke();
      }

      // Crosshair right-axis price pill
      if (hoverY !== null && hoverY >= g.priceTop && hoverY <= g.priceBottom) {
        const hoveredPrice = priceMin + (1 - (hoverY - g.priceTop) / g.priceHeight) * priceSpan;
        drawRightAxisPill(
          hoverY,
          formatPrice(hoveredPrice, priceDecimals),
          COLORS.pillText,
          COLORS.pillBg,
          COLORS.pillBorder,
          '600',
          17
        );
      }

      // Crosshair bottom-axis timestamp pill
      const tsLabel = formatBarCrosshairLabel(hb, timespan, timeZone);
      ctx.font = '600 10px "JetBrains Mono", ui-monospace, monospace';
      const labelW = ctx.measureText(tsLabel).width + 12;
      const pillH = 17;
      const pillX = Math.max(2, Math.min(width - labelW - 2, Math.round(cx - labelW / 2)));
      const pillY = g.volBottom + 3;
      drawRoundedRect(ctx, pillX, pillY, labelW, pillH, 3);
      ctx.fillStyle = COLORS.pillBg;
      ctx.fill();
      ctx.strokeStyle = COLORS.pillBorder;
      ctx.lineWidth = 1;
      ctx.stroke();
      ctx.fillStyle = COLORS.pillText;
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.fillText(tsLabel, pillX + labelW / 2, pillY + pillH / 2 + 0.5);
    }

    ctx.restore();
  }
}
