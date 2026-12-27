import type { BarTimespan, ChartType, OhlcvBar, ViewRange } from '../types/chart';
import {
  computeNiceTicks,
  computeVisibleExtents,
  formatBarAxisLabel,
  formatBarCrosshairLabel,
  formatCompactVolume,
  formatPrice,
} from './chartMath';

const COLORS = {
  bg: '#090d12',
  volBg: '#0b111a',
  grid: '#151c27',
  divider: '#263449',
  axisText: '#7f93af',
  volAxisText: '#91a4be',
  axisTextStrong: '#d6e1f0',

  // Line chart
  lineStroke: '#38bdf8',
  lineFillTop: 'rgba(56, 189, 248, 0.22)',
  lineFillBottom: 'rgba(56, 189, 248, 0.0)',
  lineGlow: 'rgba(56, 189, 248, 0.35)',

  // Candles & volume
  upFill: '#10b981',
  upWick: '#34d399',
  upVolume: 'rgba(16, 185, 129, 0.72)',
  upVolumeHover: '#34d399',
  upVolumeEdge: 'rgba(52, 211, 153, 0.92)',

  downFill: '#ef4444',
  downWick: '#f87171',
  downVolume: 'rgba(239, 68, 68, 0.72)',
  downVolumeHover: '#f87171',
  downVolumeEdge: 'rgba(248, 113, 113, 0.92)',

  // Exact marker palette from apps/price-ladder-viewer/src/engine/LadderCanvasRenderer.ts
  markerHigh: '#38bdf8',
  markerHighGlow: 'rgba(56, 189, 248, 0.24)',
  markerLow: '#fb923c',
  markerLowGlow: 'rgba(251, 146, 60, 0.24)',

  // Crosshair & pills
  crosshair: 'rgba(148, 163, 184, 0.42)',
  pillBg: '#1b2638',
  pillBorder: '#334663',
  pillText: '#e5edf8',
};

const RIGHT_AXIS_W = 72;
const BOTTOM_AXIS_H = 24;
const TOP_PAD = 12;
const PANE_GAP = 8;

export interface ChartRenderState {
  bars: ReadonlyArray<OhlcvBar>;
  viewRange: ViewRange;
  chartType: ChartType;
  showHighLow: boolean;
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
  viewRange: ViewRange
): ChartGeometry {
  const plotLeft = 8;
  const plotRight = Math.max(plotLeft + 40, cssWidth - RIGHT_AXIS_W);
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
    const g = computeChartGeometry(this.width, this.height, viewRange);
    if (cssX < g.plotLeft || cssX > g.plotRight) return null;
    const rel = Math.floor((cssX - g.plotLeft) / g.stepX);
    const idx = Math.max(viewRange.startIndex, Math.min(viewRange.endIndex, viewRange.startIndex + rel));
    return idx >= 0 && idx < totalBars ? idx : null;
  }

  getAnchorFractionAtX(cssX: number, viewRange: ViewRange): number {
    const g = computeChartGeometry(this.width, this.height, viewRange);
    if (g.plotWidth <= 0) return 0.5;
    return Math.max(0, Math.min(1, (cssX - g.plotLeft) / g.plotWidth));
  }

  getPlotWidth(viewRange: ViewRange): number {
    return computeChartGeometry(this.width, this.height, viewRange).plotWidth;
  }

  render(state: ChartRenderState): void {
    const { width, height, dpr, ctx } = this;
    if (width <= 0 || height <= 0) return;

    ctx.save();
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

    // Clear background + subtle volume pane tint for clear visual separation
    ctx.fillStyle = COLORS.bg;
    ctx.fillRect(0, 0, width, height);

    const { bars, viewRange, chartType, showHighLow, timespan, timeZone, hoverBarIndex, hoverY } =
      state;
    const g = computeChartGeometry(width, height, viewRange);

    ctx.fillStyle = COLORS.volBg;
    ctx.fillRect(0, g.priceBottom + PANE_GAP / 2, width, g.volBottom - (g.priceBottom + PANE_GAP / 2));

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

    const extents = computeVisibleExtents(bars, viewRange, chartType);
    if (!extents || bars.length === 0) {
      ctx.restore();
      return;
    }

    const { priceMin, priceMax, maxVolume, high, highIndex, low, lowIndex } = extents;
    const priceSpan = Math.max(1e-9, priceMax - priceMin);
    const priceToY = (p: number) =>
      g.priceTop + (1 - (p - priceMin) / priceSpan) * g.priceHeight;
    const volToY = (v: number) =>
      g.volBottom - Math.max(0, Math.min(1, v / maxVolume)) * (g.volHeight - 10);
    const indexToX = (idx: number) =>
      g.plotLeft + (idx - viewRange.startIndex + 0.5) * g.stepX;

    // Horizontal price grid + right axis ticks
    const targetPriceTicks = Math.max(3, Math.min(8, Math.floor(g.priceHeight / 52)));
    const priceTicks = computeNiceTicks(priceMin, priceMax, targetPriceTicks);
    ctx.font = '500 10.5px "JetBrains Mono", ui-monospace, monospace';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'middle';

    for (const tick of priceTicks) {
      const y = Math.round(priceToY(tick)) + 0.5;
      if (y < g.priceTop + 6 || y > g.priceBottom - 6) continue;
      ctx.strokeStyle = COLORS.grid;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(g.plotLeft, y);
      ctx.lineTo(g.plotRight, y);
      ctx.stroke();

      ctx.fillStyle = COLORS.axisText;
      ctx.fillText(formatPrice(tick), g.plotRight + 7, y);
    }

    // Volume axis label & top/mid ticks
    ctx.fillStyle = COLORS.volAxisText;
    ctx.font = '600 9.5px "JetBrains Mono", ui-monospace, monospace';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'top';
    ctx.fillText('VOL', g.plotLeft + 2, g.volTop + 2);

    const volMidTick = maxVolume / 2;
    const volTicks = [maxVolume, volMidTick];
    ctx.font = '500 10px "JetBrains Mono", ui-monospace, monospace';
    ctx.textBaseline = 'middle';
    for (const vt of volTicks) {
      const y = Math.round(volToY(vt)) + 0.5;
      if (y < g.volTop + 6 || y > g.volBottom - 8) continue;
      ctx.strokeStyle = COLORS.grid;
      ctx.beginPath();
      ctx.moveTo(g.plotLeft, y);
      ctx.lineTo(g.plotRight, y);
      ctx.stroke();
      ctx.fillStyle = COLORS.volAxisText;
      ctx.fillText(formatCompactVolume(vt), g.plotRight + 7, y);
    }

    // X-axis vertical grid & labels
    const firstBar = bars[viewRange.startIndex];
    const lastBar = bars[viewRange.endIndex];
    const spansMultipleDays = firstBar.tradingDate !== lastBar.tradingDate;
    const showYearOnDaily =
      (timespan === 'day' || timespan === 'week') &&
      firstBar.tradingDate.slice(0, 4) !== lastBar.tradingDate.slice(0, 4);
    const maxLabels = Math.max(3, Math.min(10, Math.floor(g.plotWidth / 96)));
    const labelStep = Math.max(1, Math.ceil(g.barCount / maxLabels));

    ctx.font = '500 10px "JetBrains Mono", ui-monospace, monospace';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';

    let lastLabelRight = -Infinity;
    for (let i = viewRange.startIndex; i <= viewRange.endIndex; i += labelStep) {
      const x = Math.round(indexToX(i)) + 0.5;
      ctx.strokeStyle = COLORS.grid;
      ctx.beginPath();
      ctx.moveTo(x, g.priceTop);
      ctx.lineTo(x, g.volBottom);
      ctx.stroke();

      const label = formatBarAxisLabel(
        bars[i],
        timespan,
        timeZone,
        spansMultipleDays,
        showYearOnDaily
      );
      const textW = ctx.measureText(label).width;
      const left = x - textW / 2;
      if (left > lastLabelRight + 10 && x + textW / 2 < g.plotRight + 24) {
        ctx.fillStyle = COLORS.axisText;
        ctx.fillText(label, x, g.volBottom + BOTTOM_AXIS_H / 2 + 0.5);
        lastLabelRight = x + textW / 2;
      }
    }

    // Clip to plot panes for series rendering
    ctx.save();
    ctx.beginPath();
    ctx.rect(g.plotLeft, g.priceTop, g.plotWidth, g.priceHeight);
    ctx.clip();

    // Optional Period High / Low horizontal lines (price-ladder-viewer marker palette)
    const highY = priceToY(high);
    const lowY = priceToY(low);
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

      ctx.strokeStyle = COLORS.markerLow;
      ctx.beginPath();
      ctx.moveTo(g.plotLeft, Math.round(lowY) + 0.5);
      ctx.lineTo(g.plotRight, Math.round(lowY) + 0.5);
      ctx.stroke();
      ctx.restore();
    }

    // Price Series (Line default or Candlestick)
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

      // Live pulsing-style dot at latest bar when Live WS is active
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

    // Volume bars aligned 1:1 with price bars above
    ctx.save();
    ctx.beginPath();
    ctx.rect(g.plotLeft, g.volTop, g.plotWidth, g.volHeight);
    ctx.clip();

    const volBarW = Math.max(1.5, Math.min(26, g.stepX * 0.76));
    const volHalfW = volBarW / 2;

    for (let i = viewRange.startIndex; i <= viewRange.endIndex; i++) {
      const b = bars[i];
      const x = indexToX(i);
      const isUp =
        i > 0 && chartType === 'line' ? b.c >= bars[i - 1].c : b.c >= b.o;
      const isHovered = hoverBarIndex === i;
      const rawTopY = volToY(b.v);
      const barH = b.v > 0 ? Math.max(2, g.volBottom - rawTopY) : 0;
      if (barH <= 0) continue;
      const topY = g.volBottom - barH;
      const drawX = volBarW <= 1.5 ? Math.floor(x) : Math.round(x - volHalfW);
      const drawW = volBarW <= 1.5 ? volBarW : Math.round(volBarW);

      ctx.fillStyle = isUp
        ? isHovered
          ? COLORS.upVolumeHover
          : COLORS.upVolume
        : isHovered
          ? COLORS.downVolumeHover
          : COLORS.downVolume;
      ctx.fillRect(drawX, topY, drawW, barH);

      if (drawW >= 2) {
        ctx.fillStyle = isUp ? COLORS.upVolumeEdge : COLORS.downVolumeEdge;
        ctx.fillRect(drawX, topY, drawW, 1);
      }
    }
    ctx.restore(); // End volume clip

    // Right-axis High / Low pills (drawn above grid ticks)
    if (showHighLow) {
      const drawMarkerPill = (y: number, text: string, color: string, bg: string) => {
        const clampedY = Math.max(g.priceTop + 9, Math.min(g.priceBottom - 9, y));
        ctx.font = '700 10px "JetBrains Mono", ui-monospace, monospace';
        const pillW = RIGHT_AXIS_W - 6;
        const pillH = 16;
        const pillX = g.plotRight + 3;
        const pillY = Math.round(clampedY - pillH / 2);
        drawRoundedRect(ctx, pillX, pillY, pillW, pillH, 3);
        ctx.fillStyle = bg;
        ctx.fill();
        ctx.strokeStyle = color;
        ctx.lineWidth = 1;
        ctx.stroke();
        ctx.fillStyle = color;
        ctx.textAlign = 'left';
        ctx.textBaseline = 'middle';
        ctx.fillText(text, pillX + 5, pillY + pillH / 2 + 0.5);
      };

      let adjustedHighY = highY;
      let adjustedLowY = lowY;
      if (Math.abs(adjustedLowY - adjustedHighY) < 18) {
        const mid = (adjustedHighY + adjustedLowY) / 2;
        adjustedHighY = mid - 9;
        adjustedLowY = mid + 9;
      }

      drawMarkerPill(adjustedHighY, `H ${formatPrice(high)}`, COLORS.markerHigh, '#0a2233');
      drawMarkerPill(adjustedLowY, `L ${formatPrice(low)}`, COLORS.markerLow, '#2b180b');
    }

    // Latest close pill on right axis (only when not hovering over price pane)
    const activeCloseBar = bars[viewRange.endIndex];
    const latestY = priceToY(activeCloseBar.c);
    const pillClampedY = Math.max(g.priceTop + 9, Math.min(g.priceBottom - 9, latestY));
    const closeTooCloseToMarker =
      showHighLow && (Math.abs(pillClampedY - highY) < 16 || Math.abs(pillClampedY - lowY) < 16);
    if (!closeTooCloseToMarker) {
      const pillW = RIGHT_AXIS_W - 6;
      const pillH = 16;
      const pillX = g.plotRight + 3;
      const pillY = Math.round(pillClampedY - pillH / 2);
      drawRoundedRect(ctx, pillX, pillY, pillW, pillH, 3);
      ctx.fillStyle = '#0e1928';
      ctx.fill();
      ctx.strokeStyle = COLORS.pillBorder;
      ctx.lineWidth = 1;
      ctx.stroke();
      ctx.fillStyle = COLORS.axisTextStrong;
      ctx.font = '600 10px "JetBrains Mono", ui-monospace, monospace';
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      ctx.fillText(formatPrice(activeCloseBar.c), pillX + 5, pillY + pillH / 2 + 0.5);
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
        const pillW = RIGHT_AXIS_W - 6;
        const pillH = 17;
        const pillX = g.plotRight + 3;
        const pillY = Math.round(
          Math.max(g.priceTop, Math.min(g.priceBottom - pillH, hoverY - pillH / 2))
        );
        drawRoundedRect(ctx, pillX, pillY, pillW, pillH, 3);
        ctx.fillStyle = COLORS.pillBg;
        ctx.fill();
        ctx.strokeStyle = COLORS.pillBorder;
        ctx.lineWidth = 1;
        ctx.stroke();
        ctx.fillStyle = COLORS.pillText;
        ctx.font = '600 10px "JetBrains Mono", ui-monospace, monospace';
        ctx.textAlign = 'left';
        ctx.textBaseline = 'middle';
        ctx.fillText(formatPrice(hoveredPrice), pillX + 5, pillY + pillH / 2 + 0.5);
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
