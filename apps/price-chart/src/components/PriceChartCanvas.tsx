import React, { useEffect, useRef, useState } from 'react';
import { ChartCanvasRenderer } from '../engine/ChartCanvasRenderer';
import { panViewRange, zoomViewRange } from '../engine/chartMath';
import type { BarTimespan, ChartType, OhlcvBar, ViewRange } from '../types/chart';

interface PriceChartCanvasProps {
  bars: ReadonlyArray<OhlcvBar>;
  viewRange: ViewRange;
  chartType: ChartType;
  showHighLow: boolean;
  showVolumeProfile: boolean;
  timespan: BarTimespan;
  timeZone: string;
  isLiveActive: boolean;
  onChangeViewRange: (next: ViewRange) => void;
  onResetZoom: () => void;
  onHoverBarChange: (bar: OhlcvBar | null, index: number | null) => void;
}

export const PriceChartCanvas: React.FC<PriceChartCanvasProps> = ({
  bars,
  viewRange,
  chartType,
  showHighLow,
  showVolumeProfile,
  timespan,
  timeZone,
  isLiveActive,
  onChangeViewRange,
  onResetZoom,
  onHoverBarChange,
}) => {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const rendererRef = useRef<ChartCanvasRenderer | null>(null);

  const [hoverBarIndex, setHoverBarIndex] = useState<number | null>(null);
  const [hoverY, setHoverY] = useState<number | null>(null);
  const [sizeTick, setSizeTick] = useState(0);

  const dragRef = useRef<{
    pointerId: number;
    startX: number;
    startRange: ViewRange;
  } | null>(null);

  const stateRef = useRef({
    bars,
    viewRange,
    onChangeViewRange,
    onHoverBarChange,
  });
  stateRef.current = { bars, viewRange, onChangeViewRange, onHoverBarChange };

  // Mount Canvas Renderer & ResizeObserver
  useEffect(() => {
    const host = hostRef.current;
    const canvas = canvasRef.current;
    if (!host || !canvas) return;

    const renderer = new ChartCanvasRenderer(canvas);
    rendererRef.current = renderer;

    const handleResize = () => {
      const rect = host.getBoundingClientRect();
      renderer.resize(rect.width, rect.height);
      setSizeTick((t) => t + 1);
    };

    handleResize();
    const ro = new ResizeObserver(handleResize);
    ro.observe(host);

    return () => {
      ro.disconnect();
      rendererRef.current = null;
    };
  }, []);

  // Re-render whenever chart state or canvas dimensions change
  useEffect(() => {
    const renderer = rendererRef.current;
    if (!renderer) return;
    const rafId = window.requestAnimationFrame(() => {
      renderer.render({
        bars,
        viewRange,
        chartType,
        showHighLow,
        showVolumeProfile,
        timespan,
        timeZone,
        hoverBarIndex,
        hoverY,
        isLiveActive,
      });
    });
    return () => window.cancelAnimationFrame(rafId);
  }, [
    bars,
    viewRange,
    chartType,
    showHighLow,
    showVolumeProfile,
    timespan,
    timeZone,
    hoverBarIndex,
    hoverY,
    isLiveActive,
    sizeTick,
  ]);

  // Attach non-passive wheel listener for smooth zoom around cursor
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;

    const onWheel = (e: WheelEvent) => {
      const renderer = rendererRef.current;
      const { bars: curBars, viewRange: curRange, onChangeViewRange: applyRange } =
        stateRef.current;
      if (!renderer || curBars.length <= 1) return;
      e.preventDefault();

      const rect = canvas.getBoundingClientRect();
      const x = e.clientX - rect.left;
      const anchor = renderer.getAnchorFractionAtX(x, curRange);
      const factor = e.deltaY < 0 ? 0.84 : 1.19;
      applyRange(zoomViewRange(curRange, curBars.length, anchor, factor));
    };

    canvas.addEventListener('wheel', onWheel, { passive: false });
    return () => canvas.removeEventListener('wheel', onWheel);
  }, []);

  // Escape resets zoom (unless typing in a form field)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      const target = e.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === 'INPUT' ||
          target.tagName === 'TEXTAREA' ||
          target.tagName === 'SELECT' ||
          target.isContentEditable)
      ) {
        return;
      }
      onResetZoom();
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [onResetZoom]);

  const handlePointerDown = (e: React.PointerEvent<HTMLCanvasElement>) => {
    if (e.button !== 0 || bars.length <= 1) return;
    e.currentTarget.setPointerCapture(e.pointerId);
    dragRef.current = {
      pointerId: e.pointerId,
      startX: e.clientX,
      startRange: viewRange,
    };
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const renderer = rendererRef.current;
    const canvas = canvasRef.current;
    if (!renderer || !canvas) return;

    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;

    if (dragRef.current && dragRef.current.pointerId === e.pointerId) {
      const plotW = Math.max(1, renderer.getPlotWidth(dragRef.current.startRange));
      const span = dragRef.current.startRange.endIndex - dragRef.current.startRange.startIndex + 1;
      const deltaPx = e.clientX - dragRef.current.startX;
      const deltaBars = -(deltaPx / plotW) * span;
      onChangeViewRange(panViewRange(dragRef.current.startRange, bars.length, deltaBars));
      setHoverBarIndex(null);
      setHoverY(null);
      onHoverBarChange(null, null);
      return;
    }

    const idx = renderer.getBarIndexAtX(x, viewRange, bars.length);
    setHoverBarIndex(idx);
    setHoverY(y);
    onHoverBarChange(idx !== null ? bars[idx] ?? null : null, idx);
  };

  const handlePointerUp = (e: React.PointerEvent<HTMLCanvasElement>) => {
    if (dragRef.current && dragRef.current.pointerId === e.pointerId) {
      dragRef.current = null;
      if (e.currentTarget.hasPointerCapture(e.pointerId)) {
        e.currentTarget.releasePointerCapture(e.pointerId);
      }
    }
  };

  const handlePointerLeave = () => {
    if (!dragRef.current) {
      setHoverBarIndex(null);
      setHoverY(null);
      onHoverBarChange(null, null);
    }
  };

  return (
    <div ref={hostRef} className="chart-canvas-host">
      <canvas
        ref={canvasRef}
        className="chart-canvas"
        onPointerDown={handlePointerDown}
        onPointerMove={handlePointerMove}
        onPointerUp={handlePointerUp}
        onPointerCancel={handlePointerUp}
        onPointerLeave={handlePointerLeave}
        onDoubleClick={onResetZoom}
        aria-label="Interactive price and volume chart"
      />
    </div>
  );
};
