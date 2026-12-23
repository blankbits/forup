import React, { useCallback, useEffect, useRef, useState } from 'react';
import { feedHub } from '../engine/FeedHub';
import { LadderCanvasRenderer } from '../engine/LadderCanvasRenderer';
import {
  formatCompactNumber,
  formatPrice,
  formatSize,
  getExchangeLabel,
  inferInstrumentSpec,
  priceToTick,
} from '../engine/priceUtils';
import type {
  AssetClass,
  ConnectionState,
  FeedSourceMode,
  InstrumentSpec,
  LadderDisplayConfig,
  LadderFrameHeader,
  TimeSalesPrint,
} from '../types/market';

interface PriceLadderPanelProps {
  ladderId: string;
  spec: InstrumentSpec;
  index: number;
  totalCount: number;
  focused: boolean;
  mobileHidden?: boolean;
  isDragging: boolean;
  dropEdge: 'before' | 'after' | null;
  feedMode: FeedSourceMode;
  customApiKey: string;
  connectionStatus: { state: ConnectionState; message: string };
  onFocus: () => void;
  onChangeSpec: (nextSpec: InstrumentSpec) => void;
  onRemove: () => void;
  onMoveLeft: () => void;
  onMoveRight: () => void;
  onDragStart: (e: React.DragEvent<HTMLElement>) => void;
  onDragOver: (e: React.DragEvent<HTMLElement>) => void;
  onDragLeave: () => void;
  onDrop: (e: React.DragEvent<HTMLElement>) => void;
  onDragEnd: () => void;
  onTelemetrySample: (sample: {
    fps: number;
    paintMs: number;
    msgPerSec: number;
    workerProcessUs: number;
    wireLatencyMs: number;
  }) => void;
}

const DEFAULT_SHOW_TAPE = true;

const DEFAULT_DISPLAY: LadderDisplayConfig = {
  showDeltaCols: false,
  showTradeCols: true,
  showVapCol: true,
  showDepthBars: true,
  showGhostTrail: true,
  autoCenter: false,
  rowHeight: 21,
  groupMult: 1,
};

export const PriceLadderPanel: React.FC<PriceLadderPanelProps> = ({
  ladderId,
  spec,
  index,
  totalCount,
  focused,
  mobileHidden = false,
  isDragging,
  dropEdge,
  feedMode,
  customApiKey,
  connectionStatus,
  onFocus,
  onChangeSpec,
  onRemove,
  onMoveLeft,
  onMoveRight,
  onDragStart,
  onDragOver,
  onDragLeave,
  onDrop,
  onDragEnd,
  onTelemetrySample,
}) => {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const rendererRef = useRef<LadderCanvasRenderer | null>(null);

  const [display, setDisplay] = useState<LadderDisplayConfig>(DEFAULT_DISPLAY);
  const [showTape, setShowTape] = useState(DEFAULT_SHOW_TAPE);
  const [symbolInput, setSymbolInput] = useState(spec.symbol);
  const [assetClassInput, setAssetClassInput] = useState<AssetClass>(spec.assetClass);
  const [bootstrapError, setBootstrapError] = useState<string | null>(null);

  // Throttled 10Hz HUD state so React never re-renders on hot ticks
  const [hud, setHud] = useState<LadderFrameHeader | null>(null);
  const [prints, setPrints] = useState<TimeSalesPrint[]>([]);

  const latestHeaderRef = useRef<LadderFrameHeader | null>(null);
  const latestPrintsRef = useRef<TimeSalesPrint[]>([]);
  const centerTickRef = useRef<number>(priceToTick(spec.referencePrice, spec.tickSize));
  const rowCountRef = useRef<number>(36);
  const displayRef = useRef<LadderDisplayConfig>(display);
  displayRef.current = display;

  const isDraggingPanRef = useRef(false);
  const dragStartYRef = useRef(0);
  const dragStartTickRef = useRef(0);

  // Unified touch / pointer gesture & inertia refs
  const activePointersRef = useRef<
    Map<number, { startX: number; startY: number; x: number; y: number; type: string }>
  >(new Map());
  const lastTapRef = useRef<{ time: number; x: number; y: number } | null>(null);
  const lastTouchRecenterMsRef = useRef(0);
  const twoFingerStartRef = useRef<{ time: number; maxMoved: number } | null>(null);
  const lastMoveRef = useRef<{ time: number; y: number } | null>(null);
  const velocityRef = useRef(0);
  const momentumRafRef = useRef<number | null>(null);

  const stopMomentum = useCallback(() => {
    if (momentumRafRef.current !== null) {
      cancelAnimationFrame(momentumRafRef.current);
      momentumRafRef.current = null;
    }
    velocityRef.current = 0;
  }, []);

  const recenterNow = useCallback(() => {
    stopMomentum();
    feedHub.centerLadder(ladderId);
  }, [ladderId, stopMomentum]);

  useEffect(() => stopMomentum, [stopMomentum]);

  // Keep consolidated symbol input + asset selector synced with active spec
  useEffect(() => {
    setSymbolInput(spec.symbol);
    setAssetClassInput(spec.assetClass);
  }, [spec.symbol, spec.assetClass]);

  // Mount Canvas Renderer & ResizeObserver
  useEffect(() => {
    const canvas = canvasRef.current;
    const host = hostRef.current;
    if (!canvas || !host) return;

    const renderer = new LadderCanvasRenderer(canvas, spec, displayRef.current);
    rendererRef.current = renderer;

    const handleResize = () => {
      const rect = host.getBoundingClientRect();
      const rows = renderer.resize(rect.width, rect.height);
      if (rows !== rowCountRef.current) {
        rowCountRef.current = rows;
        feedHub.updateViewport(
          ladderId,
          centerTickRef.current,
          rows,
          displayRef.current.groupMult,
          displayRef.current.showGhostTrail,
          displayRef.current.autoCenter
        );
      }
    };

    handleResize();
    const ro = new ResizeObserver(handleResize);
    ro.observe(host);

    return () => {
      ro.disconnect();
      renderer.destroy();
      rendererRef.current = null;
    };
  }, [ladderId]);

  // Update renderer spec & register instrument with worker
  useEffect(() => {
    centerTickRef.current = priceToTick(spec.referencePrice, spec.tickSize);
    setBootstrapError(null);
    rendererRef.current?.setSpec(spec);

    feedHub.registerLadder(
      ladderId,
      spec,
      centerTickRef.current,
      rowCountRef.current,
      displayRef.current.groupMult,
      displayRef.current.showGhostTrail,
      displayRef.current.autoCenter,
      (frame) => {
        centerTickRef.current = frame.header.centerTick;
        latestHeaderRef.current = frame.header;
        latestPrintsRef.current = frame.recentPrints;
        rendererRef.current?.pushFrame(frame);
      }
    );

    return () => {
      feedHub.unregisterLadder(ladderId);
    };
  }, [ladderId, spec]);

  // Automatic REST bootstrap snapshot when viewing live/delayed Massive streams
  useEffect(() => {
    const isLiveMassive = feedMode === 'massive-realtime' || feedMode === 'massive-delayed';
    if (!isLiveMassive) {
      setBootstrapError(null);
      return;
    }

    let cancelled = false;
    const headers: Record<string, string> = {};
    if (customApiKey.trim()) {
      headers['x-massive-api-key'] = customApiKey.trim();
    }

    const qs = new URLSearchParams({
      symbol: spec.symbol,
      assetClass: spec.assetClass,
    });

    fetch(`/api/bootstrap?${qs.toString()}`, { headers })
      .then((res) => res.json())
      .then((data) => {
        if (cancelled) return;
        if (!data || !data.ok) {
          setBootstrapError(data?.message || 'Unable to load initial snapshot');
          return;
        }
        setBootstrapError(null);
        const now = Date.now();
        feedHub.applyBootstrap(ladderId, {
          session: data.session ?? null,
          quote: data.quote
            ? {
                kind: 'quote',
                symbol: spec.symbol,
                bidPrice: data.quote.bidPrice,
                bidSize: data.quote.bidSize,
                askPrice: data.quote.askPrice,
                askSize: data.quote.askSize,
                bidExchange: data.quote.bidExchange ?? 0,
                askExchange: data.quote.askExchange ?? 0,
                timestampMs: data.quote.timestampMs ?? now,
                exchangeTimestampMs: data.quote.timestampMs ?? now,
                receivedAtMs: now,
              }
            : null,
          trades: Array.isArray(data.trades)
            ? data.trades.map(
                (t: {
                  price: number;
                  size: number;
                  exchange?: number;
                  timestampMs?: number;
                }) => ({
                  kind: 'trade' as const,
                  symbol: spec.symbol,
                  price: t.price,
                  size: t.size,
                  exchange: t.exchange ?? 0,
                  sideHint: 0 as const,
                  timestampMs: t.timestampMs ?? now,
                  exchangeTimestampMs: t.timestampMs ?? now,
                  receivedAtMs: now,
                })
              )
            : [],
        });
      })
      .catch((err) => {
        if (!cancelled) {
          setBootstrapError(`Snapshot unavailable: ${String(err)}`);
        }
      });

    return () => {
      cancelled = true;
    };
  }, [ladderId, spec.symbol, spec.assetClass, feedMode, customApiKey]);

  // Sync display config changes to renderer + worker
  useEffect(() => {
    const renderer = rendererRef.current;
    const host = hostRef.current;
    if (renderer && host) {
      renderer.setDisplay(display);
      const rect = host.getBoundingClientRect();
      const rows = renderer.resize(rect.width, rect.height);
      rowCountRef.current = rows;
    }
    feedHub.updateViewport(
      ladderId,
      centerTickRef.current,
      rowCountRef.current,
      display.groupMult,
      display.showGhostTrail,
      display.autoCenter
    );
  }, [ladderId, display]);

  // Throttled 10Hz HUD + telemetry refresh
  useEffect(() => {
    const id = window.setInterval(() => {
      const h = latestHeaderRef.current;
      if (h) {
        setHud(h);
        if (showTape) {
          setPrints(latestPrintsRef.current);
        }
        const tel = rendererRef.current?.getTelemetry();
        if (tel) {
          onTelemetrySample({
            fps: tel.fps,
            paintMs: tel.paintMs,
            msgPerSec: h.msgPerSec,
            workerProcessUs: h.workerProcessUs,
            wireLatencyMs: h.wireLatencyMs,
          });
        }
      }
    }, 100);
    return () => window.clearInterval(id);
  }, [showTape, onTelemetrySample]);

  // Spacebar instant center when focused
  useEffect(() => {
    if (!focused) return;
    const onKeyDown = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === 'INPUT' || tag === 'SELECT' || tag === 'TEXTAREA') return;
      if (e.code === 'Space') {
        e.preventDefault();
        recenterNow();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [focused, recenterNow]);

  const scrollByTicks = useCallback(
    (deltaRows: number) => {
      const nextCenter = centerTickRef.current - deltaRows * displayRef.current.groupMult;
      centerTickRef.current = nextCenter;
      if (displayRef.current.autoCenter) {
        setDisplay((prev) => ({ ...prev, autoCenter: false }));
      }
      feedHub.updateViewport(
        ladderId,
        nextCenter,
        rowCountRef.current,
        displayRef.current.groupMult,
        displayRef.current.showGhostTrail,
        false
      );
    },
    [ladderId]
  );

  const startTouchMomentum = useCallback(
    (initialVelocityPxPerMs: number) => {
      stopMomentum();
      let v = Math.max(-2.5, Math.min(2.5, initialVelocityPxPerMs));
      let residualPx = 0;
      let lastTime = performance.now();

      const step = (now: number) => {
        const dt = Math.min(48, Math.max(1, now - lastTime));
        lastTime = now;
        residualPx += v * dt;
        const rowH = displayRef.current.rowHeight;
        const rowStep = Math.trunc(residualPx / rowH);
        if (rowStep !== 0) {
          residualPx -= rowStep * rowH;
          // Dragging down (positive dy) moves centerTick up -> scrollByTicks(-rowStep)
          scrollByTicks(-rowStep);
        }
        v *= Math.pow(0.91, dt / 16.67);
        if (Math.abs(v) > 0.05) {
          momentumRafRef.current = requestAnimationFrame(step);
        } else {
          momentumRafRef.current = null;
          velocityRef.current = 0;
        }
      };

      momentumRafRef.current = requestAnimationFrame(step);
    },
    [scrollByTicks, stopMomentum]
  );

  // Attach native non-passive wheel listener so preventDefault never triggers console errors
  useEffect(() => {
    const host = hostRef.current;
    if (!host) return;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      stopMomentum();
      const step = e.deltaY > 0 ? 2 : -2;
      scrollByTicks(step);
    };
    host.addEventListener('wheel', onWheel, { passive: false });
    return () => {
      host.removeEventListener('wheel', onWheel);
    };
  }, [scrollByTicks, stopMomentum]);

  const handlePointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    onFocus();
    stopMomentum();

    // Middle-click anywhere on canvas instantly recenters (classic TT MD Trader shortcut)
    if (e.pointerType === 'mouse' && e.button === 1) {
      e.preventDefault();
      recenterNow();
      return;
    }
    if (e.pointerType === 'mouse' && e.button !== 0) return;

    const now = performance.now();
    activePointersRef.current.set(e.pointerId, {
      startX: e.clientX,
      startY: e.clientY,
      x: e.clientX,
      y: e.clientY,
      type: e.pointerType,
    });

    try {
      e.currentTarget.setPointerCapture(e.pointerId);
    } catch {
      // ignore pointer capture failures on synthetic events
    }

    if (activePointersRef.current.size === 2 && e.pointerType === 'touch') {
      // Cancel single-finger pan when a second finger touches down (2-finger tap gesture)
      isDraggingPanRef.current = false;
      twoFingerStartRef.current = { time: now, maxMoved: 0 };
      return;
    }

    if (activePointersRef.current.size === 1) {
      isDraggingPanRef.current = true;
      dragStartYRef.current = e.clientY;
      dragStartTickRef.current = centerTickRef.current;
      lastMoveRef.current = { time: now, y: e.clientY };
      velocityRef.current = 0;
    }
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const rect = hostRef.current?.getBoundingClientRect();
    if (rect && e.pointerType === 'mouse') {
      rendererRef.current?.setHoverY(e.clientY - rect.top);
    }

    const pt = activePointersRef.current.get(e.pointerId);
    if (pt) {
      pt.x = e.clientX;
      pt.y = e.clientY;
      if (twoFingerStartRef.current) {
        const moved = Math.hypot(pt.x - pt.startX, pt.y - pt.startY);
        if (moved > twoFingerStartRef.current.maxMoved) {
          twoFingerStartRef.current.maxMoved = moved;
        }
      }
    }

    if (!isDraggingPanRef.current || activePointersRef.current.size !== 1) return;

    const now = performance.now();
    if (e.pointerType === 'touch' && lastMoveRef.current) {
      const dt = now - lastMoveRef.current.time;
      if (dt > 0) {
        const instV = (e.clientY - lastMoveRef.current.y) / dt;
        velocityRef.current = velocityRef.current * 0.6 + instV * 0.4;
      }
    }
    lastMoveRef.current = { time: now, y: e.clientY };

    const dy = e.clientY - dragStartYRef.current;
    const rowDelta = Math.round(dy / displayRef.current.rowHeight);
    const nextCenter = dragStartTickRef.current + rowDelta * displayRef.current.groupMult;
    if (nextCenter !== centerTickRef.current) {
      centerTickRef.current = nextCenter;
      if (displayRef.current.autoCenter) {
        setDisplay((prev) => ({ ...prev, autoCenter: false }));
      }
      feedHub.updateViewport(
        ladderId,
        nextCenter,
        rowCountRef.current,
        displayRef.current.groupMult,
        displayRef.current.showGhostTrail,
        false
      );
    }
  };

  const handlePointerUpOrCancel = (e: React.PointerEvent<HTMLDivElement>, cancelled: boolean) => {
    const pt = activePointersRef.current.get(e.pointerId);
    activePointersRef.current.delete(e.pointerId);

    if (e.pointerType !== 'mouse') {
      rendererRef.current?.setHoverY(null);
    }

    try {
      if (e.currentTarget.hasPointerCapture(e.pointerId)) {
        e.currentTarget.releasePointerCapture(e.pointerId);
      }
    } catch {
      // ignore release failures
    }

    const now = performance.now();

    // 2-finger tap recenter gesture
    if (!cancelled && twoFingerStartRef.current && activePointersRef.current.size === 0) {
      const dt = now - twoFingerStartRef.current.time;
      const moved = twoFingerStartRef.current.maxMoved;
      twoFingerStartRef.current = null;
      isDraggingPanRef.current = false;
      if (dt <= 350 && moved < 20) {
        lastTouchRecenterMsRef.current = now;
        recenterNow();
      }
      return;
    }

    if (activePointersRef.current.size > 0) return;
    isDraggingPanRef.current = false;

    if (cancelled || !pt) return;

    const totalMoved = Math.hypot(e.clientX - pt.startX, e.clientY - pt.startY);

    if (e.pointerType !== 'mouse') {
      // Double-tap recenter (touch / pen)
      if (totalMoved < 12) {
        const prev = lastTapRef.current;
        if (
          prev &&
          now - prev.time <= 300 &&
          Math.hypot(e.clientX - prev.x, e.clientY - prev.y) < 28
        ) {
          lastTapRef.current = null;
          lastTouchRecenterMsRef.current = now;
          recenterNow();
          return;
        }
        lastTapRef.current = { time: now, x: e.clientX, y: e.clientY };
        return;
      }

      // Light flick inertia on touch drags
      if (e.pointerType === 'touch' && Math.abs(velocityRef.current) > 0.25) {
        startTouchMomentum(velocityRef.current);
      }
    }
  };

  const handleDoubleClick = () => {
    // Ignore synthesized dblclick right after a custom touch double-tap / 2-finger tap
    if (performance.now() - lastTouchRecenterMsRef.current < 450) return;
    recenterNow();
  };

  const handleAuxClick = (e: React.MouseEvent<HTMLDivElement>) => {
    if (e.button === 1) {
      e.preventDefault();
    }
  };

  const handleMouseLeave = () => {
    rendererRef.current?.setHoverY(null);
  };

  const handleSymbolSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = symbolInput.trim().toUpperCase();
    if (!cleaned) {
      setSymbolInput(spec.symbol);
      return;
    }
    const nextSpec = inferInstrumentSpec(cleaned, assetClassInput);
    onChangeSpec(nextSpec);
  };

  const lastPrice = hud?.lastPrice ?? 0;
  const openPrice = hud?.openPrice ?? 0;
  const netChange = lastPrice > 0 && openPrice > 0 ? lastPrice - openPrice : 0;
  const pctChange = openPrice > 0 ? (netChange / openPrice) * 100 : 0;
  const spreadTicks =
    hud && hud.bestBidTick >= 0 && hud.bestAskTick >= 0
      ? hud.bestAskTick - hud.bestBidTick
      : 0;

  const totalDepth = (hud?.totalBidDepth ?? 0) + (hud?.totalAskDepth ?? 0);
  const bidRatioPct = totalDepth > 0 ? Math.round(((hud?.totalBidDepth ?? 0) / totalDepth) * 100) : 50;

  const bidVenue = hud ? getExchangeLabel(hud.bestBidExchange, spec.assetClass) : '';
  const askVenue = hud ? getExchangeLabel(hud.bestAskExchange, spec.assetClass) : '';

  const alertMessage =
    bootstrapError || (connectionStatus.state === 'error' ? connectionStatus.message : null);

  return (
    <section
      className={`ladder-panel ${focused ? 'focused' : ''} ${
        mobileHidden ? 'mobile-hidden' : ''
      } ${isDragging ? 'dragging' : ''} ${
        dropEdge === 'before' ? 'drop-before' : dropEdge === 'after' ? 'drop-after' : ''
      }`}
      onMouseDown={onFocus}
      onDragOver={onDragOver}
      onDragLeave={onDragLeave}
      onDrop={onDrop}
      aria-label={`${spec.symbol} price ladder`}
    >
      {/* Header Strip */}
      <div className="ladder-header">
        <div className="ladder-header-top">
          <div className="symbol-picker-wrap">
            <span
              className="drag-handle"
              draggable
              onDragStart={onDragStart}
              onDragEnd={onDragEnd}
              title="Drag to rearrange ladder"
              aria-label={`Drag to reorder ${spec.symbol}`}
            >
              ⋮⋮
            </span>

            <form
              className="add-symbol-form ladder-symbol-form"
              onSubmit={handleSymbolSubmit}
            >
              <input
                type="text"
                className="add-symbol-input ladder-symbol-input"
                placeholder="Symbol…"
                value={symbolInput}
                onChange={(e) => setSymbolInput(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === 'Escape') {
                    setSymbolInput(spec.symbol);
                    e.currentTarget.blur();
                  }
                }}
                aria-label="Symbol"
              />
              <select
                className="add-symbol-select"
                value={assetClassInput}
                onChange={(e) => {
                  const nextClass = e.target.value as AssetClass;
                  setAssetClassInput(nextClass);
                  const sym = symbolInput.trim().toUpperCase() || spec.symbol;
                  onChangeSpec(inferInstrumentSpec(sym, nextClass));
                }}
                aria-label="Asset type"
              >
                <option value="stocks">Eq</option>
                <option value="futures">Fut</option>
                <option value="options">Opt</option>
                <option value="crypto">Cry</option>
                <option value="forex">FX</option>
              </select>
              <button type="submit" className="btn btn-xs btn-primary">
                Go
              </button>
            </form>
          </div>

          <div className="control-group" style={{ flexShrink: 0 }}>
            <span className="status-pill" title={connectionStatus.message}>
              <span className={`status-dot ${connectionStatus.state}`} />
              {hud?.isL1Only ? 'L1' : 'L2'}
            </span>
            <button
              type="button"
              className="btn btn-ghost btn-xs"
              onClick={onMoveLeft}
              disabled={index === 0}
              title="Move ladder left"
              aria-label={`Move ${spec.symbol} ladder left`}
            >
              ←
            </button>
            <button
              type="button"
              className="btn btn-ghost btn-xs"
              onClick={onMoveRight}
              disabled={index >= totalCount - 1}
              title="Move ladder right"
              aria-label={`Move ${spec.symbol} ladder right`}
            >
              →
            </button>
            <button
              type="button"
              className="btn btn-ghost btn-xs"
              onClick={onRemove}
              title="Remove ladder"
              aria-label={`Close ${spec.symbol} ladder`}
            >
              ✕
            </button>
          </div>
        </div>

        {alertMessage && (
          <div className="ladder-alert-banner" role="alert">
            {alertMessage}
          </div>
        )}

        {/* Live Market Metrics (click Last Price to recenter) */}
        <div className="stats-ribbon">
          <button
            type="button"
            className="last-price-block"
            onClick={recenterNow}
            title="Click to recenter ladder on midpoint"
          >
            <span
              className={`last-price-val ${
                hud?.lastSide === 1 ? 'up' : hud?.lastSide === -1 ? 'down' : ''
              }`}
            >
              {lastPrice > 0 ? formatPrice(lastPrice, spec.decimals, spec.priceFormat) : '—'}
            </span>
            {openPrice > 0 && (
              <span className={`change-val ${netChange >= 0 ? 'up' : 'down'}`}>
                {netChange >= 0 ? '+' : ''}
                {netChange.toFixed(Math.min(4, spec.decimals))} ({pctChange >= 0 ? '+' : ''}
                {pctChange.toFixed(2)}%)
              </span>
            )}
          </button>

          <div className="mini-stats">
            <div className="mini-stat">
              <span className="mini-stat-label">SPRD</span>
              <span className="mini-stat-val">{spreadTicks}t</span>
            </div>
            <div className="mini-stat">
              <span className="mini-stat-label">VOL</span>
              <span className="mini-stat-val">{formatCompactNumber(hud?.totalVolume ?? 0)}</span>
            </div>
            <div className="mini-stat">
              <span className="mini-stat-label">VWAP</span>
              <span className="mini-stat-val" style={{ color: '#fbbf24' }}>
                {hud && hud.vwap > 0
                  ? formatPrice(hud.vwap, spec.decimals, spec.priceFormat)
                  : '—'}
              </span>
            </div>
            {(bidVenue || askVenue) && (
              <div className="mini-stat">
                <span className="mini-stat-label">BBO</span>
                <span className="mini-stat-val">
                  {bidVenue || '—'}/{askVenue || '—'}
                </span>
              </div>
            )}
          </div>
        </div>

        {/* Order Book Imbalance Pressure Bar */}
        <div className="imbalance-bar-wrap" title="Visible Bid vs Ask Liquidity Imbalance">
          <span style={{ color: '#60a5fa', minWidth: 32 }}>{bidRatioPct}%</span>
          <div className="imbalance-track">
            <div className="imbalance-bid-fill" style={{ width: `${bidRatioPct}%` }} />
          </div>
          <span style={{ color: '#f87171', minWidth: 32, textAlign: 'right' }}>
            {100 - bidRatioPct}%
          </span>
        </div>
      </div>

      {/* Ladder Action Controls */}
      <div className="ladder-controls">
        <div className="control-group">
          <button
            type="button"
            className={`btn btn-xs ${display.autoCenter ? 'btn-toggle-on' : ''}`}
            onClick={() => setDisplay((d) => ({ ...d, autoCenter: !d.autoCenter }))}
            title="Auto-recenter when inside market drifts near edge"
          >
            Auto
          </button>

          <select
            className="control-select"
            aria-label="Tick aggregation grouping"
            value={display.groupMult}
            onChange={(e) =>
              setDisplay((d) => ({ ...d, groupMult: Number(e.target.value) || 1 }))
            }
            title="Price tick grouping multiplier"
          >
            <option value={1}>1× ({spec.tickSize})</option>
            <option value={2}>2×</option>
            <option value={4}>4×</option>
            <option value={5}>5×</option>
            <option value={10}>10×</option>
            <option value={25}>25×</option>
          </select>

          <select
            className="control-select"
            aria-label="Row height density"
            value={display.rowHeight}
            onChange={(e) =>
              setDisplay((d) => ({ ...d, rowHeight: Number(e.target.value) || 21 }))
            }
            title="Row height density"
          >
            <option value={18}>Compact</option>
            <option value={21}>Standard</option>
            <option value={25}>Large</option>
          </select>
        </div>

        <div className="control-group">
          <button
            type="button"
            className={`btn btn-xs ${display.showDeltaCols ? 'btn-toggle-on' : ''}`}
            onClick={() => setDisplay((d) => ({ ...d, showDeltaCols: !d.showDeltaCols }))}
            title="Toggle Pulling/Stacking Delta columns"
          >
            Δ
          </button>
          <button
            type="button"
            className={`btn btn-xs ${display.showTradeCols ? 'btn-toggle-on' : ''}`}
            onClick={() => setDisplay((d) => ({ ...d, showTradeCols: !d.showTradeCols }))}
            title="Toggle Inside Trade Print columns"
          >
            Trd
          </button>
          <button
            type="button"
            className={`btn btn-xs ${display.showVapCol ? 'btn-toggle-on' : ''}`}
            onClick={() => setDisplay((d) => ({ ...d, showVapCol: !d.showVapCol }))}
            title="Toggle Volume-at-Price histogram"
          >
            VAP
          </button>
          <button
            type="button"
            className={`btn btn-xs ${display.showGhostTrail ? 'btn-toggle-on' : ''}`}
            onClick={() => setDisplay((d) => ({ ...d, showGhostTrail: !d.showGhostTrail }))}
            title="Show fading trail of recently visited L1 BBO levels"
          >
            Trail
          </button>
          <button
            type="button"
            className={`btn btn-xs ${showTape ? 'btn-toggle-on' : ''}`}
            onClick={() => setShowTape((v) => !v)}
            title="Toggle live Time & Sales tape"
          >
            Tape
          </button>
          <button
            type="button"
            className="btn btn-ghost btn-xs"
            onClick={() => feedHub.resetDeltas(ladderId)}
            title="Clear pulling/stacking deltas"
          >
            Clr Δ
          </button>
          <button
            type="button"
            className="btn btn-ghost btn-xs"
            onClick={() => {
              feedHub.resetSession(ladderId);
              feedHub.resetDeltas(ladderId);
              setDisplay({ ...DEFAULT_DISPLAY });
              setShowTape(DEFAULT_SHOW_TAPE);
            }}
            title="Reset columns to defaults & clear session stats"
          >
            Reset
          </button>
        </div>
      </div>

      {/* Main High-Frequency Canvas + Optional Time & Sales */}
      <div className="ladder-body">
        <div
          ref={hostRef}
          className="canvas-host"
          onPointerDown={handlePointerDown}
          onPointerMove={handlePointerMove}
          onPointerUp={(e) => handlePointerUpOrCancel(e, false)}
          onPointerCancel={(e) => handlePointerUpOrCancel(e, true)}
          onAuxClick={handleAuxClick}
          onDoubleClick={handleDoubleClick}
          onMouseLeave={handleMouseLeave}
        >
          <canvas ref={canvasRef} />
        </div>

        {showTape && (
          <aside className="tape-panel" aria-label="Time and Sales">
            <div className="tape-header">
              <span>TIME &amp; SALES</span>
              <span>SZ</span>
            </div>
            <div className="tape-list">
              {prints.map((p) => (
                <div
                  key={p.id}
                  className={`tape-row ${p.side >= 0 ? 'buy' : 'sell'}`}
                >
                  <span>{formatPrice(p.price, spec.decimals, spec.priceFormat)}</span>
                  <span>{formatSize(p.size, spec.assetClass)}</span>
                  <span className="tape-venue">
                    {getExchangeLabel(p.exchange, spec.assetClass)}
                  </span>
                </div>
              ))}
            </div>
          </aside>
        )}
      </div>

      {/* Footer Hints */}
      <div className="ladder-footer">
        <span>Double-click / Double-tap / Space to center</span>
        <span>Drag / Wheel to scroll</span>
      </div>
    </section>
  );
};
