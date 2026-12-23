import React, { useCallback, useEffect, useRef, useState } from 'react';
import { feedHub } from '../engine/FeedHub';
import { LadderCanvasRenderer } from '../engine/LadderCanvasRenderer';
import {
  formatCompactNumber,
  formatPrice,
  formatSize,
  getExchangeLabel,
  inferInstrumentSpec,
  INSTRUMENT_CATALOG,
  priceToTick,
} from '../engine/priceUtils';
import type {
  AssetClass,
  ConnectionState,
  FeedSourceMode,
  InstrumentSpec,
  LadderDisplayConfig,
  LadderFrameHeader,
  LaserLine,
  TimeSalesPrint,
} from '../types/market';

interface PriceLadderPanelProps {
  ladderId: string;
  spec: InstrumentSpec;
  index: number;
  totalCount: number;
  focused: boolean;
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

const LASER_COLORS = ['#38bdf8', '#f59e0b', '#e879f9', '#34d399'];

const DEFAULT_DISPLAY: LadderDisplayConfig = {
  showDeltaCols: true,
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
  const [showTape, setShowTape] = useState(false);
  const [customTicker, setCustomTicker] = useState('');
  const [customAssetClass, setCustomAssetClass] = useState<AssetClass | 'auto'>('auto');
  const [laserLines, setLaserLines] = useState<LaserLine[]>([]);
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

  const recenterNow = useCallback(() => {
    feedHub.centerLadder(ladderId);
  }, [ladderId]);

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
    setLaserLines([]);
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

  // Sync laser lines into canvas renderer
  useEffect(() => {
    rendererRef.current?.setLaserLines(laserLines);
  }, [laserLines]);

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

  const scrollByTicks = useCallback((deltaRows: number) => {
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
  }, [ladderId]);

  // Attach native non-passive wheel listener so preventDefault never triggers console errors
  useEffect(() => {
    const host = hostRef.current;
    if (!host) return;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      const step = e.deltaY > 0 ? 2 : -2;
      scrollByTicks(step);
    };
    host.addEventListener('wheel', onWheel, { passive: false });
    return () => {
      host.removeEventListener('wheel', onWheel);
    };
  }, [scrollByTicks]);

  const handleMouseDown = (e: React.MouseEvent<HTMLDivElement>) => {
    onFocus();
    // Middle-click anywhere on canvas instantly recenters (classic TT MD Trader shortcut)
    if (e.button === 1) {
      e.preventDefault();
      recenterNow();
      return;
    }
    if (e.button !== 0) return;
    isDraggingPanRef.current = true;
    dragStartYRef.current = e.clientY;
    dragStartTickRef.current = centerTickRef.current;
  };

  const handleDoubleClick = () => {
    recenterNow();
  };

  const handleAuxClick = (e: React.MouseEvent<HTMLDivElement>) => {
    if (e.button === 1) {
      e.preventDefault();
    }
  };

  const handleMouseMove = (e: React.MouseEvent<HTMLDivElement>) => {
    const rect = hostRef.current?.getBoundingClientRect();
    if (!rect) return;
    const localY = e.clientY - rect.top;
    rendererRef.current?.setHoverY(localY);

    if (isDraggingPanRef.current) {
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
    }
  };

  const handleMouseUp = (e: React.MouseEvent<HTMLDivElement>) => {
    const moved = Math.abs(e.clientY - dragStartYRef.current);
    isDraggingPanRef.current = false;

    // Single click on Marker column (or Alt+Click anywhere) toggles a TT Laser Line
    if (moved < 4 && e.button === 0) {
      const rect = hostRef.current?.getBoundingClientRect();
      const renderer = rendererRef.current;
      if (!rect || !renderer) return;
      const col = renderer.getColumnAtX(e.clientX - rect.left);
      if (col === 'marker' || e.altKey) {
        const tick = renderer.getTickAtY(e.clientY - rect.top);
        if (tick !== null) {
          setLaserLines((prev) => {
            const exists = prev.find((l) => l.tick === tick);
            if (exists) return prev.filter((l) => l.tick !== tick);
            const color = LASER_COLORS[prev.length % LASER_COLORS.length];
            return [...prev, { id: `${tick}`, tick, color, label: `${tick}` }];
          });
        }
      }
    }
  };

  const handleMouseLeave = () => {
    isDraggingPanRef.current = false;
    rendererRef.current?.setHoverY(null);
  };

  const handleCustomSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = customTicker.trim().toUpperCase();
    if (!cleaned) return;
    const nextSpec = inferInstrumentSpec(
      cleaned,
      customAssetClass === 'auto' ? undefined : customAssetClass
    );
    onChangeSpec(nextSpec);
    setCustomTicker('');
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

  // Compute off-center drift so we show the floating Recenter pill when scrolled away from inside market
  let recenterDir: 'up' | 'down' | null = null;
  if (hud) {
    const midTick =
      hud.bestBidTick >= 0 && hud.bestAskTick >= 0
        ? Math.round((hud.bestBidTick + hud.bestAskTick) / 2)
        : hud.lastPrice > 0
          ? priceToTick(hud.lastPrice, hud.tickSize)
          : -1;
    if (midTick >= 0) {
      const driftTicks = midTick - hud.centerTick;
      const threshold = Math.max(3, Math.floor(hud.rowCount * 0.18)) * Math.max(1, hud.groupMult);
      if (Math.abs(driftTicks) >= threshold) {
        recenterDir = driftTicks > 0 ? 'up' : 'down';
      }
    }
  }

  const alertMessage =
    bootstrapError || (connectionStatus.state === 'error' ? connectionStatus.message : null);

  return (
    <section
      className={`ladder-panel ${focused ? 'focused' : ''} ${isDragging ? 'dragging' : ''} ${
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

            <select
              className="symbol-select"
              aria-label="Select instrument"
              value={
                INSTRUMENT_CATALOG.some((c) => c.symbol === spec.symbol) ? spec.symbol : '__custom__'
              }
              onChange={(e) => {
                const match = INSTRUMENT_CATALOG.find((c) => c.symbol === e.target.value);
                if (match) onChangeSpec(match);
              }}
            >
              {!INSTRUMENT_CATALOG.some((c) => c.symbol === spec.symbol) && (
                <option value="__custom__">{spec.symbol}</option>
              )}
              <optgroup label="Equities">
                {INSTRUMENT_CATALOG.filter((c) => c.assetClass === 'stocks').map((c) => (
                  <option key={c.symbol} value={c.symbol}>
                    {c.symbol} — {c.displayName}
                  </option>
                ))}
              </optgroup>
              <optgroup label="Futures">
                {INSTRUMENT_CATALOG.filter((c) => c.assetClass === 'futures').map((c) => (
                  <option key={c.symbol} value={c.symbol}>
                    {c.symbol} — {c.displayName}
                  </option>
                ))}
              </optgroup>
              <optgroup label="Crypto & Forex">
                {INSTRUMENT_CATALOG.filter(
                  (c) => c.assetClass === 'crypto' || c.assetClass === 'forex'
                ).map((c) => (
                  <option key={c.symbol} value={c.symbol}>
                    {c.symbol} — {c.displayName}
                  </option>
                ))}
              </optgroup>
            </select>

            <span className={`asset-badge asset-${spec.assetClass}`}>{spec.assetClass}</span>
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

        <form className="symbol-custom-form" onSubmit={handleCustomSubmit}>
          <input
            className="symbol-input"
            type="text"
            placeholder="Switch symbol…"
            value={customTicker}
            onChange={(e) => setCustomTicker(e.target.value)}
            aria-label="Switch ticker symbol"
          />
          <select
            className="control-select"
            value={customAssetClass}
            onChange={(e) => setCustomAssetClass(e.target.value as AssetClass | 'auto')}
            aria-label="Custom ticker asset class"
            title="Asset class for custom ticker"
          >
            <option value="auto">Auto</option>
            <option value="stocks">Eq</option>
            <option value="futures">Fut</option>
            <option value="options">Opt</option>
            <option value="crypto">Cry</option>
            <option value="forex">FX</option>
          </select>
          <button type="submit" className="btn btn-xs">
            Go
          </button>
        </form>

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
            className="btn btn-xs"
            onClick={recenterNow}
            title="Recenter ladder on midpoint (Space / Double-click / Middle-click)"
          >
            ◎ Center
          </button>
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
              setLaserLines([]);
            }}
            title="Reset VAP profile & laser lines"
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
          onMouseDown={handleMouseDown}
          onAuxClick={handleAuxClick}
          onDoubleClick={handleDoubleClick}
          onMouseMove={handleMouseMove}
          onMouseUp={handleMouseUp}
          onMouseLeave={handleMouseLeave}
        >
          <canvas ref={canvasRef} />
          {recenterDir && (
            <button
              type="button"
              className={`recenter-pill ${recenterDir === 'up' ? 'top' : 'bottom'}`}
              onMouseDown={(e) => e.stopPropagation()}
              onClick={(e) => {
                e.stopPropagation();
                recenterNow();
              }}
              aria-label={`Recenter ${spec.symbol} ladder`}
            >
              {recenterDir === 'up' ? '↑ Recenter' : '↓ Recenter'}
            </button>
          )}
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
        <span>Double-click / Mid-click / Space to center</span>
        <span>Click M / Alt+Click Laser ({laserLines.length})</span>
      </div>
    </section>
  );
};
