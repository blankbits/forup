import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { feedHub } from '../engine/FeedHub';
import { LadderCanvasRenderer } from '../engine/LadderCanvasRenderer';
import {
  ASSET_CLASS_OPTIONS,
  formatCompactNumber,
  formatCompactSize,
  formatPrice,
  formatSize,
  formatTimestampMs,
  getExchangeLabel,
  getSupportedAssetClassOptions,
  inferInstrumentSpec,
  priceToTick,
} from '../engine/priceUtils';
import { parseConditionList, resolveTradeCondition } from '../engine/tradeConditions';
import type {
  AppMode,
  AssetClass,
  ConnectionState,
  FeedSourceMode,
  HistoricalAvailability,
  InstrumentSpec,
  LadderDisplayConfig,
  LadderFrameHeader,
  TimeSalesPrint,
} from '../types/market';

async function fetchJsonSafe(
  url: string,
  signal: AbortSignal
): Promise<{ ok: boolean; status: number; data: Record<string, unknown> | null }> {
  const res = await fetch(url, { signal });
  const data = (await res.json().catch(() => null)) as Record<string, unknown> | null;
  if (!res.ok) {
    return { ok: false, status: res.status, data };
  }
  return { ok: true, status: res.status, data };
}

interface PriceLadderPanelProps {
  ladderId: string;
  spec: InstrumentSpec;
  index: number;
  totalCount: number;
  focused: boolean;
  mobileHidden?: boolean;
  isDragging: boolean;
  dropEdge: 'before' | 'after' | null;
  appMode: AppMode;
  feedMode: FeedSourceMode;
  isPaused?: boolean;
  historicalAvailability: HistoricalAvailability | null;
  historicalAvailError: string | null;
  historicalStartEpochMs: number | null;
  historicalTradingDate: string;
  historicalDateError: string | null;
  historicalLoadSeq: number;
  onHistoricalStatusChange: (ladderId: string, status: 'loading' | 'valid' | 'no-data') => void;
  timeZone: string;
  resumeEpoch?: number;
  liveBootstrapRetryNonce?: number;
  connectionStatus: { state: ConnectionState; message: string };
  onBootstrapError?: (ladderId: string, message: string | null) => void;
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
}

const DEFAULT_SHOW_TAPE = true;
const MIN_TAPE_HEIGHT_PX = 60; // 24px header + 2 * 18px rows
const MIN_CANVAS_HEIGHT_PX = 120;

const DEFAULT_DISPLAY: LadderDisplayConfig = {
  showVapCol: true,
  showDepthBars: true,
  autoCenter: true,
  rowHeight: 18,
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
  appMode,
  feedMode,
  isPaused = false,
  historicalAvailability,
  historicalAvailError,
  historicalStartEpochMs,
  historicalTradingDate,
  historicalDateError,
  historicalLoadSeq,
  onHistoricalStatusChange,
  timeZone,
  resumeEpoch = 0,
  liveBootstrapRetryNonce = 0,
  connectionStatus,
  onBootstrapError,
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
}) => {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const bodyRef = useRef<HTMLDivElement | null>(null);
  const tapePanelRef = useRef<HTMLElement | null>(null);
  const tapeDragRef = useRef<{ pointerId: number; startY: number; startHeight: number } | null>(
    null
  );
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const rendererRef = useRef<LadderCanvasRenderer | null>(null);

  const [display, setDisplay] = useState<LadderDisplayConfig>(DEFAULT_DISPLAY);
  const [showTape, setShowTape] = useState(DEFAULT_SHOW_TAPE);
  const [tapeHeightPx, setTapeHeightPx] = useState<number | null>(null);
  const [isResizingTape, setIsResizingTape] = useState(false);
  const [symbolInput, setSymbolInput] = useState(spec.symbol);
  const [assetClassInput, setAssetClassInput] = useState<AssetClass>(spec.assetClass);
  const [bootstrapError, setBootstrapError] = useState<string | null>(null);

  // Per-ladder historical data availability status (controls grayed-out "No data" state)
  const [histStatus, setHistStatus] = useState<'loading' | 'valid' | 'no-data'>('loading');
  const [histNoDataDetail, setHistNoDataDetail] = useState<string | null>(null);
  const [localReloadToken, setLocalReloadToken] = useState(0);

  const histTradingDateRef = useRef<string>('');
  const histAbortRef = useRef<AbortController | null>(null);
  const chunkAbortRef = useRef<AbortController | null>(null);
  const chunkRetryTimerRef = useRef<number | null>(null);
  const chunkRetryCountRef = useRef(0);
  const prevAppModeRef = useRef<AppMode>(appMode);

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
    const releaseLiveBuffer = () => {
      feedHub.applyBootstrap(ladderId, {
        sessionComplete: false,
        vapComplete: false,
        vapBackfilling: false,
        lastTradeMs: 0,
        quote: null,
        trades: [],
      });
    };

    const isLiveMassive =
      appMode === 'live' && (feedMode === 'massive-realtime' || feedMode === 'massive-delayed');
    if (!isLiveMassive) {
      if (appMode === 'live') {
        releaseLiveBuffer();
      }
      setBootstrapError(null);
      return;
    }
    if (isPaused) {
      return;
    }

    const ctrl = new AbortController();
    const qs = new URLSearchParams({
      provider: 'massive',
      symbol: spec.symbol,
      assetClass: spec.assetClass,
    });

    fetchJsonSafe(`/api/bootstrap?${qs.toString()}`, ctrl.signal)
      .then(({ ok: httpOk, status, data: rawData }) => {
        if (ctrl.signal.aborted) return;
        const data = rawData as Record<string, any> | null;
        if (!httpOk && !data) {
          releaseLiveBuffer();
          setBootstrapError(`Unable to load initial snapshot (HTTP ${status})`);
          return;
        }
        if (data?.supported === false) {
          releaseLiveBuffer();
          setBootstrapError(null);
          return;
        }
        if (!httpOk || !data || !data.ok) {
          releaseLiveBuffer();
          setBootstrapError(data?.message || `Unable to load initial snapshot (HTTP ${status})`);
          return;
        }
        setBootstrapError(null);
        const now = Date.now();
        const needsBackfill = Boolean(
          data.vapBackfillNeeded && data.vapSessionStartNs && data.vapUntilNs
        );
        feedHub.applyBootstrap(ladderId, {
          sessionComplete: Boolean(data.sessionComplete),
          vapComplete: Boolean(data.vapComplete),
          vapBackfilling: needsBackfill,
          lastTradeMs: Number(data.lastTradeMs) || 0,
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
                  conditions?: unknown;
                  timestampMs?: number;
                }) => {
                  const conditions = parseConditionList(t.conditions);
                  return {
                    kind: 'trade' as const,
                    symbol: spec.symbol,
                    price: t.price,
                    size: t.size,
                    exchange: t.exchange ?? 0,
                    sideHint: 0 as const,
                    ...(conditions ? { conditions } : {}),
                    timestampMs: t.timestampMs ?? now,
                    exchangeTimestampMs: t.timestampMs ?? now,
                    receivedAtMs: now,
                  };
                }
              )
            : [],
        });

        if (needsBackfill) {
          const vapQs = new URLSearchParams({
            symbol: spec.symbol,
            assetClass: spec.assetClass,
            sessionStartNs: String(data.vapSessionStartNs),
            untilNs: String(data.vapUntilNs),
          });
          fetchJsonSafe(`/api/vap-backfill?${vapQs.toString()}`, ctrl.signal)
            .then(({ ok: vapHttpOk, data: rawVap }) => {
              if (ctrl.signal.aborted) return;
              const vapData = rawVap as Record<string, any> | null;
              if (vapHttpOk && vapData?.ok && Array.isArray(vapData.entries)) {
                feedHub.mergeSessionVap(ladderId, vapData.entries, Boolean(vapData.complete));
              } else {
                feedHub.setVapBackfilling(ladderId, false);
              }
            })
            .catch(() => {
              if (!ctrl.signal.aborted) {
                feedHub.setVapBackfilling(ladderId, false);
              }
            });
        }
      })
      .catch((err) => {
        if (!ctrl.signal.aborted) {
          releaseLiveBuffer();
          setBootstrapError(`Snapshot unavailable: ${String(err)}`);
        }
      });

    return () => {
      ctrl.abort();
    };
  }, [ladderId, spec.symbol, spec.assetClass, appMode, feedMode, isPaused, resumeEpoch, liveBootstrapRetryNonce]);

  // Clear stale HUD / prints when switching top-level mode
  useEffect(() => {
    if (prevAppModeRef.current !== appMode) {
      prevAppModeRef.current = appMode;
      latestHeaderRef.current = null;
      latestPrintsRef.current = [];
      setHud(null);
      setPrints([]);
      if (chunkRetryTimerRef.current !== null) {
        window.clearTimeout(chunkRetryTimerRef.current);
        chunkRetryTimerRef.current = null;
      }
      chunkRetryCountRef.current = 0;
      if (appMode === 'live') {
        histAbortRef.current?.abort();
        chunkAbortRef.current?.abort();
        setHistStatus('loading');
        setHistNoDataDetail(null);
      }
    }
  }, [appMode]);

  // Abort pending historical fetches on unmount
  useEffect(() => {
    return () => {
      histAbortRef.current?.abort();
      chunkAbortRef.current?.abort();
      if (chunkRetryTimerRef.current !== null) {
        window.clearTimeout(chunkRetryTimerRef.current);
        chunkRetryTimerRef.current = null;
      }
    };
  }, []);

  // Report per-ladder historical status to App so global Play/Load buttons stay accurate
  useEffect(() => {
    if (appMode !== 'historical') return;
    onHistoricalStatusChange(ladderId, histStatus);
  }, [appMode, ladderId, histStatus, onHistoricalStatusChange]);

  // Subscribe to worker lookahead chunk requests for historical mode
  useEffect(() => {
    if (appMode !== 'historical') return;
    const MAX_CHUNK_RETRIES = 5;
    const scheduleChunkRetryOrFail = (msg: string) => {
      const attempt = chunkRetryCountRef.current + 1;
      chunkRetryCountRef.current = attempt;
      if (attempt <= MAX_CHUNK_RETRIES) {
        if (chunkRetryTimerRef.current !== null) {
          window.clearTimeout(chunkRetryTimerRef.current);
        }
        const delayMs = Math.min(8000, 500 * 2 ** (attempt - 1));
        chunkRetryTimerRef.current = window.setTimeout(() => {
          chunkRetryTimerRef.current = null;
          feedHub.clearHistoricalPrefetch(ladderId);
        }, delayMs);
      } else {
        feedHub.controlHistoricalGlobal({ playing: false });
        feedHub.clearHistoricalPrefetch(ladderId);
        setBootstrapError(msg);
      }
    };

    const unsubChunk = feedHub.subscribeHistoricalNeedChunk(ladderId, (fromNs) => {
      const dateStr = histTradingDateRef.current;
      if (!dateStr) return;
      if (chunkRetryTimerRef.current !== null) {
        window.clearTimeout(chunkRetryTimerRef.current);
        chunkRetryTimerRef.current = null;
      }
      chunkAbortRef.current?.abort();
      const ctrl = new AbortController();
      chunkAbortRef.current = ctrl;
      const qs = new URLSearchParams({
        symbol: spec.symbol,
        date: dateStr,
        fromNs,
        windowSec: '60',
      });
      fetchJsonSafe(`/api/historical/chunk?${qs.toString()}`, ctrl.signal)
        .then(({ ok: httpOk, status, data: rawData }) => {
          if (ctrl.signal.aborted) return;
          const data = rawData as Record<string, any> | null;
          if (httpOk && data?.ok && Array.isArray(data.events)) {
            chunkRetryCountRef.current = 0;
            setBootstrapError(null);
            feedHub.appendHistoricalChunk(ladderId, {
              nextFromNs: data.nextFromNs ?? null,
              hasMore: Boolean(data.hasMore),
              events: data.events,
            });
          } else {
            const msg = String(data?.message || `Historical chunk fetch failed (HTTP ${status}).`);
            scheduleChunkRetryOrFail(msg);
          }
        })
        .catch((err) => {
          if (ctrl.signal.aborted) return;
          scheduleChunkRetryOrFail(`Historical chunk unavailable: ${String(err)}`);
        });
    });

    return () => {
      unsubChunk();
      chunkAbortRef.current?.abort();
      if (chunkRetryTimerRef.current !== null) {
        window.clearTimeout(chunkRetryTimerRef.current);
        chunkRetryTimerRef.current = null;
      }
    };
  }, [ladderId, spec.symbol, appMode]);

  // Load & validate this ladder's historical session whenever global start time, symbol, or reload changes
  useEffect(() => {
    if (appMode !== 'historical') return;
    histAbortRef.current?.abort();
    chunkAbortRef.current?.abort();
    if (chunkRetryTimerRef.current !== null) {
      window.clearTimeout(chunkRetryTimerRef.current);
      chunkRetryTimerRef.current = null;
    }
    chunkRetryCountRef.current = 0;

    const clearToNoData = (detail: string) => {
      setHistStatus('no-data');
      setHistNoDataDetail(detail);
      latestHeaderRef.current = null;
      latestPrintsRef.current = [];
      setHud(null);
      setPrints([]);
      feedHub.clearHistorical(ladderId);
    };

    if (historicalAvailError) {
      clearToNoData(historicalAvailError);
      return;
    }

    if (historicalDateError) {
      clearToNoData(historicalDateError);
      return;
    }

    if (spec.assetClass !== 'stocks') {
      clearToNoData('Historical playback currently supports US Equities (Eq) only.');
      return;
    }

    if (
      !historicalAvailability ||
      historicalStartEpochMs === null ||
      !historicalTradingDate
    ) {
      setHistStatus('loading');
      setHistNoDataDetail(null);
      return;
    }

    histTradingDateRef.current = historicalTradingDate;
    const ctrl = new AbortController();
    histAbortRef.current = ctrl;
    setHistStatus('loading');
    setHistNoDataDetail(null);

    const qs = new URLSearchParams({
      symbol: spec.symbol.trim().toUpperCase(),
      date: historicalTradingDate,
      startTimeMs: String(historicalStartEpochMs),
      assetClass: spec.assetClass,
      windowSec: '60',
    });

    fetchJsonSafe(`/api/historical/session?${qs.toString()}`, ctrl.signal)
      .then(({ ok: httpOk, status, data: rawData }) => {
        if (ctrl.signal.aborted) return;
        const data = rawData as Record<string, any> | null;
        if (!httpOk || !data?.ok || !data.valid) {
          clearToNoData(String(data?.message || `No historical data available (HTTP ${status}).`));
          return;
        }
        setBootstrapError(null);

        setHistStatus('valid');
        setHistNoDataDetail(null);
        const now = Date.now();
        feedHub.loadHistorical(
          ladderId,
          historicalTradingDate,
          data.startTimeMs,
          data.maxTimestampMs,
          {
            sessionComplete: data.bootstrap?.sessionComplete !== false,
            vapComplete: data.bootstrap?.vapComplete !== false,
            vapBackfilling: false,
            sessionVap: Array.isArray(data.bootstrap?.sessionVap)
              ? data.bootstrap.sessionVap
              : undefined,
            session: data.bootstrap?.session ?? null,
            quote: data.bootstrap?.quote
              ? {
                  kind: 'quote',
                  symbol: data.symbol,
                  bidPrice: data.bootstrap.quote.bidPrice,
                  bidSize: data.bootstrap.quote.bidSize,
                  askPrice: data.bootstrap.quote.askPrice,
                  askSize: data.bootstrap.quote.askSize,
                  bidExchange: data.bootstrap.quote.bidExchange ?? 0,
                  askExchange: data.bootstrap.quote.askExchange ?? 0,
                  timestampMs: data.bootstrap.quote.timestampMs ?? data.startTimeMs,
                  exchangeTimestampMs: data.bootstrap.quote.timestampMs ?? data.startTimeMs,
                  receivedAtMs: now,
                }
              : null,
            trades: Array.isArray(data.bootstrap?.trades)
              ? data.bootstrap.trades.map(
                  (t: {
                    price: number;
                    size: number;
                    exchange?: number;
                    conditions?: unknown;
                    timestampMs?: number;
                  }) => {
                    const conditions = parseConditionList(t.conditions);
                    return {
                      kind: 'trade' as const,
                      symbol: data.symbol,
                      price: t.price,
                      size: t.size,
                      exchange: t.exchange ?? 0,
                      sideHint: 0 as const,
                      ...(conditions ? { conditions } : {}),
                      timestampMs: t.timestampMs ?? data.startTimeMs,
                      exchangeTimestampMs: t.timestampMs ?? data.startTimeMs,
                      receivedAtMs: now,
                    };
                  }
                )
              : [],
          },
          data.chunk
        );
      })
      .catch((err) => {
        if (ctrl.signal.aborted) return;
        clearToNoData(`Historical data unavailable: ${String(err)}`);
      });

    return () => {
      ctrl.abort();
    };
  }, [
    appMode,
    ladderId,
    spec.symbol,
    spec.assetClass,
    historicalAvailability,
    historicalAvailError,
    historicalStartEpochMs,
    historicalTradingDate,
    historicalDateError,
    historicalLoadSeq,
    localReloadToken,
  ]);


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
      display.autoCenter
    );
  }, [ladderId, display]);

  // Throttled 10Hz HUD refresh
  useEffect(() => {
    const id = window.setInterval(() => {
      const h = latestHeaderRef.current;
      if (h) {
        setHud(h);
        if (showTape) {
          setPrints(latestPrintsRef.current);
        }
      }
    }, 100);
    return () => window.clearInterval(id);
  }, [showTape]);

  // Spacebar instant center when focused
  useEffect(() => {
    if (!focused) return;
    const onKeyDown = (e: KeyboardEvent) => {
      const target = e.target as HTMLElement | null;
      const tag = target?.tagName;
      if (
        tag === 'INPUT' ||
        tag === 'SELECT' ||
        tag === 'TEXTAREA' ||
        tag === 'BUTTON' ||
        tag === 'A'
      ) {
        return;
      }
      if (document.querySelector('[role="dialog"]')) return;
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
      const nextCenter = centerTickRef.current - deltaRows;
      centerTickRef.current = nextCenter;
      if (displayRef.current.autoCenter) {
        setDisplay((prev) => ({ ...prev, autoCenter: false }));
      }
      feedHub.updateViewport(
        ladderId,
        nextCenter,
        rowCountRef.current,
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
    const nextCenter = dragStartTickRef.current + rowDelta;
    if (nextCenter !== centerTickRef.current) {
      centerTickRef.current = nextCenter;
      if (displayRef.current.autoCenter) {
        setDisplay((prev) => ({ ...prev, autoCenter: false }));
      }
      feedHub.updateViewport(
        ladderId,
        nextCenter,
        rowCountRef.current,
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

  const handleTapeResizePointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    if (e.pointerType === 'mouse' && e.button !== 0) return;
    e.preventDefault();
    e.stopPropagation();
    onFocus();
    const startHeight = tapePanelRef.current?.getBoundingClientRect().height ?? 168;
    tapeDragRef.current = {
      pointerId: e.pointerId,
      startY: e.clientY,
      startHeight,
    };
    setIsResizingTape(true);
    try {
      e.currentTarget.setPointerCapture(e.pointerId);
    } catch {
      // ignore pointer capture failures on synthetic events
    }
  };

  const handleTapeResizePointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const drag = tapeDragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    const deltaY = drag.startY - e.clientY;
    const bodyHeight = bodyRef.current?.getBoundingClientRect().height ?? 480;
    const maxHeight = Math.max(MIN_TAPE_HEIGHT_PX, Math.floor(bodyHeight - MIN_CANVAS_HEIGHT_PX));
    const nextHeight = Math.round(
      Math.min(maxHeight, Math.max(MIN_TAPE_HEIGHT_PX, drag.startHeight + deltaY))
    );
    setTapeHeightPx(nextHeight);
  };

  const handleTapeResizePointerEnd = (e: React.PointerEvent<HTMLDivElement>) => {
    const drag = tapeDragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    tapeDragRef.current = null;
    setIsResizingTape(false);
    try {
      if (e.currentTarget.hasPointerCapture(e.pointerId)) {
        e.currentTarget.releasePointerCapture(e.pointerId);
      }
    } catch {
      // ignore release failures
    }
  };

  const handleSymbolSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = symbolInput.trim().toUpperCase();
    if (!cleaned) {
      setSymbolInput(spec.symbol);
      return;
    }
    const nextSpec = inferInstrumentSpec(cleaned, assetClassInput);
    if (
      appMode === 'historical' &&
      nextSpec.symbol === spec.symbol &&
      nextSpec.assetClass === spec.assetClass
    ) {
      setLocalReloadToken((n) => n + 1);
      return;
    }
    onChangeSpec(nextSpec);
  };

  const openPrice = hud?.openPrice ?? 0;
  const highPrice = hud?.highPrice ?? 0;
  const lowPrice = hud?.lowPrice ?? 0;
  const vwapPrice = hud?.vwap ?? 0;
  const showSessionStats = Boolean(hud?.hasFullSessionStats);

  const isHistNoData = appMode === 'historical' && histStatus === 'no-data';

  const supportedAssetOptions = useMemo(
    () => getSupportedAssetClassOptions(appMode, feedMode),
    [appMode, feedMode]
  );

  useEffect(() => {
    if (!onBootstrapError) return;
    onBootstrapError(ladderId, bootstrapError);
    return () => {
      onBootstrapError(ladderId, null);
    };
  }, [bootstrapError, ladderId, onBootstrapError]);

  return (
    <section
      className={`ladder-panel ${focused ? 'focused' : ''} ${
        mobileHidden ? 'mobile-hidden' : ''
      } ${isDragging ? 'dragging' : ''} ${
        dropEdge === 'before' ? 'drop-before' : dropEdge === 'after' ? 'drop-after' : ''
      } ${isHistNoData ? 'ladder-panel-no-data' : ''}`}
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
            {totalCount > 1 && (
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
            )}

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
                title={spec.symbol}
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
                {(() => {
                  const hasActive = supportedAssetOptions.some((o) => o.value === assetClassInput);
                  const fallback = !hasActive
                    ? ASSET_CLASS_OPTIONS.find((o) => o.value === assetClassInput)
                    : undefined;
                  const options = fallback
                    ? [...supportedAssetOptions, fallback]
                    : supportedAssetOptions;
                  return options.map((opt) => (
                    <option key={opt.value} value={opt.value} title={opt.label}>
                      {opt.shortLabel}
                    </option>
                  ));
                })()}
              </select>
              <button type="submit" className="btn btn-xs btn-primary">
                Go
              </button>
            </form>
          </div>

          <div className="control-group" style={{ flexShrink: 0 }}>
            <span
              className="status-pill"
              title={
                appMode === 'historical'
                  ? histStatus === 'loading'
                    ? 'Loading historical data…'
                    : histStatus === 'valid'
                    ? 'Historical 1s NBBO + Trades'
                    : histNoDataDetail || 'No data'
                  : connectionStatus.message
              }
            >
              <span
                className={`status-dot ${
                  appMode === 'historical'
                    ? histStatus === 'loading'
                      ? 'connecting'
                      : histStatus === 'valid'
                      ? 'connected'
                      : 'disconnected'
                    : connectionStatus.state
                }`}
              />
              {appMode === 'historical'
                ? histStatus === 'no-data'
                  ? 'No data'
                  : 'L1'
                : hud
                  ? hud.isL1Only
                    ? 'L1'
                    : 'L2'
                  : '—'}
            </span>
            {totalCount > 1 && (
              <>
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
              </>
            )}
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

        {/* Session Markers (consistent with M column) & Summary Stats */}
        {showSessionStats && (
          <div className="stats-ribbon">
            <div className="mini-stats session-markers-row">
              <div className="mini-stat" title="Session Open">
                <span className="mini-stat-label marker-label-open">O</span>
                <span className="mini-stat-val">
                  {openPrice > 0 ? formatPrice(openPrice, spec.decimals, spec.priceFormat) : '—'}
                </span>
              </div>
              <div className="mini-stat" title="Session High">
                <span className="mini-stat-label marker-label-high">H</span>
                <span className="mini-stat-val">
                  {highPrice > 0 ? formatPrice(highPrice, spec.decimals, spec.priceFormat) : '—'}
                </span>
              </div>
              <div className="mini-stat" title="Session Low">
                <span className="mini-stat-label marker-label-low">L</span>
                <span className="mini-stat-val">
                  {lowPrice > 0 ? formatPrice(lowPrice, spec.decimals, spec.priceFormat) : '—'}
                </span>
              </div>
              <div className="mini-stat" title="Session VWAP">
                <span className="mini-stat-label marker-label-vwap">VWAP</span>
                <span className="mini-stat-val">
                  {vwapPrice > 0 ? formatPrice(vwapPrice, spec.decimals, spec.priceFormat) : '—'}
                </span>
              </div>
              <div className="mini-stat">
                <span className="mini-stat-label">VOL</span>
                <span className="mini-stat-val">{formatCompactNumber(hud?.totalVolume ?? 0)}</span>
              </div>
            </div>
          </div>
        )}
      </div>

      {/* Ladder Action Controls */}
      <div className="ladder-controls">
        <div className="control-group">
          <button
            type="button"
            className={`btn btn-xs ${display.autoCenter ? 'btn-toggle-on' : ''}`}
            onClick={() => setDisplay((d) => ({ ...d, autoCenter: !d.autoCenter }))}
            aria-pressed={display.autoCenter}
            title="Auto-recenter when inside market drifts near edge"
          >
            Auto
          </button>
          <button
            type="button"
            className={`btn btn-xs ${display.showVapCol ? 'btn-toggle-on' : ''}`}
            onClick={() => setDisplay((d) => ({ ...d, showVapCol: !d.showVapCol }))}
            aria-pressed={display.showVapCol}
            title="Toggle session Volume-at-Price column"
          >
            VAP
          </button>
          <button
            type="button"
            className={`btn btn-xs ${showTape ? 'btn-toggle-on' : ''}`}
            onClick={() => setShowTape((v) => !v)}
            aria-pressed={showTape}
            title="Toggle live Time & Sales tape"
          >
            Tape
          </button>
        </div>

        <button
          type="button"
          className="btn btn-ghost btn-xs"
          onClick={() => {
            setDisplay({ ...DEFAULT_DISPLAY });
            setShowTape(DEFAULT_SHOW_TAPE);
            setTapeHeightPx(null);
          }}
          title="Reset columns and layout to defaults"
        >
          Reset
        </button>
      </div>

      {/* Main High-Frequency Canvas + Optional Bottom Time & Sales */}
      <div ref={bodyRef} className="ladder-body">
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
          <canvas ref={canvasRef} aria-label={`${spec.symbol} order book depth ladder`} />
        </div>

        {showTape && (
          <>
            <div
              className={`tape-resize-handle ${isResizingTape ? 'dragging' : ''}`}
              role="separator"
              aria-orientation="horizontal"
              aria-label="Resize Time and Sales panel"
              title="Drag to resize Time & Sales (double-click to reset)"
              onPointerDown={handleTapeResizePointerDown}
              onPointerMove={handleTapeResizePointerMove}
              onPointerUp={handleTapeResizePointerEnd}
              onPointerCancel={handleTapeResizePointerEnd}
              onDoubleClick={() => setTapeHeightPx(null)}
            />
            <aside
              ref={tapePanelRef}
              className="tape-panel"
              aria-label="Time and Sales"
              style={tapeHeightPx !== null ? { height: `${tapeHeightPx}px` } : undefined}
            >
              <div className="tape-list">
                <div className="tape-header">
                  <span title={`Execution time (${timeZone})`}>TIME</span>
                  <span className="tape-col-right">PRICE</span>
                  <span className="tape-col-right">QTY</span>
                  <span className="tape-col-right" title="Running total volume traded at this price">
                    VAP
                  </span>
                  <span className="tape-col-right">VENUE</span>
                  <span
                    className="tape-col-right"
                    title="Trade execution condition (blank = regular lit trade; hover any tag for details)"
                  >
                    COND
                  </span>
                </div>
                {prints.map((p) => {
                  const timeLabel = formatTimestampMs(p.timestampMs, timeZone);
                  const priceLabel = formatPrice(p.price, spec.decimals, spec.priceFormat);
                  const venueLabel = getExchangeLabel(p.exchange, spec.assetClass);
                  const cond = resolveTradeCondition(
                    spec.assetClass,
                    p.conditions,
                    p.exchange,
                    p.size
                  );
                  const sideClass = p.side > 0 ? 'buy' : p.side < 0 ? 'sell' : 'neutral';
                  const rowToneClass =
                    cond.tone === 'block'
                      ? ' tape-row-block'
                      : cond.tone === 'offtape'
                        ? ' tape-row-offtape'
                        : cond.tone === 'auction'
                          ? ' tape-row-auction'
                          : cond.tone === 'dark'
                            ? ' tape-row-dark'
                            : '';
                  return (
                    <div
                      key={p.id}
                      className={`tape-row ${sideClass}${rowToneClass}`}
                    >
                      <span className="tape-time" title={timeLabel}>
                        {timeLabel}
                      </span>
                      <span className="tape-col-right" title={priceLabel}>
                        {priceLabel}
                      </span>
                      <span className="tape-col-right">{formatSize(p.size, spec.assetClass)}</span>
                      <span
                        className="tape-vap tape-col-right"
                        title="Running total traded at this price"
                      >
                        {formatCompactSize(p.cumAtPrice, spec.assetClass)}
                      </span>
                      <span className="tape-venue tape-col-right" title={venueLabel}>
                        {venueLabel}
                      </span>
                      <span
                        className={`tape-cond tape-col-right${cond.label ? ` tape-cond-${cond.tone}` : ''}`}
                        title={cond.tooltip}
                      >
                        {cond.label}
                      </span>
                    </div>
                  );
                })}
              </div>
            </aside>
          </>
        )}

        {isHistNoData && (
          <div
            className="ladder-no-data-overlay"
            role="status"
            aria-label={`No data for ${spec.symbol}`}
          >
            <span className="ladder-no-data-badge">No data</span>
            {histNoDataDetail && (
              <span className="ladder-no-data-detail">{histNoDataDetail}</span>
            )}
          </div>
        )}
      </div>
    </section>
  );
};
