import React, { useCallback, useEffect, useRef, useState } from 'react';
import { feedHub } from '../engine/FeedHub';
import { LadderCanvasRenderer } from '../engine/LadderCanvasRenderer';
import {
  ASSET_CLASS_OPTIONS,
  DEFAULT_TIME_ZONE,
  epochMsToZonedDateTime,
  formatCompactNumber,
  formatPrice,
  formatShortTimeInZone,
  formatSize,
  formatTickSize,
  formatTimestampMs,
  getExchangeLabel,
  getTimeZoneAbbrAt,
  inferInstrumentSpec,
  priceToTick,
  tradingDateForEpochMs,
  zonedDateTimeToEpochMs,
} from '../engine/priceUtils';
import {
  PLAYBACK_SPEEDS,
  type AppMode,
  type AssetClass,
  type ConnectionState,
  type FeedSourceMode,
  type HistoricalAvailability,
  type HistoricalPlaybackState,
  type InstrumentSpec,
  type LadderDisplayConfig,
  type LadderFrameHeader,
  type PlaybackSpeed,
  type TimeSalesPrint,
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
  appMode: AppMode;
  feedMode: FeedSourceMode;
  historicalAvailability: HistoricalAvailability | null;
  historicalAvailError: string | null;
  timeZone: string;
  resumeEpoch?: number;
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
  showTradeCols: true,
  showVapCol: true,
  showDepthBars: true,
  showGhostTrail: true,
  autoCenter: true,
  rowHeight: 18,
  groupMult: 1,
};

function formatSpeedLabel(speed: PlaybackSpeed): string {
  return speed === 0.5 ? '.5X' : `${speed}X`;
}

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
  historicalAvailability,
  historicalAvailError,
  timeZone,
  resumeEpoch = 0,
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

  // Historical playback state
  const [histDateInput, setHistDateInput] = useState('');
  const [histTimeInput, setHistTimeInput] = useState('');
  const [histSpeed, setHistSpeed] = useState<PlaybackSpeed>(1);
  const [histState, setHistState] = useState<HistoricalPlaybackState>({
    playing: false,
    speed: 1,
    currentTimeMs: 0,
    eof: false,
  });
  const [histLoading, setHistLoading] = useState(false);
  const [histValid, setHistValid] = useState(false);
  const [histError, setHistError] = useState<string | null>(null);
  const [histReloadToken, setHistReloadToken] = useState(0);

  const histStartEpochRef = useRef<number | null>(null);
  const histTradingDateRef = useRef<string>('');
  const histAbortRef = useRef<AbortController | null>(null);
  const chunkAbortRef = useRef<AbortController | null>(null);
  const histSpeedRef = useRef<PlaybackSpeed>(histSpeed);
  histSpeedRef.current = histSpeed;
  const histTimeZoneRef = useRef<string>(timeZone);
  histTimeZoneRef.current = timeZone;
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
    const isLiveMassive =
      appMode === 'live' && (feedMode === 'massive-realtime' || feedMode === 'massive-delayed');
    if (!isLiveMassive) {
      setBootstrapError(null);
      return;
    }

    let cancelled = false;
    const qs = new URLSearchParams({
      provider: 'massive',
      symbol: spec.symbol,
      assetClass: spec.assetClass,
    });

    fetch(`/api/bootstrap?${qs.toString()}`)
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
  }, [ladderId, spec.symbol, spec.assetClass, appMode, feedMode, resumeEpoch]);

  // Clear stale HUD / prints when switching top-level mode
  useEffect(() => {
    if (prevAppModeRef.current !== appMode) {
      prevAppModeRef.current = appMode;
      latestHeaderRef.current = null;
      latestPrintsRef.current = [];
      setHud(null);
      setPrints([]);
      if (appMode === 'live') {
        histAbortRef.current?.abort();
        chunkAbortRef.current?.abort();
        setHistError(null);
        setHistValid(false);
        setHistLoading(false);
      }
    }
  }, [appMode]);

  // Abort pending historical fetches on unmount
  useEffect(() => {
    return () => {
      histAbortRef.current?.abort();
      chunkAbortRef.current?.abort();
    };
  }, []);

  // Subscribe to worker historical replay state & lookahead chunk requests
  useEffect(() => {
    if (appMode !== 'historical') return;
    const unsubState = feedHub.subscribeHistoricalState(ladderId, (nextState) => {
      setHistState(nextState);
    });
    const unsubChunk = feedHub.subscribeHistoricalNeedChunk(ladderId, (fromNs) => {
      const dateStr = histTradingDateRef.current;
      if (!dateStr) return;
      chunkAbortRef.current?.abort();
      const ctrl = new AbortController();
      chunkAbortRef.current = ctrl;
      const qs = new URLSearchParams({
        symbol: spec.symbol,
        date: dateStr,
        fromNs,
        windowSec: '60',
      });
      fetch(`/api/historical/chunk?${qs.toString()}`, { signal: ctrl.signal })
        .then((res) => res.json())
        .then((data) => {
          if (ctrl.signal.aborted) return;
          if (data?.ok && Array.isArray(data.events)) {
            feedHub.appendHistoricalChunk(ladderId, {
              nextFromNs: data.nextFromNs ?? null,
              hasMore: Boolean(data.hasMore),
              events: data.events,
            });
          } else {
            setHistError(data?.message || 'Historical chunk fetch failed.');
            feedHub.controlHistorical(ladderId, { playing: false });
          }
        })
        .catch((err) => {
          if (ctrl.signal.aborted) return;
          setHistError(`Historical chunk unavailable: ${String(err)}`);
          feedHub.controlHistorical(ladderId, { playing: false });
        });
    });

    return () => {
      unsubState();
      unsubChunk();
      chunkAbortRef.current?.abort();
    };
  }, [ladderId, spec.symbol, appMode]);

  // Keep displayed historical date/time inputs representing the exact same instant across TZ changes
  useEffect(() => {
    if (histStartEpochRef.current === null) return;
    const zoned = epochMsToZonedDateTime(histStartEpochRef.current, timeZone);
    setHistDateInput(zoned.date);
    setHistTimeInput(zoned.time);
  }, [timeZone]);

  // Default historical start time to latest available trading date at 09:30:00 America/New_York
  useEffect(() => {
    if (appMode !== 'historical' || !historicalAvailability?.maxDate) return;
    if (histStartEpochRef.current !== null || histDateInput) return;
    const defaultEpoch = zonedDateTimeToEpochMs(
      historicalAvailability.maxDate,
      '09:30:00',
      DEFAULT_TIME_ZONE
    );
    if (defaultEpoch === null) return;
    histStartEpochRef.current = defaultEpoch;
    const zoned = epochMsToZonedDateTime(defaultEpoch, histTimeZoneRef.current);
    setHistDateInput(zoned.date);
    setHistTimeInput(zoned.time);
  }, [appMode, historicalAvailability, histDateInput]);

  // Core historical validation + session loader
  const loadHistoricalSession = useCallback(
    (
      targetSymbol: string,
      targetAssetClass: AssetClass,
      dateStr: string,
      timeStr: string,
      autoPlay = false
    ) => {
      histAbortRef.current?.abort();
      chunkAbortRef.current?.abort();

      if (targetAssetClass !== 'stocks') {
        setHistLoading(false);
        setHistValid(false);
        setHistError('Historical playback currently supports US Equities (Eq) only.');
        feedHub.clearHistorical(ladderId);
        return;
      }

      if (!dateStr || !timeStr) {
        setHistLoading(false);
        setHistValid(false);
        setHistError('Enter a valid start date and time.');
        feedHub.clearHistorical(ladderId);
        return;
      }

      const startMs = zonedDateTimeToEpochMs(dateStr, timeStr, timeZone);
      if (startMs === null) {
        setHistLoading(false);
        setHistValid(false);
        setHistError('Enter a valid start date and time.');
        feedHub.clearHistorical(ladderId);
        return;
      }

      histStartEpochRef.current = startMs;
      const tradingDate = tradingDateForEpochMs(startMs);
      histTradingDateRef.current = tradingDate;

      if (
        historicalAvailability &&
        historicalAvailability.dates.length > 0 &&
        !historicalAvailability.dates.includes(tradingDate)
      ) {
        setHistLoading(false);
        setHistValid(false);
        setHistError(
          `No historical data for ${tradingDate} (available: ${historicalAvailability.minDate} – ${historicalAvailability.maxDate}).`
        );
        feedHub.clearHistorical(ladderId);
        return;
      }

      const ctrl = new AbortController();
      histAbortRef.current = ctrl;
      setHistLoading(true);
      setHistError(null);

      const qs = new URLSearchParams({
        symbol: targetSymbol.trim().toUpperCase(),
        date: tradingDate,
        startTimeMs: String(startMs),
        assetClass: targetAssetClass,
        windowSec: '60',
      });

      fetch(`/api/historical/session?${qs.toString()}`, { signal: ctrl.signal })
        .then((res) => res.json())
        .then((data) => {
          if (ctrl.signal.aborted) return;
          setHistLoading(false);

          if (!data?.ok) {
            setHistValid(false);
            setHistError(data?.message || 'Unable to load historical data.');
            feedHub.clearHistorical(ladderId);
            return;
          }

          if (!data.valid) {
            setHistValid(false);
            let msg = data.message || 'Invalid symbol or start time for historical data.';
            if (
              data.reason === 'time_out_of_range' &&
              Number.isFinite(data.minTimestampMs) &&
              Number.isFinite(data.maxTimestampMs)
            ) {
              const tzAbbr = getTimeZoneAbbrAt(data.minTimestampMs, timeZone);
              const minStr = formatShortTimeInZone(data.minTimestampMs, timeZone);
              const maxStr = formatShortTimeInZone(data.maxTimestampMs, timeZone);
              msg = `${msg} (valid: ${minStr} – ${maxStr}${tzAbbr ? ` ${tzAbbr}` : ''})`;
            }
            setHistError(msg);
            feedHub.clearHistorical(ladderId);
            return;
          }

          setHistValid(true);
          setHistError(null);
          const now = Date.now();
          feedHub.loadHistorical(
            ladderId,
            tradingDate,
            data.startTimeMs,
            data.maxTimestampMs,
            {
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
                      timestampMs?: number;
                    }) => ({
                      kind: 'trade' as const,
                      symbol: data.symbol,
                      price: t.price,
                      size: t.size,
                      exchange: t.exchange ?? 0,
                      sideHint: 0 as const,
                      timestampMs: t.timestampMs ?? data.startTimeMs,
                      exchangeTimestampMs: t.timestampMs ?? data.startTimeMs,
                      receivedAtMs: now,
                    })
                  )
                : [],
            },
            data.chunk,
            histSpeedRef.current,
            autoPlay
          );
        })
        .catch((err) => {
          if (ctrl.signal.aborted) return;
          setHistLoading(false);
          setHistValid(false);
          setHistError(`Historical data unavailable: ${String(err)}`);
          feedHub.clearHistorical(ladderId);
        });
    },
    [ladderId, timeZone, historicalAvailability]
  );

  // Auto-load session when entering historical mode, changing symbol/assetClass, or explicitly reloading
  useEffect(() => {
    if (appMode !== 'historical') return;
    if (!historicalAvailability) {
      if (historicalAvailError) {
        setHistValid(false);
        setHistError(historicalAvailError);
      }
      return;
    }
    if (!histDateInput || !histTimeInput) return;
    loadHistoricalSession(spec.symbol, spec.assetClass, histDateInput, histTimeInput, false);
    // Note: intentionally omit histDateInput/histTimeInput from deps so typing in the fields
    // doesn't spam fetches before clicking Load/Go; TZ conversion updates histStartEpochRef cleanly.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    appMode,
    spec.symbol,
    spec.assetClass,
    historicalAvailability,
    historicalAvailError,
    histReloadToken,
    Boolean(histDateInput && histTimeInput),
  ]);

  const histInputDirtyRef = useRef(false);

  // Debounced auto-validation whenever the user edits historical start date or time
  useEffect(() => {
    if (appMode !== 'historical' || !histInputDirtyRef.current) return;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(histDateInput) || !/^\d{2}:\d{2}(:\d{2})?$/.test(histTimeInput)) {
      return;
    }
    const timer = window.setTimeout(() => {
      histInputDirtyRef.current = false;
      loadHistoricalSession(spec.symbol, spec.assetClass, histDateInput, histTimeInput, false);
    }, 350);
    return () => window.clearTimeout(timer);
  }, [appMode, spec.symbol, spec.assetClass, histDateInput, histTimeInput, loadHistoricalSession]);

  const handleHistDateChange = (nextDate: string) => {
    histInputDirtyRef.current = true;
    setHistDateInput(nextDate);
    feedHub.controlHistorical(ladderId, { playing: false });
    setHistValid(false);
    if (
      historicalAvailability &&
      historicalAvailability.dates.length > 0 &&
      /^\d{4}-\d{2}-\d{2}$/.test(nextDate)
    ) {
      const candidateMs = zonedDateTimeToEpochMs(
        nextDate,
        histTimeInput || '09:30:00',
        timeZone
      );
      if (candidateMs !== null) {
        const td = tradingDateForEpochMs(candidateMs);
        if (!historicalAvailability.dates.includes(td)) {
          setHistError(
            `No historical data for ${td} (available: ${historicalAvailability.minDate} – ${historicalAvailability.maxDate}).`
          );
          return;
        }
      }
    }
    setHistError(null);
  };

  const handleHistTimeChange = (nextTime: string) => {
    histInputDirtyRef.current = true;
    setHistTimeInput(nextTime);
    feedHub.controlHistorical(ladderId, { playing: false });
    setHistValid(false);
    setHistError(null);
  };

  const handleHistoricalLoadSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    histInputDirtyRef.current = false;
    const targetSym = symbolInput.trim().toUpperCase() || spec.symbol;
    const targetClass = assetClassInput;
    if (targetSym !== spec.symbol || targetClass !== spec.assetClass) {
      const startMs = zonedDateTimeToEpochMs(histDateInput, histTimeInput, timeZone);
      if (startMs !== null) histStartEpochRef.current = startMs;
      onChangeSpec(inferInstrumentSpec(targetSym, targetClass));
      return;
    }
    loadHistoricalSession(targetSym, targetClass, histDateInput, histTimeInput, false);
  };

  const handleHistoricalPlayToggle = () => {
    if (!histValid || histLoading) return;
    if (histState.eof) {
      loadHistoricalSession(spec.symbol, spec.assetClass, histDateInput, histTimeInput, true);
      return;
    }
    feedHub.controlHistorical(ladderId, { playing: !histState.playing });
  };

  const handleHistoricalSpeedChange = (nextSpeed: PlaybackSpeed) => {
    setHistSpeed(nextSpeed);
    feedHub.controlHistorical(ladderId, { speed: nextSpeed });
  };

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
    if (
      appMode === 'historical' &&
      nextSpec.symbol === spec.symbol &&
      nextSpec.assetClass === spec.assetClass
    ) {
      loadHistoricalSession(nextSpec.symbol, nextSpec.assetClass, histDateInput, histTimeInput, false);
      return;
    }
    if (appMode === 'historical') {
      const startMs = zonedDateTimeToEpochMs(histDateInput, histTimeInput, timeZone);
      if (startMs !== null) histStartEpochRef.current = startMs;
    }
    onChangeSpec(nextSpec);
  };

  const openPrice = hud?.openPrice ?? 0;
  const highPrice = hud?.highPrice ?? 0;
  const lowPrice = hud?.lowPrice ?? 0;
  const vwapPrice = hud?.vwap ?? 0;

  const bidVenue = hud ? getExchangeLabel(hud.bestBidExchange, spec.assetClass) : '';
  const askVenue = hud ? getExchangeLabel(hud.bestAskExchange, spec.assetClass) : '';

  const alertMessage =
    appMode === 'historical'
      ? histError
      : bootstrapError || (connectionStatus.state === 'error' ? connectionStatus.message : null);

  const histTzAbbr = getTimeZoneAbbrAt(
    histStartEpochRef.current ?? Date.now(),
    timeZone
  );
  const replayClockMs =
    histState.currentTimeMs > 0
      ? histState.currentTimeMs
      : histStartEpochRef.current ?? 0;
  const replayClockLabel =
    replayClockMs > 0 ? formatShortTimeInZone(replayClockMs, timeZone) : '—';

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
                title={spec.symbol}
              />
              <select
                className="add-symbol-select"
                value={assetClassInput}
                onChange={(e) => {
                  const nextClass = e.target.value as AssetClass;
                  setAssetClassInput(nextClass);
                  const sym = symbolInput.trim().toUpperCase() || spec.symbol;
                  if (appMode === 'historical') {
                    const startMs = zonedDateTimeToEpochMs(histDateInput, histTimeInput, timeZone);
                    if (startMs !== null) histStartEpochRef.current = startMs;
                  }
                  onChangeSpec(inferInstrumentSpec(sym, nextClass));
                }}
                aria-label="Asset type"
              >
                {ASSET_CLASS_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.shortLabel}
                  </option>
                ))}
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
                  ? histLoading
                    ? 'Loading historical data…'
                    : histValid
                    ? 'Historical 1s NBBO + Trades'
                    : histError || 'Historical playback awaiting valid symbol and start time'
                  : connectionStatus.message
              }
            >
              <span
                className={`status-dot ${
                  appMode === 'historical'
                    ? histLoading
                      ? 'connecting'
                      : histValid
                      ? 'connected'
                      : histError
                      ? 'error'
                      : 'disconnected'
                    : connectionStatus.state
                }`}
              />
              {appMode === 'historical' ? 'L1' : hud?.isL1Only ? 'L1' : 'L2'}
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

        {/* Historical Start Time + Playback Transport Bar (directly below symbol row) */}
        {appMode === 'historical' && (
          <div className={`historical-bar ${histError ? 'historical-bar-invalid' : ''}`}>
            <form className="historical-time-row" onSubmit={handleHistoricalLoadSubmit}>
              <input
                type="date"
                className="historical-date-input"
                aria-label={`${spec.symbol} historical start date`}
                value={histDateInput}
                min={historicalAvailability?.minDate ?? undefined}
                max={historicalAvailability?.maxDate ?? undefined}
                onChange={(e) => handleHistDateChange(e.target.value)}
              />
              <input
                type="time"
                step="1"
                className="historical-time-input"
                aria-label={`${spec.symbol} historical start time`}
                value={histTimeInput}
                onChange={(e) => handleHistTimeChange(e.target.value)}
              />
              {histTzAbbr && <span className="historical-tz-label">{histTzAbbr}</span>}
              <button
                type="submit"
                className="btn btn-xs btn-primary historical-load-btn"
                disabled={histLoading}
              >
                {histLoading ? '…' : 'Load'}
              </button>
            </form>

            <div className="historical-transport-row">
              <button
                type="button"
                className={`btn btn-xs historical-play-btn ${
                  histState.playing ? 'btn-toggle-on' : ''
                }`}
                onClick={handleHistoricalPlayToggle}
                disabled={!histValid || histLoading}
                aria-label={
                  histState.playing
                    ? `Pause ${spec.symbol} replay`
                    : histState.eof
                    ? `Replay ${spec.symbol} from start`
                    : `Play ${spec.symbol} replay`
                }
              >
                {histState.playing ? '❚❚ Pause' : histState.eof ? '↻ Replay' : '▶ Play'}
              </button>

              <div
                className="historical-speed-group"
                role="group"
                aria-label="Playback speed"
              >
                {PLAYBACK_SPEEDS.map((spd) => (
                  <button
                    key={spd}
                    type="button"
                    className={`btn btn-xs historical-speed-btn ${
                      histSpeed === spd ? 'btn-toggle-on' : ''
                    }`}
                    aria-pressed={histSpeed === spd}
                    onClick={() => handleHistoricalSpeedChange(spd)}
                  >
                    {formatSpeedLabel(spd)}
                  </button>
                ))}
              </div>

              <span
                className="historical-clock"
                title={`Playback clock (${timeZone})`}
                aria-label="Replay timestamp"
              >
                {replayClockLabel}
              </span>
            </div>
          </div>
        )}

        {alertMessage && (
          <div className="ladder-alert-banner" role="alert">
            {alertMessage}
          </div>
        )}

        {/* Session Markers (consistent with M column) & Summary Stats */}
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
            {(bidVenue || askVenue) && (
              <div className="mini-stat">
                <span className="mini-stat-label">BBO</span>
                <span
                  className="mini-stat-val mini-stat-bbo"
                  title={`${bidVenue || '—'}/${askVenue || '—'}`}
                >
                  {bidVenue || '—'}/{askVenue || '—'}
                </span>
              </div>
            )}
          </div>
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
            <option value={1}>1× ({formatTickSize(spec.tickSize)})</option>
            <option value={2}>2×</option>
            <option value={4}>4×</option>
            <option value={5}>5×</option>
            <option value={10}>10×</option>
            <option value={25}>25×</option>
          </select>
        </div>

        <div className="control-group">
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
            onClick={() => {
              setDisplay({ ...DEFAULT_DISPLAY });
              setShowTape(DEFAULT_SHOW_TAPE);
              if (appMode === 'historical') {
                setHistReloadToken((n) => n + 1);
              } else {
                feedHub.resetSession(ladderId);
              }
            }}
            title={
              appMode === 'historical'
                ? 'Reset columns to defaults & rewind replay to start time'
                : 'Reset columns to defaults & clear session stats'
            }
          >
            Reset
          </button>
        </div>
      </div>

      {/* Main High-Frequency Canvas + Optional Bottom Time & Sales */}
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
              <span title={`Execution time (${timeZone})`}>TIME</span>
              <span>PRICE</span>
              <span className="tape-col-right">QTY</span>
              <span className="tape-col-right" title="Running total volume traded at this price">
                VAP
              </span>
              <span className="tape-col-right">VENUE</span>
            </div>
            <div className="tape-list">
              {prints.map((p) => {
                const timeLabel = formatTimestampMs(p.timestampMs, timeZone);
                const priceLabel = formatPrice(p.price, spec.decimals, spec.priceFormat);
                const venueLabel = getExchangeLabel(p.exchange, spec.assetClass);
                return (
                  <div
                    key={p.id}
                    className={`tape-row ${p.side >= 0 ? 'buy' : 'sell'}`}
                  >
                    <span className="tape-time" title={timeLabel}>
                      {timeLabel}
                    </span>
                    <span title={priceLabel}>{priceLabel}</span>
                    <span className="tape-col-right">{formatSize(p.size, spec.assetClass)}</span>
                    <span
                      className="tape-vap tape-col-right"
                      title="Running total traded at this price"
                    >
                      {formatSize(p.cumAtPrice, spec.assetClass)}
                    </span>
                    <span className="tape-venue tape-col-right" title={venueLabel}>
                      {venueLabel}
                    </span>
                  </div>
                );
              })}
            </div>
          </aside>
        )}
      </div>

      {/* Footer Hints */}
      <div className="ladder-footer">
        <span>Double-click/tap or Space: center</span>
        <span>Drag/Wheel: scroll</span>
      </div>
    </section>
  );
};
