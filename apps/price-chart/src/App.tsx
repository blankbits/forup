import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { HelpModal } from './components/HelpModal';
import { ConnectionAlertStrip } from './components/ConnectionAlertStrip';
import { PriceChartCanvas } from './components/PriceChartCanvas';
import { TopBarClock } from './components/TopBarClock';
import {
  classifyConnectionError,
  computeReconnectDelayMs,
  createIdleController,
  type ConnectionAlert,
} from 'forup-node-lake/browser';
import { addCalendarDays } from '../barScaling.js';
import {
  computeNiceTicks,
  computeVisibleExtents,
  computeVolumeProfile,
  DEFAULT_TIME_ZONE,
  DEFAULT_VAP_BINS,
  defaultBarSizeForPeriod,
  estimatePeriodTradingDays,
  formatBarCrosshairLabel,
  formatCompactVolume,
  formatPrice,
  formatSignedChange,
  getNyDateString,
  inferPriceDecimals,
  isBarSizeAllowed,
  isIntradayBarSize,
  isValidTimeZone,
} from './engine/chartMath';
import {
  type FeedPauseReason,
  HIDDEN_PAUSE_MS,
  IDLE_CHECK_INTERVAL_MS,
  IDLE_SLEEP_AFTER_MS,
  pauseMessageForReason,
} from './engine/idlePolicy';
import { applyLiveEventToBars, type MassiveLiveEvent } from './engine/liveBarUpdater';
import {
  BAR_SIZE_OPTIONS,
  DEFAULT_PRESET,
  DEFAULT_SYMBOL,
  PERIOD_PRESETS,
  POPULAR_SYMBOLS,
  type AppMode,
  type BarSizeId,
  type BarsResponse,
  type ChartType,
  type HistoricalAvailability,
  type LiveSocketState,
  type OhlcvBar,
  type PeriodPresetId,
  type ViewRange,
} from './types/chart';

const STORAGE_KEY = 'forup-price-chart-prefs-v2';
const LEGACY_STORAGE_KEY = 'forup-price-chart-prefs-v1';

interface SavedPrefs {
  mode: AppMode;
  symbol: string;
  preset: PeriodPresetId;
  barSize: BarSizeId;
  chartType: ChartType;
  showHighLow: boolean;
  showVolumeProfile: boolean;
  adjusted: boolean;
  extendedHours: boolean;
  timeZone: string;
}

const DEFAULT_PREFS: SavedPrefs = {
  mode: 'live',
  symbol: DEFAULT_SYMBOL,
  preset: DEFAULT_PRESET,
  barSize: defaultBarSizeForPeriod(DEFAULT_PRESET),
  chartType: 'candlestick',
  showHighLow: true,
  showVolumeProfile: false,
  adjusted: true,
  extendedHours: false,
  timeZone: DEFAULT_TIME_ZONE,
};

function loadPrefs(): SavedPrefs {
  try {
    const rawV2 = window.localStorage.getItem(STORAGE_KEY);
    const isLegacyMigration = !rawV2;
    const raw = rawV2 ?? window.localStorage.getItem(LEGACY_STORAGE_KEY);
    if (!raw) return DEFAULT_PREFS;
    const p = JSON.parse(raw) as Partial<SavedPrefs>;
    const mode: AppMode = p.mode === 'historical' || p.mode === 'live' ? p.mode : DEFAULT_PREFS.mode;
    const rawPreset: PeriodPresetId = PERIOD_PRESETS.some((o) => o.id === p.preset)
      ? (p.preset as PeriodPresetId)
      : DEFAULT_PREFS.preset;
    const preset: PeriodPresetId = mode === 'historical' && rawPreset === 'today' ? '1td' : rawPreset;
    const barSize: BarSizeId = BAR_SIZE_OPTIONS.some((o) => o.id === p.barSize)
      ? (p.barSize as BarSizeId)
      : defaultBarSizeForPeriod(preset);
    const safeBarSize: BarSizeId =
      preset !== 'custom' && !isBarSizeAllowed(barSize, mode, estimatePeriodTradingDays(preset, '', ''))
        ? defaultBarSizeForPeriod(preset)
        : barSize;
    return {
      mode,
      symbol:
        typeof p.symbol === 'string' && p.symbol.trim()
          ? p.symbol.trim().toUpperCase().slice(0, 20)
          : DEFAULT_PREFS.symbol,
      preset,
      barSize: safeBarSize,
      chartType:
        !isLegacyMigration && (p.chartType === 'candlestick' || p.chartType === 'line')
          ? p.chartType
          : DEFAULT_PREFS.chartType,
      showHighLow: typeof p.showHighLow === 'boolean' ? p.showHighLow : DEFAULT_PREFS.showHighLow,
      showVolumeProfile:
        typeof p.showVolumeProfile === 'boolean'
          ? p.showVolumeProfile
          : DEFAULT_PREFS.showVolumeProfile,
      adjusted: typeof p.adjusted === 'boolean' ? p.adjusted : DEFAULT_PREFS.adjusted,
      extendedHours:
        typeof p.extendedHours === 'boolean' ? p.extendedHours : DEFAULT_PREFS.extendedHours,
      timeZone:
        typeof p.timeZone === 'string' && isValidTimeZone(p.timeZone)
          ? p.timeZone
          : DEFAULT_PREFS.timeZone,
    };
  } catch {
    return DEFAULT_PREFS;
  }
}

const shiftDateDays = addCalendarDays;

export const App: React.FC = () => {
  const initialPrefs = useMemo(() => loadPrefs(), []);
  const todayEt = getNyDateString(Date.now());

  const [mode, setMode] = useState<AppMode>(initialPrefs.mode);
  const [symbol, setSymbol] = useState<string>(initialPrefs.symbol);
  const [symbolInput, setSymbolInput] = useState<string>(initialPrefs.symbol);
  const [preset, setPreset] = useState<PeriodPresetId>(initialPrefs.preset);
  const [barSize, setBarSize] = useState<BarSizeId>(initialPrefs.barSize);
  const [chartType, setChartType] = useState<ChartType>(initialPrefs.chartType);
  const [showHighLow, setShowHighLow] = useState<boolean>(initialPrefs.showHighLow);
  const [showVolumeProfile, setShowVolumeProfile] = useState<boolean>(
    initialPrefs.showVolumeProfile
  );
  const [adjusted, setAdjusted] = useState<boolean>(initialPrefs.adjusted);
  const [extendedHours, setExtendedHours] = useState<boolean>(initialPrefs.extendedHours);
  const [timeZone, setTimeZone] = useState<string>(initialPrefs.timeZone);
  const [showHelpModal, setShowHelpModal] = useState<boolean>(false);

  // Date inputs
  const [customFrom, setCustomFrom] = useState<string>(() => shiftDateDays(todayEt, -90));
  const [customTo, setCustomTo] = useState<string>(todayEt);
  const [histAsOf, setHistAsOf] = useState<string>('');
  const [histAvailability, setHistAvailability] = useState<HistoricalAvailability | null>(null);

  // Data state
  const [loading, setLoading] = useState<boolean>(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [responseMeta, setResponseMeta] = useState<Omit<BarsResponse, 'bars'> | null>(null);
  const [bars, setBars] = useState<OhlcvBar[]>([]);
  const [viewRange, setViewRange] = useState<ViewRange>({ startIndex: 0, endIndex: 0 });
  const [hoverBar, setHoverBar] = useState<OhlcvBar | null>(null);
  const [hoverBarIndex, setHoverBarIndex] = useState<number | null>(null);
  const [liveSocketState, setLiveSocketState] = useState<LiveSocketState>('idle');
  const [liveWsAlert, setLiveWsAlert] = useState<ConnectionAlert | null>(null);
  const [barsErrorAlert, setBarsErrorAlert] = useState<ConnectionAlert | null>(null);
  const [histAvailAlert, setHistAvailAlert] = useState<ConnectionAlert | null>(null);
  const [histAvailLoading, setHistAvailLoading] = useState(false);
  const [dismissedAlertKey, setDismissedAlertKey] = useState<string | null>(null);
  const [liveReconnectNonce, setLiveReconnectNonce] = useState<number>(0);
  const [barsRetryNonce, setBarsRetryNonce] = useState<number>(0);
  const [histAvailRetryNonce, setHistAvailRetryNonce] = useState<number>(0);
  const [resumeEpoch, setResumeEpoch] = useState<number>(0);
  const modeRef = useRef<AppMode>(mode);
  modeRef.current = mode;

  // Scale-to-zero idle / visibility pause
  const [pauseReason, setPauseReason] = useState<FeedPauseReason | null>(null);
  const pauseReasonRef = useRef<FeedPauseReason | null>(null);
  pauseReasonRef.current = pauseReason;

  // Keep refs of live WS bar options so socket handler always folds into current bar size
  const metaRef = useRef<{
    symbol: string;
    timespan: BarsResponse['timespan'];
    bucketSec: number;
    extendedHours: boolean;
  } | null>(null);

  const followTailRef = useRef<boolean>(true);
  const histDefaultsAppliedRef = useRef<boolean>(false);

  // Persist user preferences
  useEffect(() => {
    try {
      const payload: SavedPrefs = {
        mode,
        symbol,
        preset,
        barSize,
        chartType,
        showHighLow,
        showVolumeProfile,
        adjusted,
        extendedHours,
        timeZone,
      };
      window.localStorage.setItem(STORAGE_KEY, JSON.stringify(payload));
    } catch {
      // ignore storage errors
    }
  }, [
    mode,
    symbol,
    preset,
    barSize,
    chartType,
    showHighLow,
    showVolumeProfile,
    adjusted,
    extendedHours,
    timeZone,
  ]);

  // Scale-to-zero visibility & inactivity lifecycle
  const pauseFeed = useCallback((reason: FeedPauseReason) => {
    if (pauseReasonRef.current === reason) return;
    pauseReasonRef.current = reason;
    setPauseReason(reason);
  }, []);

  const idleCtrlRef = useRef<ReturnType<typeof createIdleController> | null>(null);

  const resumeFeed = useCallback(() => {
    if (pauseReasonRef.current !== null) {
      pauseReasonRef.current = null;
      setPauseReason(null);
      if (modeRef.current === 'live') {
        setResumeEpoch((n) => n + 1);
      }
      idleCtrlRef.current?.manualResume();
    }
  }, []);

  useEffect(() => {
    const ctrl = createIdleController({
      hiddenGraceMs: HIDDEN_PAUSE_MS,
      idleSleepMs: IDLE_SLEEP_AFTER_MS,
      checkIntervalMs: IDLE_CHECK_INTERVAL_MS,
      onPause: (reason) => {
        pauseFeed(reason === 'hidden' ? 'hidden' : 'idle');
      },
      onResume: () => {
        resumeFeed();
      },
    });
    idleCtrlRef.current = ctrl;
    return () => {
      idleCtrlRef.current = null;
      ctrl.destroy();
    };
  }, [pauseFeed, resumeFeed]);

  // Fetch Historical GCS availability when entering Historical mode
  useEffect(() => {
    if (mode !== 'historical' || histAvailability) return;
    const ctrl = new AbortController();
    setHistAvailLoading(true);
    fetch('/api/historical/availability', { signal: ctrl.signal })
      .then(async (res) => {
        const data = (await res.json()) as HistoricalAvailability;
        if (!res.ok) {
          const err = new Error(data?.message || `HTTP ${res.status}`) as Error & { status?: number };
          err.status = res.status;
          throw err;
        }
        return data;
      })
      .then((data: HistoricalAvailability) => {
        if (ctrl.signal.aborted) return;
        setHistAvailLoading(false);
        if (data?.ok && data.maxDate) {
          setHistAvailability(data);
          setHistAvailAlert(null);
          if (!histDefaultsAppliedRef.current) {
            histDefaultsAppliedRef.current = true;
            setHistAsOf((prev) => prev || data.maxDate || '');
            setCustomTo((prev) => (prev === todayEt && data.maxDate ? data.maxDate : prev));
            setCustomFrom((prev) =>
              data.maxDate && prev > data.maxDate ? shiftDateDays(data.maxDate, -90) : prev
            );
          }
        } else {
          const msg = data?.message || 'Unable to load historical date availability.';
          setHistAvailAlert({
            ...classifyConnectionError({ source: 'GCP', message: msg }),
            occurredAt: Date.now(),
          });
        }
      })
      .catch((err: unknown) => {
        if (!ctrl.signal.aborted) {
          setHistAvailLoading(false);
          const rawMsg = err instanceof Error ? err.message : String(err);
          const status = (err as { status?: number })?.status ?? null;
          setHistAvailAlert({
            ...classifyConnectionError({
              source: 'GCP',
              status,
              message: rawMsg,
              fallbackMessage: 'Unable to reach GCP storage — historical availability unavailable',
            }),
            occurredAt: Date.now(),
          });
        }
      });
    return () => {
      ctrl.abort();
    };
  }, [mode, histAvailability, todayEt, histAvailRetryNonce]);

  // Adjust custom date bounds & snap incompatible barSize when switching between modes
  const handleModeChange = (nextMode: AppMode) => {
    if (nextMode === mode) return;
    resumeFeed();
    setErrorMsg(null);
    setBarsErrorAlert(null);
    setLiveWsAlert(null);
    setHistAvailAlert(null);
    setDismissedAlertKey(null);
    setHoverBar(null);
    setHoverBarIndex(null);
    setMode(nextMode);
    let nextTo = customTo;
    let nextFrom = customFrom;
    if (nextMode === 'live' && customTo > todayEt) {
      nextTo = todayEt;
      setCustomTo(nextTo);
    }
    if (nextMode === 'historical' && histAvailability?.maxDate) {
      if (!histAsOf) setHistAsOf(histAvailability.maxDate);
      if (customTo > histAvailability.maxDate) {
        nextTo = histAvailability.maxDate;
        setCustomTo(nextTo);
        if (customFrom > histAvailability.maxDate) {
          nextFrom = shiftDateDays(histAvailability.maxDate, -90);
          setCustomFrom(nextFrom);
        }
      }
    }
    const nextPreset: PeriodPresetId =
      nextMode === 'historical' && preset === 'today' ? '1td' : preset;
    if (nextPreset !== preset) {
      setPreset(nextPreset);
    }
    const nextTradingDays = estimatePeriodTradingDays(nextPreset, nextFrom, nextTo);
    if (!isBarSizeAllowed(barSize, nextMode, nextTradingDays)) {
      setBarSize(defaultBarSizeForPeriod(nextPreset, nextFrom, nextTo));
    }
  };

  // Load OHLCV bars whenever query parameters change
  useEffect(() => {
    if (mode === 'historical' && !histAvailability) {
      return;
    }
    if (preset === 'custom' && (!customFrom || !customTo)) {
      return;
    }
    if (preset === 'custom' && customFrom > customTo) {
      setLoading(false);
      setBars([]);
      setResponseMeta(null);
      setHoverBar(null);
      setHoverBarIndex(null);
      metaRef.current = null;
      setBarsErrorAlert(null);
      setErrorMsg('Start date must be on or before end date.');
      return;
    }

    const controller = new AbortController();
    setLoading(true);
    setErrorMsg(null);
    setHoverBar(null);
    setHoverBarIndex(null);

    const params = new URLSearchParams({
      symbol,
      preset,
      barSize,
      adjusted: adjusted ? '1' : '0',
      extended: extendedHours ? '1' : '0',
    });

    if (preset === 'custom') {
      params.set('from', customFrom);
      params.set('to', customTo);
    } else if (mode === 'historical' && histAsOf) {
      params.set('asOf', histAsOf);
    }

    const endpoint = mode === 'live' ? '/api/live/bars' : '/api/historical/bars';

    fetch(`${endpoint}?${params.toString()}`, { signal: controller.signal })
      .then(async (res) => {
        const data = (await res.json()) as BarsResponse;
        if (!res.ok || !data.ok) {
          const err = new Error(
            data?.message || `Request failed (HTTP ${res.status})`
          ) as Error & { status?: number };
          err.status = res.status;
          throw err;
        }
        return data;
      })
      .then((data) => {
        if (controller.signal.aborted) return;
        const { bars: nextBars, ...meta } = data;
        setBarsErrorAlert(null);
        setHoverBar(null);
        setHoverBarIndex(null);
        setResponseMeta(meta);
        setBars(nextBars);
        setViewRange({
          startIndex: 0,
          endIndex: Math.max(0, nextBars.length - 1),
        });
        followTailRef.current = true;
        metaRef.current = {
          symbol: meta.symbol,
          timespan: meta.timespan,
          bucketSec: meta.bucketSec,
          extendedHours: Boolean(meta.extendedHours || meta.extendedFallback),
        };
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return;
        setBars([]);
        setHoverBar(null);
        setHoverBarIndex(null);
        setResponseMeta(null);
        metaRef.current = null;
        const rawMsg = err instanceof Error ? err.message : String(err);
        const status = (err as { status?: number })?.status ?? null;
        setErrorMsg(rawMsg);
        setDismissedAlertKey(null);
        setBarsErrorAlert({
          ...classifyConnectionError({
            source: mode === 'live' ? 'MASSIVE' : 'GCP',
            status,
            message: rawMsg,
          }),
          occurredAt: Date.now(),
        });
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });

    return () => controller.abort();
  }, [
    mode,
    symbol,
    preset,
    barSize,
    adjusted,
    extendedHours,
    customFrom,
    customTo,
    histAsOf,
    histAvailability,
    resumeEpoch,
    barsRetryNonce,
  ]);

  // Live WebSocket stream (only in Live mode, when matching metadata loaded, range includes today, and not paused)
  const shouldStreamLive =
    mode === 'live' &&
    pauseReason === null &&
    responseMeta?.mode === 'live' &&
    responseMeta?.symbol === symbol &&
    (preset !== 'custom' || customTo >= todayEt);

  useEffect(() => {
    if (!shouldStreamLive) {
      setLiveWsAlert(null);
      setLiveSocketState(pauseReason !== null && mode === 'live' ? 'paused' : 'idle');
      return;
    }

    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${proto}//${window.location.host}/ws/live`;
    let closed = false;
    let wasLive = false;
    let errorReported = false;
    let reconnectAttempt = 0;
    let ws: WebSocket | null = null;
    let subscribedTopic = '';
    let connectTimer: number | null = null;
    let disconnectTimer: number | null = null;
    let reconnectTimer: number | null = null;

    const clearTimers = () => {
      if (connectTimer !== null) {
        window.clearTimeout(connectTimer);
        connectTimer = null;
      }
      if (disconnectTimer !== null) {
        window.clearTimeout(disconnectTimer);
        disconnectTimer = null;
      }
      if (reconnectTimer !== null) {
        window.clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
    };

    const reportError = (kind: 'lost' | 'connect_failed' | 'auth_failed') => {
      if (closed || errorReported) return;
      errorReported = true;
      setLiveSocketState('error');
      setDismissedAlertKey(null);
      setLiveWsAlert({
        source: 'MASSIVE',
        severity: 'error',
        message:
          kind === 'auth_failed'
            ? 'Massive WebSocket authentication failed'
            : kind === 'lost'
              ? 'Live feed disconnected — retrying…'
              : 'Unable to connect to live feed — retrying…',
        occurredAt: Date.now(),
      });
    };

    const scheduleReconnect = () => {
      if (closed || reconnectTimer !== null) return;
      const delayMs = computeReconnectDelayMs(reconnectAttempt);
      reconnectAttempt += 1;
      reconnectTimer = window.setTimeout(() => {
        reconnectTimer = null;
        if (!closed) {
          openSocket();
        }
      }, delayMs);
    };

    const openSocket = () => {
      if (closed) return;
      let attemptAuthed = false;
      errorReported = false;
      subscribedTopic = '';
      setLiveSocketState('connecting');

      if (connectTimer !== null) window.clearTimeout(connectTimer);
      connectTimer = window.setTimeout(() => {
        if (closed || attemptAuthed) return;
        if (ws) {
          try {
            ws.close();
          } catch {
            // ignore
          }
        }
        reportError('connect_failed');
        scheduleReconnect();
      }, 12_000);

      let sock: WebSocket;
      try {
        sock = new WebSocket(wsUrl);
      } catch {
        reportError('connect_failed');
        scheduleReconnect();
        return;
      }
      ws = sock;

      sock.onopen = () => {
        if (closed || ws !== sock) return;
        sock.send(JSON.stringify({ action: 'auth', params: '' }));
      };

      sock.onmessage = (event) => {
        if (closed || ws !== sock) return;
        let items: Array<MassiveLiveEvent & { status?: string }>;
        try {
          const parsed = JSON.parse(String(event.data));
          items = Array.isArray(parsed) ? parsed : [parsed];
        } catch {
          return;
        }

        for (let i = 0; i < items.length; i++) {
          const msg = items[i];
          if (!msg || typeof msg !== 'object') continue;
          if (msg.ev === 'status') {
            if (msg.status === 'auth_success' && sock.readyState === WebSocket.OPEN) {
              attemptAuthed = true;
              wasLive = true;
              reconnectAttempt = 0;
              errorReported = false;
              clearTimers();
              const target = metaRef.current;
              if (target) {
                subscribedTopic =
                  target.timespan === 'minute' && target.bucketSec === 60
                    ? `AM.${target.symbol},T.${target.symbol}`
                    : `T.${target.symbol}`;
                sock.send(JSON.stringify({ action: 'subscribe', params: subscribedTopic }));
              }
              setLiveWsAlert(null);
              setLiveSocketState('live');
            } else if (msg.status === 'auth_failed') {
              closed = true;
              clearTimers();
              reportError('auth_failed');
              try {
                sock.close();
              } catch {
                // ignore
              }
              return;
            } else if (msg.status === 'error') {
              reportError(wasLive ? 'lost' : 'connect_failed');
            } else if (msg.status === 'disconnected') {
              setLiveSocketState('connecting');
              if (disconnectTimer === null) {
                disconnectTimer = window.setTimeout(() => {
                  disconnectTimer = null;
                  reportError('lost');
                }, 4_000);
              }
            }
            continue;
          }

          const target = metaRef.current;
          if (!target) continue;
          if (msg.ev === 'T' || msg.ev === 'AM') {
            setBars((prevBars) => applyLiveEventToBars(prevBars, msg, target));
          }
        }
      };

      sock.onerror = () => {
        if (ws !== sock) return;
        reportError(wasLive ? 'lost' : 'connect_failed');
      };

      sock.onclose = () => {
        if (ws !== sock) return;
        if (connectTimer !== null) {
          window.clearTimeout(connectTimer);
          connectTimer = null;
        }
        if (disconnectTimer !== null) {
          window.clearTimeout(disconnectTimer);
          disconnectTimer = null;
        }
        if (!closed) {
          reportError(wasLive ? 'lost' : 'connect_failed');
          scheduleReconnect();
        }
      };
    };

    setLiveWsAlert(null);
    openSocket();

    return () => {
      closed = true;
      clearTimers();
      if (ws) {
        if (subscribedTopic && ws.readyState === WebSocket.OPEN) {
          try {
            ws.send(JSON.stringify({ action: 'unsubscribe', params: subscribedTopic }));
          } catch {
            // ignore
          }
        }
        try {
          ws.close();
        } catch {
          // ignore
        }
      }
    };
  }, [
    shouldStreamLive,
    symbol,
    preset,
    pauseReason,
    mode,
    responseMeta?.symbol,
    responseMeta?.barSize,
    responseMeta?.timespan,
    responseMeta?.bucketSec,
    responseMeta?.extendedHours,
    responseMeta?.extendedFallback,
    liveReconnectNonce,
  ]);

  // Keep view range anchored to latest bar when follow-tail is active
  useEffect(() => {
    if (!followTailRef.current || bars.length === 0) return;
    setViewRange((prev) => {
      const nextEnd = bars.length - 1;
      if (prev.startIndex === 0 && prev.endIndex === nextEnd) return prev;
      return { startIndex: 0, endIndex: nextEnd };
    });
  }, [bars.length]);

  const handleSymbolSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = symbolInput.trim().toUpperCase();
    if (!cleaned) return;
    resumeFeed();
    setSymbolInput(cleaned);
    setSymbol(cleaned);
  };

  const handleChangeViewRange = useCallback((next: ViewRange) => {
    setViewRange(next);
    followTailRef.current = next.startIndex === 0 && next.endIndex >= bars.length - 1;
  }, [bars.length]);

  const handleResetZoom = useCallback(() => {
    followTailRef.current = true;
    setViewRange({
      startIndex: 0,
      endIndex: Math.max(0, bars.length - 1),
    });
  }, [bars.length]);

  const handleHoverBarChange = useCallback((bar: OhlcvBar | null, index: number | null) => {
    setHoverBar(bar);
    setHoverBarIndex(index);
  }, []);

  const isZoomed =
    bars.length > 0 && (viewRange.startIndex > 0 || viewRange.endIndex < bars.length - 1);

  const visibleExtents = useMemo(
    () => computeVisibleExtents(bars, viewRange, chartType),
    [bars, viewRange, chartType]
  );

  const volumeProfile = useMemo(
    () => computeVolumeProfile(bars, viewRange, DEFAULT_VAP_BINS),
    [bars, viewRange]
  );

  const priceTicks = useMemo(
    () =>
      visibleExtents ? computeNiceTicks(visibleExtents.priceMin, visibleExtents.priceMax, 5) : undefined,
    [visibleExtents]
  );

  const priceDecimals = useMemo(
    () => inferPriceDecimals(bars, viewRange, priceTicks),
    [bars, viewRange, priceTicks]
  );

  const formatRibbonReadoutPrice = (value: number) => formatPrice(value, priceDecimals);

  const firstVisibleBar = bars[viewRange.startIndex] ?? null;
  const lastVisibleBar = bars[viewRange.endIndex] ?? null;
  const displayBar = hoverBar ?? lastVisibleBar;
  const changeBasePrice =
    hoverBar !== null && hoverBarIndex !== null
      ? hoverBarIndex > 0
        ? (bars[hoverBarIndex - 1]?.c ?? hoverBar.o)
        : hoverBar.o
      : firstVisibleBar
        ? viewRange.startIndex > 0
          ? (bars[viewRange.startIndex - 1]?.c ?? firstVisibleBar.o)
          : firstVisibleBar.o
        : null;
  const periodDelta =
    displayBar && changeBasePrice !== null ? displayBar.c - changeBasePrice : 0;
  const periodPct =
    displayBar && changeBasePrice !== null && changeBasePrice > 0
      ? (periodDelta / changeBasePrice) * 100
      : 0;

  const isCustomDateInvalid =
    preset === 'custom' && Boolean(customFrom && customTo && customFrom > customTo);

  const activeTradingDays = estimatePeriodTradingDays(preset, customFrom, customTo);
  const showExtendedToggle =
    isIntradayBarSize(barSize) ||
    responseMeta?.timespan === 'minute' ||
    responseMeta?.timespan === 'hour';

  return (
    <div className="app-shell">
      <header className="top-bar">
        <div className="tb-brand">
          <div className="brand-mark">
            <span>PRICE CHART</span>
          </div>

          <div className="mode-picker" role="group" aria-label="Data source mode">
            <button
              type="button"
              className={`mode-picker-btn ${mode === 'live' ? 'active' : ''}`}
              aria-pressed={mode === 'live'}
              onClick={() => handleModeChange('live')}
            >
              Live
            </button>
            <button
              type="button"
              className={`mode-picker-btn ${mode === 'historical' ? 'active' : ''}`}
              aria-pressed={mode === 'historical'}
              onClick={() => handleModeChange('historical')}
            >
              Historical
            </button>
          </div>

          <TopBarClock timeZone={timeZone} onChangeTimeZone={setTimeZone} />
        </div>

        <div className="tb-query">
          <form className="symbol-form" onSubmit={handleSymbolSubmit}>
            <input
              type="text"
              className="symbol-input"
              list="forup-symbols"
              value={symbolInput}
              onChange={(e) => setSymbolInput(e.target.value.toUpperCase())}
              placeholder="Symbol…"
              aria-label="Ticker symbol"
              spellCheck={false}
              autoComplete="off"
            />
            <datalist id="forup-symbols">
              {POPULAR_SYMBOLS.map((s) => (
                <option key={s} value={s} />
              ))}
            </datalist>
            <button type="submit" className="btn btn-xs btn-primary">
              Go
            </button>
          </form>

          <select
            className="toolbar-select toolbar-select-period"
            aria-label="Time period preset"
            title="Time period (trading days)"
            value={preset}
            onChange={(e) => {
              const nextPreset = e.target.value as PeriodPresetId;
              resumeFeed();
              setPreset(nextPreset);
              setBarSize(defaultBarSizeForPeriod(nextPreset, customFrom, customTo));
            }}
          >
            {(mode === 'historical'
              ? PERIOD_PRESETS.filter((opt) => opt.id !== 'today')
              : PERIOD_PRESETS
            ).map((opt) => (
              <option key={opt.id} value={opt.id}>
                {opt.label}
              </option>
            ))}
          </select>

          <select
            className="toolbar-select toolbar-select-bar"
            aria-label="Bar size"
            title="Bar interval (auto-snaps when changing time period)"
            value={barSize}
            onChange={(e) => {
              resumeFeed();
              setBarSize(e.target.value as BarSizeId);
            }}
          >
            {BAR_SIZE_OPTIONS.map((opt) => {
              const allowed = isBarSizeAllowed(opt.id, mode, activeTradingDays);
              const limit =
                mode === 'historical' ? opt.maxTradingDaysHistorical : opt.maxTradingDaysLive;
              return (
                <option key={opt.id} value={opt.id} disabled={!allowed}>
                  {allowed || limit === null ? opt.label : `${opt.label} (≤${limit}td)`}
                </option>
              );
            })}
          </select>

          {preset === 'custom' && (
            <div
              className={`date-range-group ${isCustomDateInvalid ? 'invalid' : ''}`}
              role="group"
              aria-label="Custom date range"
            >
              <input
                type="date"
                className="toolbar-date"
                aria-label="Start date"
                aria-invalid={isCustomDateInvalid}
                value={customFrom}
                min={mode === 'historical' ? histAvailability?.minDate ?? undefined : undefined}
                max={customTo || (mode === 'historical' ? histAvailability?.maxDate ?? undefined : todayEt)}
                onChange={(e) => {
                  const nextFrom = e.target.value;
                  setCustomFrom(nextFrom);
                  if (nextFrom && customTo && nextFrom <= customTo) {
                    const nextDays = estimatePeriodTradingDays('custom', nextFrom, customTo);
                    if (!isBarSizeAllowed(barSize, mode, nextDays)) {
                      setBarSize(defaultBarSizeForPeriod('custom', nextFrom, customTo));
                    }
                  }
                }}
              />
              <span className="date-sep">–</span>
              <input
                type="date"
                className="toolbar-date"
                aria-label="End date"
                aria-invalid={isCustomDateInvalid}
                value={customTo}
                min={customFrom || (mode === 'historical' ? histAvailability?.minDate ?? undefined : undefined)}
                max={mode === 'historical' ? histAvailability?.maxDate ?? undefined : todayEt}
                onChange={(e) => {
                  const nextTo = e.target.value;
                  setCustomTo(nextTo);
                  if (customFrom && nextTo && customFrom <= nextTo) {
                    const nextDays = estimatePeriodTradingDays('custom', customFrom, nextTo);
                    if (!isBarSizeAllowed(barSize, mode, nextDays)) {
                      setBarSize(defaultBarSizeForPeriod('custom', customFrom, nextTo));
                    }
                  }
                }}
              />
            </div>
          )}

          {mode === 'historical' && preset !== 'custom' && (
            <label className="as-of-wrap" title="Anchor historical window ending on or before this trading date">
              <span className="as-of-label">As of</span>
              <input
                type="date"
                className="toolbar-date"
                aria-label="Historical as-of date"
                value={histAsOf}
                min={histAvailability?.minDate ?? undefined}
                max={histAvailability?.maxDate ?? undefined}
                onChange={(e) => setHistAsOf(e.target.value)}
              />
            </label>
          )}
        </div>

        <div className="tb-controls">
          <div className="segmented" role="group" aria-label="Chart type">
            <button
              type="button"
              className={`seg-btn ${chartType === 'candlestick' ? 'active' : ''}`}
              aria-pressed={chartType === 'candlestick'}
              onClick={() => setChartType('candlestick')}
            >
              Candles
            </button>
            <button
              type="button"
              className={`seg-btn ${chartType === 'line' ? 'active' : ''}`}
              aria-pressed={chartType === 'line'}
              onClick={() => setChartType('line')}
            >
              Line
            </button>
          </div>

          <button
            type="button"
            className={`btn btn-xs toggle-hl ${showHighLow ? 'active' : ''}`}
            aria-pressed={showHighLow}
            onClick={() => setShowHighLow((v) => !v)}
            title="Toggle High, Low, and Point of Control (POC) horizontal lines"
          >
            <span className="hl-dot hl-dot-high" aria-hidden="true" />
            <span className="hl-dot hl-dot-low" aria-hidden="true" />
            <span className="hl-dot hl-dot-poc" aria-hidden="true" />
            <span>H/L/POC</span>
          </button>

          <button
            type="button"
            className={`btn btn-xs ${showVolumeProfile ? 'btn-toggle-on' : ''}`}
            aria-pressed={showVolumeProfile}
            onClick={() => setShowVolumeProfile((v) => !v)}
            title="Toggle right-side Volume-at-Price (VAP) bars"
          >
            VAP
          </button>

          <button
            type="button"
            className={`btn btn-xs ${adjusted ? 'btn-toggle-on' : ''}`}
            aria-pressed={adjusted}
            onClick={() => setAdjusted((v) => !v)}
            title={
              mode === 'historical'
                ? 'Adjust historical bars for point-in-time splits from refdata'
                : 'Toggle Massive split-adjusted aggregates'
            }
          >
            Adj
          </button>

          {showExtendedToggle && (
            <button
              type="button"
              className={`btn btn-xs ${extendedHours ? 'btn-toggle-on' : ''}`}
              aria-pressed={extendedHours}
              onClick={() => setExtendedHours((v) => !v)}
              title="Include pre-market and after-hours bars (outside 09:30–16:00 ET)"
            >
              Ext
            </button>
          )}

          {pauseReason !== null && mode === 'live' && (
            <button
              type="button"
              className="btn btn-xs btn-paused-pill"
              onClick={resumeFeed}
              title={pauseMessageForReason(pauseReason)}
            >
              PAUSED · Resume
            </button>
          )}
        </div>

        <button
          type="button"
          className="btn btn-help"
          onClick={() => setShowHelpModal(true)}
          title="Price chart controls & shortcuts"
          aria-label="Help: controls and shortcuts"
        >
          ?
        </button>
      </header>

      {(() => {
        const rawAlert =
          liveWsAlert ?? barsErrorAlert ?? (mode === 'historical' ? histAvailAlert : null);
        const alertKey = rawAlert
          ? `${rawAlert.source}:${rawAlert.message}:${rawAlert.occurredAt}`
          : null;
        const visibleAlert = rawAlert && alertKey !== dismissedAlertKey ? rawAlert : null;
        const isRetrying =
          (Boolean(liveWsAlert) && liveSocketState === 'connecting') ||
          (Boolean(barsErrorAlert) && loading) ||
          (Boolean(histAvailAlert) && histAvailLoading);
        const handleRetry = () => {
          setDismissedAlertKey(null);
          if (liveWsAlert) {
            resumeFeed();
            setLiveReconnectNonce((n) => n + 1);
          } else if (mode === 'historical' && !histAvailability) {
            setHistAvailRetryNonce((n) => n + 1);
          } else if (barsErrorAlert) {
            setBarsRetryNonce((n) => n + 1);
          } else if (histAvailAlert) {
            setHistAvailRetryNonce((n) => n + 1);
          }
        };
        return (
          <ConnectionAlertStrip
            alert={visibleAlert}
            timeZone={timeZone}
            retrying={isRetrying}
            onRetry={handleRetry}
            onDismiss={() => {
              if (alertKey) setDismissedAlertKey(alertKey);
            }}
          />
        );
      })()}

      <section className="info-ribbon" aria-label="Chart summary and hover readout">
        <div className="info-left">
          <span className="info-symbol">{symbol}</span>
          {responseMeta?.symbol === symbol && displayBar && (
            <span className="info-price">{formatPrice(displayBar.c, priceDecimals)}</span>
          )}
          {responseMeta?.symbol === symbol && displayBar && changeBasePrice !== null && (
            <span
              className={`info-change ${
                periodDelta > 0 ? 'up' : periodDelta < 0 ? 'down' : 'flat'
              }`}
            >
              {formatSignedChange(periodDelta, periodPct, priceDecimals)}
            </span>
          )}
          {responseMeta?.fallbackToDaily && (
            <span
              className="status-pill status-pill-warn"
              title="Minute bars are unavailable for this date range; showing daily bars"
            >
              1D fallback
            </span>
          )}
          {responseMeta?.extendedFallback && (
            <span
              className="status-pill status-pill-info"
              title="No Regular Trading Hours bars yet today; showing pre-market bars"
            >
              Pre-market
            </span>
          )}
          {responseMeta?.truncated && (
            <span
              className="status-pill status-pill-warn"
              title="Response reached the maximum page limit and may be truncated"
            >
              Truncated
            </span>
          )}
        </div>

        <div className="info-right">
          {hoverBar && responseMeta?.symbol === symbol ? (
            <div className="ohlcv-readout">
              <span className="ohlcv-ts">
                {formatBarCrosshairLabel(hoverBar, responseMeta.timespan, timeZone)}
              </span>
              <span>
                <em>O</em> {formatRibbonReadoutPrice(hoverBar.o)}
              </span>
              <span>
                <em>H</em> {formatRibbonReadoutPrice(hoverBar.h)}
              </span>
              <span>
                <em>L</em> {formatRibbonReadoutPrice(hoverBar.l)}
              </span>
              <span>
                <em>C</em> {formatRibbonReadoutPrice(hoverBar.c)}
              </span>
              <span>
                <em>V</em> {formatCompactVolume(hoverBar.v)}
              </span>
            </div>
          ) : visibleExtents ? (
            <div className="ohlcv-readout">
              <span className="stat-high">
                <em>H</em> {formatRibbonReadoutPrice(visibleExtents.high)}
              </span>
              <span className="stat-low">
                <em>L</em> {formatRibbonReadoutPrice(visibleExtents.low)}
              </span>
              {volumeProfile && (
                <span className="stat-poc">
                  <em>POC</em> {formatPrice(volumeProfile.pocPrice, priceDecimals)}
                </span>
              )}
              <span>
                <em>VOL</em> {formatCompactVolume(visibleExtents.totalVolume)}
              </span>
              <span>
                <em>BARS</em> {viewRange.endIndex - viewRange.startIndex + 1}
              </span>
            </div>
          ) : null}

          {isZoomed && (
            <button type="button" className="btn btn-xs" onClick={handleResetZoom}>
              Reset Zoom
            </button>
          )}
        </div>
      </section>

      <main className="chart-stage">
        {errorMsg ? (
          <div className="stage-message stage-message-error" role="alert">
            <strong>Unable to load chart data</strong>
            <span>{errorMsg}</span>
          </div>
        ) : !loading && bars.length === 0 ? (
          <div className="stage-message">
            <strong>No bars returned for {symbol}</strong>
            <span>Try another symbol, date range, or toggle Extended hours.</span>
          </div>
        ) : (
          <PriceChartCanvas
            bars={bars}
            viewRange={viewRange}
            chartType={chartType}
            showHighLow={showHighLow}
            showVolumeProfile={showVolumeProfile}
            timespan={responseMeta?.timespan ?? 'day'}
            timeZone={timeZone}
            isLiveActive={mode === 'live' && liveSocketState === 'live'}
            onChangeViewRange={handleChangeViewRange}
            onResetZoom={handleResetZoom}
            onHoverBarChange={handleHoverBarChange}
          />
        )}

        {loading && (
          <div className="stage-loading-pill" aria-live="polite">
            Loading {symbol}…
          </div>
        )}
      </main>

      {showHelpModal && <HelpModal onClose={() => setShowHelpModal(false)} />}
    </div>
  );
};
