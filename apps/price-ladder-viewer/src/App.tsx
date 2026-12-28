import React, { useCallback, useEffect, useRef, useState } from 'react';
import { ConnectionAlertStrip } from './components/ConnectionAlertStrip';
import { ConnectionModal } from './components/ConnectionModal';
import { HelpModal } from './components/HelpModal';
import { PriceLadderPanel } from './components/PriceLadderPanel';
import { TimeZonePickerButton, TopBarClock } from './components/TopBarClock';
import { classifyConnectionError, type ConnectionAlert } from 'forup-node-lake/browser';
import { feedHub } from './engine/FeedHub';
import {
  ACTIVITY_THROTTLE_MS,
  type FeedPauseReason,
  HIDDEN_PAUSE_MS,
  IDLE_CHECK_INTERVAL_MS,
  isIdleExpired,
  pauseMessageForReason,
} from './engine/idlePolicy';
import {
  DEFAULT_TIME_ZONE,
  epochMsToZonedDateTime,
  formatShortTimeInZone,
  getSupportedAssetClassOptions,
  getTimeZoneAbbrAt,
  inferInstrumentSpec,
  INSTRUMENT_CATALOG,
  isValidTimeZone,
  tradingDateForEpochMs,
  zonedDateTimeToEpochMs,
} from './engine/priceUtils';
import {
  PLAYBACK_SPEEDS,
  type AppMode,
  type AssetClass,
  type ConnectionState,
  type FeedConnectionConfig,
  type HistoricalAvailability,
  type HistoricalPlaybackState,
  type InstrumentSpec,
  type PlaybackSpeed,
} from './types/market';

interface LadderSlot {
  id: string;
  spec: InstrumentSpec;
}

const LAYOUT_STORAGE_KEY = 'price-ladder-viewer-layout-v1';
const TIME_ZONE_STORAGE_KEY = 'price-ladder-viewer-tz-v1';
const APP_MODE_STORAGE_KEY = 'price-ladder-viewer-mode-v1';
const QUICK_LAUNCH_SYMBOLS = ['SPY', 'NVDA', 'AAPL', 'TSLA', 'QQQ', 'MSFT', 'ESH7', 'NQH7'];

function loadSavedAppMode(): AppMode {
  try {
    const raw = window.localStorage.getItem(APP_MODE_STORAGE_KEY);
    if (raw === 'historical' || raw === 'live') return raw;
  } catch {
    // ignore storage errors
  }
  return 'live';
}

function loadSavedTimeZone(): string {
  try {
    const raw = window.localStorage.getItem(TIME_ZONE_STORAGE_KEY);
    const normalized =
      raw === 'Europe/Frankfurt'
        ? 'Europe/Berlin'
        : raw === 'Asia/Singapore'
          ? 'Asia/Hong_Kong'
          : raw;
    if (normalized && isValidTimeZone(normalized)) return normalized;
  } catch {
    // ignore storage errors
  }
  return DEFAULT_TIME_ZONE;
}

function loadSavedLayout(): LadderSlot[] | null {
  try {
    const raw = window.localStorage.getItem(LAYOUT_STORAGE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return null;
    const restored: LadderSlot[] = [];
    for (let i = 0; i < parsed.length; i++) {
      const entry = parsed[i];
      if (entry && typeof entry.symbol === 'string' && entry.symbol.trim()) {
        restored.push({
          id: `ladder-${i + 1}`,
          spec: inferInstrumentSpec(
            entry.symbol,
            typeof entry.assetClass === 'string' ? (entry.assetClass as AssetClass) : undefined
          ),
        });
      }
    }
    return restored.length > 0 ? restored : null;
  } catch {
    return null;
  }
}

const DEFAULT_LADDERS: LadderSlot[] = [
  {
    id: 'ladder-1',
    spec: INSTRUMENT_CATALOG.find((c) => c.symbol === 'SPY') ?? INSTRUMENT_CATALOG[6],
  },
];

const INITIAL_CONFIG: FeedConnectionConfig = {
  mode: 'massive-realtime',
  route: 'relay',
  apiKey: '',
  customWsUrl: '',
  futuresExchange: '',
};

function formatSpeedLabel(speed: PlaybackSpeed): string {
  return speed < 1 ? `${String(speed).slice(1)}X` : `${speed}X`;
}

export const App: React.FC = () => {
  const savedInitialRef = useRef<LadderSlot[] | null>(loadSavedLayout());
  const [ladders, setLadders] = useState<LadderSlot[]>(
    savedInitialRef.current ?? DEFAULT_LADDERS
  );
  const [focusedId, setFocusedId] = useState<string>(
    (savedInitialRef.current ?? DEFAULT_LADDERS)[0]?.id ?? ''
  );
  const [appMode, setAppMode] = useState<AppMode>(loadSavedAppMode);
  const [timeZone, setTimeZone] = useState<string>(loadSavedTimeZone);
  const [config, setConfig] = useState<FeedConnectionConfig>(INITIAL_CONFIG);
  const [showConnModal, setShowConnModal] = useState(false);
  const [showHelpModal, setShowHelpModal] = useState(false);
  const [serverHasKey, setServerHasKey] = useState(false);
  const [historicalAvailability, setHistoricalAvailability] =
    useState<HistoricalAvailability | null>(null);
  const [historicalAvailError, setHistoricalAvailError] = useState<string | null>(null);

  // Global Historical playback controls state (shared across all side-by-side ladders)
  const [histDateInput, setHistDateInput] = useState('');
  const [histTimeInput, setHistTimeInput] = useState('');
  const [histStartEpochMs, setHistStartEpochMs] = useState<number | null>(null);
  const [histTradingDate, setHistTradingDate] = useState('');
  const [histDateError, setHistDateError] = useState<string | null>(null);
  const [histLoadSeq, setHistLoadSeq] = useState(0);
  const [histSpeed, setHistSpeed] = useState<PlaybackSpeed>(1);
  const [histClockState, setHistClockState] = useState<HistoricalPlaybackState>({
    playing: false,
    speed: 1,
    currentTimeMs: 0,
    eof: false,
  });
  const [ladderHistStatus, setLadderHistStatus] = useState<
    Record<string, 'loading' | 'valid' | 'no-data'>
  >({});

  const histStartEpochRef = useRef<number | null>(null);
  const histInputDirtyRef = useRef(false);
  const histTimeZoneRef = useRef(timeZone);
  histTimeZoneRef.current = timeZone;

  const [pauseReason, setPauseReason] = useState<FeedPauseReason | null>(null);
  const [resumeEpoch, setResumeEpoch] = useState(0);
  const [statusMap, setStatusMap] = useState<
    Partial<Record<AssetClass, { state: ConnectionState; message: string }>>
  >({});
  const [bootstrapErrors, setBootstrapErrors] = useState<Record<string, string>>({});
  const [histAvailRetryNonce, setHistAvailRetryNonce] = useState(0);
  const [liveBootstrapRetryNonce, setLiveBootstrapRetryNonce] = useState(0);
  const [disconnectAlertActive, setDisconnectAlertActive] = useState(false);
  const [dismissedAlertKey, setDismissedAlertKey] = useState<string | null>(null);
  const [alertRetrying, setAlertRetrying] = useState(false);

  const handleBootstrapError = useCallback((ladderId: string, message: string | null) => {
    setBootstrapErrors((prev) => {
      if (!message) {
        if (!(ladderId in prev)) return prev;
        const next = { ...prev };
        delete next[ladderId];
        return next;
      }
      if (prev[ladderId] === message) return prev;
      return { ...prev, [ladderId]: message };
    });
  }, []);

  const lastInteractionRef = useRef(Date.now());
  const pauseReasonRef = useRef<FeedPauseReason | null>(null);
  const hiddenTimerRef = useRef<number | null>(null);
  const lastAlertTsRef = useRef<{ key: string; ts: number } | null>(null);
  pauseReasonRef.current = pauseReason;

  // Top-bar quick add symbol form
  const [newSymbol, setNewSymbol] = useState('');
  const [newAssetClass, setNewAssetClass] = useState<AssetClass>('stocks');

  // Drag-and-drop reorder state
  const [draggedId, setDraggedId] = useState<string | null>(null);
  const [dropTarget, setDropTarget] = useState<{ id: string; edge: 'before' | 'after' } | null>(
    null
  );

  const nextIdRef = useRef(
    (savedInitialRef.current?.length ?? DEFAULT_LADDERS.length) + 1
  );

  const pauseFeed = useCallback((reason: FeedPauseReason) => {
    if (pauseReasonRef.current === reason) return;
    pauseReasonRef.current = reason;
    setPauseReason(reason);
    feedHub.setPaused(true, pauseMessageForReason(reason));
  }, []);

  const resumeFeed = useCallback(() => {
    if (hiddenTimerRef.current !== null) {
      window.clearTimeout(hiddenTimerRef.current);
      hiddenTimerRef.current = null;
    }
    lastInteractionRef.current = Date.now();
    if (pauseReasonRef.current !== null) {
      pauseReasonRef.current = null;
      setPauseReason(null);
      feedHub.setPaused(false);
      setResumeEpoch((n) => n + 1);
    }
  }, []);

  // Scale-to-zero lifecycle: pause feeds on sustained inactivity or hidden tab
  useEffect(() => {
    let lastActivityTrackMs = 0;

    const onUserActivity = () => {
      const now = Date.now();
      if (now - lastActivityTrackMs < ACTIVITY_THROTTLE_MS && pauseReasonRef.current === null) {
        return;
      }
      lastActivityTrackMs = now;
      lastInteractionRef.current = now;
      if (!document.hidden && pauseReasonRef.current === 'idle') {
        resumeFeed();
      }
    };

    const onVisibilityChange = () => {
      if (document.hidden) {
        if (hiddenTimerRef.current === null) {
          hiddenTimerRef.current = window.setTimeout(() => {
            hiddenTimerRef.current = null;
            if (document.hidden) {
              pauseFeed('hidden');
            }
          }, HIDDEN_PAUSE_MS);
        }
        return;
      }
      if (hiddenTimerRef.current !== null) {
        window.clearTimeout(hiddenTimerRef.current);
        hiddenTimerRef.current = null;
      }
      lastInteractionRef.current = Date.now();
      if (pauseReasonRef.current !== null) {
        resumeFeed();
      }
    };

    const activityEvents: Array<keyof WindowEventMap> = [
      'pointerdown',
      'keydown',
      'wheel',
      'focus',
    ];
    for (const evName of activityEvents) {
      window.addEventListener(evName, onUserActivity, { passive: true });
    }
    document.addEventListener('visibilitychange', onVisibilityChange);

    const idleCheckId = window.setInterval(() => {
      if (
        !document.hidden &&
        pauseReasonRef.current === null &&
        isIdleExpired(lastInteractionRef.current, Date.now())
      ) {
        pauseFeed('idle');
      }
    }, IDLE_CHECK_INTERVAL_MS);

    return () => {
      for (const evName of activityEvents) {
        window.removeEventListener(evName, onUserActivity);
      }
      document.removeEventListener('visibilitychange', onVisibilityChange);
      window.clearInterval(idleCheckId);
      if (hiddenTimerRef.current !== null) {
        window.clearTimeout(hiddenTimerRef.current);
        hiddenTimerRef.current = null;
      }
    };
  }, [pauseFeed, resumeFeed]);

  // Persist user's ladder layout (symbol + assetClass) across reloads
  useEffect(() => {
    try {
      const compact = ladders.map((l) => ({
        symbol: l.spec.symbol,
        assetClass: l.spec.assetClass,
      }));
      window.localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(compact));
    } catch {
      // ignore storage quota errors
    }
  }, [ladders]);

  // Persist selected display time zone across reloads
  useEffect(() => {
    try {
      window.localStorage.setItem(TIME_ZONE_STORAGE_KEY, timeZone);
    } catch {
      // ignore storage quota errors
    }
  }, [timeZone]);

  // Persist selected top-level mode (live | historical) across reloads
  useEffect(() => {
    try {
      window.localStorage.setItem(APP_MODE_STORAGE_KEY, appMode);
    } catch {
      // ignore storage quota errors
    }
  }, [appMode]);

  // Keep worker synced to active top-level mode before opening any live stream
  useEffect(() => {
    feedHub.setAppMode(appMode);
  }, [appMode]);

  // Check if server has a live provider key configured
  useEffect(() => {
    fetch('/api/health')
      .then((res) => (res.ok ? res.json() : null))
      .then((data) => {
        if (Boolean(data?.providers?.massive)) {
          setServerHasKey(true);
        }
      })
      .catch(() => {
        // ignore health check errors when offline
      });
  }, []);

  // Load historical trading date availability whenever Historical mode is active
  useEffect(() => {
    if (appMode !== 'historical' || historicalAvailability) return;
    let cancelled = false;
    setHistoricalAvailError(null);
    fetch('/api/historical/availability')
      .then(async (res) => {
        const data = await res.json();
        if (!res.ok) {
          throw new Error(data?.message || `HTTP ${res.status}`);
        }
        return data;
      })
      .then((data) => {
        if (cancelled) return;
        if (data?.ok && Array.isArray(data.dates)) {
          setHistoricalAvailability(data as HistoricalAvailability);
          setHistoricalAvailError(null);
          setDismissedAlertKey(null);
        } else {
          setHistoricalAvailError(
            data?.message || 'Unable to load historical trading date availability.'
          );
        }
      })
      .catch((err) => {
        if (!cancelled) {
          const msg = err instanceof Error ? err.message : String(err);
          setHistoricalAvailError(msg);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [appMode, historicalAvailability, histAvailRetryNonce]);

  // Wait 4s before surfacing transient WS disconnects in the shared alert strip
  const hasDisconnectedLiveClass =
    appMode === 'live' &&
    pauseReason === null &&
    ladders.some((slot) => statusMap[slot.spec.assetClass]?.state === 'disconnected');

  useEffect(() => {
    if (!hasDisconnectedLiveClass) {
      setDisconnectAlertActive(false);
      return;
    }
    const timer = window.setTimeout(() => {
      setDisconnectAlertActive(true);
    }, 4_000);
    return () => window.clearTimeout(timer);
  }, [hasDisconnectedLiveClass]);

  // Subscribe to worker connection statuses, global historical clock & push initial config
  useEffect(() => {
    const unsubStatus = feedHub.subscribeStatus((assetClass, state, message) => {
      setStatusMap((prev) => ({ ...prev, [assetClass]: { state, message } }));
    });
    const unsubClock = feedHub.subscribeHistoricalClock((nextClock) => {
      setHistClockState(nextClock);
    });
    feedHub.setAppMode(appMode);
    feedHub.setConfig(config);
    return () => {
      unsubStatus();
      unsubClock();
    };
  }, []);

  // Keep displayed historical date/time inputs aligned to the same UTC instant across TZ changes
  useEffect(() => {
    if (histStartEpochRef.current === null) return;
    const zoned = epochMsToZonedDateTime(histStartEpochRef.current, timeZone);
    setHistDateInput(zoned.date);
    setHistTimeInput(zoned.time);
  }, [timeZone]);

  // Default global historical start time to latest available trading date at 09:30:00 America/New_York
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
    setHistStartEpochMs(defaultEpoch);
    setHistTradingDate(historicalAvailability.maxDate);
    setHistDateError(null);
    feedHub.controlHistoricalGlobal({
      resetClock: true,
      startTimeMs: defaultEpoch,
      playing: false,
      speed: histSpeed,
    });
    setHistLoadSeq((n) => n + 1);
  }, [appMode, historicalAvailability, histDateInput, histSpeed]);

  const applyHistoricalStartTime = useCallback(
    (dateStr: string, timeStr: string, autoPlay = false) => {
      if (!dateStr || !timeStr) {
        setHistDateError('Invalid date/time');
        feedHub.controlHistoricalGlobal({ playing: false });
        return;
      }
      const startMs = zonedDateTimeToEpochMs(dateStr, timeStr, timeZone);
      if (startMs === null) {
        setHistDateError('Invalid date/time');
        feedHub.controlHistoricalGlobal({ playing: false });
        return;
      }
      histStartEpochRef.current = startMs;
      const tradingDate = tradingDateForEpochMs(startMs);
      setHistStartEpochMs(startMs);
      setHistTradingDate(tradingDate);

      if (
        historicalAvailability &&
        historicalAvailability.dates.length > 0 &&
        !historicalAvailability.dates.includes(tradingDate)
      ) {
        setHistDateError(
          `No data for ${tradingDate} (${historicalAvailability.minDate} – ${historicalAvailability.maxDate})`
        );
        feedHub.controlHistoricalGlobal({ playing: false, resetClock: true, startTimeMs: startMs });
        return;
      }

      setHistDateError(null);
      feedHub.controlHistoricalGlobal({
        resetClock: true,
        startTimeMs: startMs,
        playing: false,
        speed: histSpeed,
      });
      setHistLoadSeq((n) => n + 1);
      if (autoPlay) {
        window.setTimeout(() => {
          feedHub.controlHistoricalGlobal({ playing: true, speed: histSpeed });
        }, 200);
      }
    },
    [timeZone, historicalAvailability, histSpeed]
  );

  const handleHistDateChange = (nextDate: string) => {
    histInputDirtyRef.current = true;
    setHistDateInput(nextDate);
    feedHub.controlHistoricalGlobal({ playing: false });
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
          setHistDateError(
            `No data for ${td} (${historicalAvailability.minDate} – ${historicalAvailability.maxDate})`
          );
          return;
        }
      }
    }
    setHistDateError(null);
  };

  const handleHistTimeChange = (nextTime: string) => {
    histInputDirtyRef.current = true;
    setHistTimeInput(nextTime);
    feedHub.controlHistoricalGlobal({ playing: false });
    setHistDateError(null);
  };

  const handleHistLoadSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    histInputDirtyRef.current = false;
    applyHistoricalStartTime(histDateInput, histTimeInput, false);
  };

  const handleHistSpeedChange = (nextSpeed: PlaybackSpeed) => {
    setHistSpeed(nextSpeed);
    feedHub.controlHistoricalGlobal({ speed: nextSpeed });
  };

  const handleLadderHistStatusChange = useCallback(
    (ladderId: string, status: 'loading' | 'valid' | 'no-data') => {
      setLadderHistStatus((prev) =>
        prev[ladderId] === status ? prev : { ...prev, [ladderId]: status }
      );
    },
    []
  );

  const handleSelectMode = useCallback(
    (nextMode: AppMode) => {
      if (nextMode === appMode) return;
      if (pauseReasonRef.current !== null) {
        resumeFeed();
      }
      setShowConnModal(false);
      setLadderHistStatus({});
      setAppMode(nextMode);
    },
    [appMode, resumeFeed]
  );

  const applyConfig = useCallback(
    (next: FeedConnectionConfig) => {
      const normalized: FeedConnectionConfig = { ...next, route: 'relay', apiKey: '' };
      if (pauseReasonRef.current !== null) {
        resumeFeed();
      }
      setConfig(normalized);
      feedHub.setConfig(normalized);
    },
    [resumeFeed]
  );

  const addLadderForSymbol = useCallback(
    (rawSymbol: string, explicitClass?: AssetClass) => {
      const cleaned = rawSymbol.trim().toUpperCase();
      if (!cleaned) return;
      const spec = inferInstrumentSpec(cleaned, explicitClass);
      const id = `ladder-${nextIdRef.current++}`;
      setLadders((prev) => [...prev, { id, spec }]);
      setFocusedId(id);
    },
    []
  );

  const handleAddSymbolSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!newSymbol.trim()) {
      // Quick-add next unused catalog symbol if input is empty
      const used = new Set(ladders.map((l) => l.spec.symbol));
      const pool =
        config.mode === 'massive-realtime' || config.mode === 'massive-delayed'
          ? INSTRUMENT_CATALOG.filter((c) => c.assetClass === 'stocks')
          : INSTRUMENT_CATALOG;
      const candidate = pool.find((c) => !used.has(c.symbol)) ?? pool[0];
      addLadderForSymbol(candidate.symbol, candidate.assetClass);
      return;
    }
    addLadderForSymbol(newSymbol, newAssetClass);
    setNewSymbol('');
  };

  const removeLadder = (id: string) => {
    setLadders((prev) => {
      const next = prev.filter((l) => l.id !== id);
      if (focusedId === id) {
        setFocusedId(next[0]?.id ?? '');
      }
      return next;
    });
    setLadderHistStatus((prev) => {
      if (!(id in prev)) return prev;
      const copy = { ...prev };
      delete copy[id];
      return copy;
    });
  };

  const updateLadderSpec = (id: string, spec: InstrumentSpec) => {
    setLadders((prev) => prev.map((l) => (l.id === id ? { ...l, spec } : l)));
  };

  const moveLadderByOffset = (id: string, delta: -1 | 1) => {
    setLadders((prev) => {
      const idx = prev.findIndex((l) => l.id === id);
      if (idx === -1) return prev;
      const target = idx + delta;
      if (target < 0 || target >= prev.length) return prev;
      const next = [...prev];
      const [item] = next.splice(idx, 1);
      next.splice(target, 0, item);
      return next;
    });
  };

  const reorderLadder = (sourceId: string, targetId: string, edge: 'before' | 'after') => {
    if (sourceId === targetId) return;
    setLadders((prev) => {
      const fromIdx = prev.findIndex((l) => l.id === sourceId);
      const toIdx = prev.findIndex((l) => l.id === targetId);
      if (fromIdx === -1 || toIdx === -1) return prev;
      const next = [...prev];
      const [moved] = next.splice(fromIdx, 1);
      let insertIdx = next.findIndex((l) => l.id === targetId);
      if (edge === 'after') insertIdx += 1;
      next.splice(insertIdx, 0, moved);
      return next;
    });
  };

  const supportedAssetOptions = getSupportedAssetClassOptions(appMode, config.mode);

  useEffect(() => {
    if (!supportedAssetOptions.some((o) => o.value === newAssetClass)) {
      setNewAssetClass(supportedAssetOptions[0]?.value ?? 'stocks');
    }
  }, [newAssetClass, supportedAssetOptions]);

  const histStatuses = ladders.map((l) => ladderHistStatus[l.id]);
  const histAnyLoading = histStatuses.some((s) => s === 'loading');
  const histValidCount = histStatuses.filter((s) => s === 'valid').length;
  const histCanPlay =
    appMode === 'historical' &&
    !histDateError &&
    !historicalAvailError &&
    !histAnyLoading &&
    histValidCount > 0;
  const histReplayClockMs =
    histClockState.currentTimeMs > 0
      ? histClockState.currentTimeMs
      : histStartEpochMs ?? 0;
  const histReplayTzAbbr =
    histReplayClockMs > 0 ? getTimeZoneAbbrAt(histReplayClockMs, timeZone) : '';
  const histReplayClockLabel =
    histReplayClockMs > 0
      ? histReplayTzAbbr
        ? `${formatShortTimeInZone(histReplayClockMs, timeZone)} ${histReplayTzAbbr}`
        : formatShortTimeInZone(histReplayClockMs, timeZone)
      : '—';

  const handleHistPlayToggle = () => {
    if (!histCanPlay) return;
    if (histClockState.eof) {
      applyHistoricalStartTime(histDateInput, histTimeInput, true);
      return;
    }
    feedHub.controlHistoricalGlobal({
      playing: !histClockState.playing,
      speed: histSpeed,
    });
  };

  return (
    <div className="app-shell">
      <header className={`top-bar ${appMode === 'historical' ? 'top-bar-historical' : ''}`}>
        <div className="brand-group">
          <div className="brand-title-row">
            <div className="brand-mark">
              <span>PRICE LADDER VIEWER</span>
            </div>
            <div className="mode-picker" role="group" aria-label="Viewer mode">
              <button
                type="button"
                className={`mode-picker-btn ${appMode === 'live' ? 'active' : ''}`}
                aria-pressed={appMode === 'live'}
                onClick={() => handleSelectMode('live')}
              >
                Live
              </button>
              <button
                type="button"
                className={`mode-picker-btn ${appMode === 'historical' ? 'active' : ''}`}
                aria-pressed={appMode === 'historical'}
                onClick={() => handleSelectMode('historical')}
              >
                Historical
              </button>
            </div>
          </div>

          <div className="top-clock-wrap">
            {appMode === 'live' ? (
              <TopBarClock timeZone={timeZone} onChangeTimeZone={setTimeZone} />
            ) : (
              <span
                className="top-clock top-hist-clock"
                title={`Historical replay time (${timeZone})`}
                aria-label="Historical replay time"
              >
                {histReplayClockLabel}
              </span>
            )}
          </div>

          {appMode === 'historical' && (
            <div
              className={`top-historical-controls ${
                histDateError || historicalAvailError ? 'top-historical-controls-invalid' : ''
              }`}
              role="group"
              aria-label="Historical playback controls"
              title={histDateError || historicalAvailError || undefined}
            >
              <form className="top-hist-time-form" onSubmit={handleHistLoadSubmit}>
                <input
                  type="date"
                  className="historical-date-input"
                  aria-label="Historical start date"
                  value={histDateInput}
                  min={historicalAvailability?.minDate ?? undefined}
                  max={historicalAvailability?.maxDate ?? undefined}
                  onChange={(e) => handleHistDateChange(e.target.value)}
                />
                <div className="historical-time-picker">
                  <input
                    type="time"
                    step="1"
                    className="historical-time-input"
                    aria-label="Historical start time"
                    value={histTimeInput}
                    onChange={(e) => handleHistTimeChange(e.target.value)}
                  />
                  <TimeZonePickerButton
                    timeZone={timeZone}
                    onChangeTimeZone={setTimeZone}
                    referenceEpochMs={histStartEpochMs ?? histStartEpochRef.current ?? undefined}
                  />
                </div>
                <button
                  type="submit"
                  className="btn btn-xs btn-primary historical-load-btn"
                  disabled={histAnyLoading}
                >
                  {histAnyLoading ? '…' : 'Load'}
                </button>
              </form>

              <span className="top-hist-divider" aria-hidden="true" />

              <div className="top-hist-transport">
                <button
                  type="button"
                  className={`btn btn-xs historical-play-btn ${
                    histClockState.playing ? 'btn-toggle-on' : ''
                  }`}
                  onClick={handleHistPlayToggle}
                  disabled={!histCanPlay}
                  aria-label={
                    histClockState.playing
                      ? 'Pause replay'
                      : histClockState.eof
                      ? 'Replay from start'
                      : 'Play replay'
                  }
                >
                  {histClockState.playing
                    ? '❚❚ Pause'
                    : histClockState.eof
                    ? '↻ Replay'
                    : '▶ Play'}
                </button>

                <select
                  className="historical-speed-select"
                  aria-label="Playback speed"
                  title="Playback speed"
                  value={histSpeed}
                  onChange={(e) => {
                    const next = Number(e.target.value) as PlaybackSpeed;
                    if (PLAYBACK_SPEEDS.includes(next)) {
                      handleHistSpeedChange(next);
                    }
                  }}
                >
                  {PLAYBACK_SPEEDS.map((spd) => (
                    <option key={spd} value={spd}>
                      {formatSpeedLabel(spd)}
                    </option>
                  ))}
                </select>
              </div>
            </div>
          )}
        </div>

        <div className="toolbar-right">
          <form className="add-symbol-form" onSubmit={handleAddSymbolSubmit}>
            <input
              type="text"
              className="add-symbol-input"
              placeholder="Symbol…"
              value={newSymbol}
              onChange={(e) => setNewSymbol(e.target.value)}
              aria-label="Add new symbol ladder"
            />
            <select
              className="add-symbol-select"
              value={newAssetClass}
              onChange={(e) => setNewAssetClass(e.target.value as AssetClass)}
              aria-label="New ladder asset class"
            >
              {supportedAssetOptions.map((opt) => (
                <option key={opt.value} value={opt.value} title={opt.label}>
                  {opt.shortLabel}
                </option>
              ))}
            </select>
            <button
              type="submit"
              className="btn btn-xs btn-primary add-symbol-btn"
              title="Add price ladder"
            >
              Add
            </button>
          </form>

          {appMode === 'live' && pauseReason !== null && (
            <button
              type="button"
              className="btn btn-xs btn-paused-pill"
              onClick={resumeFeed}
              title="Feed paused to allow Cloud Run scale-to-zero; click or interact to resume"
            >
              PAUSED · Resume
            </button>
          )}

          {appMode === 'live' && (
            <button
              type="button"
              className="btn btn-data-sources"
              onClick={() => setShowConnModal(true)}
            >
              Data Sources
            </button>
          )}

          <button
            type="button"
            className="btn btn-help"
            onClick={() => setShowHelpModal(true)}
            title="Price ladder column definitions & shortcuts"
            aria-label="Help: column definitions"
          >
            ?
          </button>
        </div>
      </header>

      {(() => {
        let draft: Omit<ConnectionAlert, 'occurredAt'> | null = null;
        if (appMode === 'historical') {
          if (historicalAvailError) {
            draft = classifyConnectionError({
              source: 'GCP',
              message: historicalAvailError,
              fallbackMessage: 'Unable to reach GCP storage — historical availability unavailable',
            });
          }
        } else if (pauseReason === null) {
          const errClass = ladders
            .map((slot) => statusMap[slot.spec.assetClass])
            .find((st) => st?.state === 'error');
          const firstBootstrapErr = Object.values(bootstrapErrors)[0];
          if (errClass) {
            draft = classifyConnectionError({
              source: 'MASSIVE',
              message: errClass.message,
              fallbackMessage: 'Unable to connect to Massive live feed',
            });
          } else if (firstBootstrapErr) {
            draft = classifyConnectionError({
              source: 'MASSIVE',
              message: firstBootstrapErr,
              fallbackMessage: 'Unable to load Massive snapshot data',
            });
          } else if (disconnectAlertActive) {
            draft = {
              source: 'MASSIVE',
              severity: 'error',
              message: 'Live feed disconnected — reconnecting automatically',
            };
          }
        }

        const alertKey = draft ? `${appMode}:${draft.source}:${draft.message}` : null;
        let occurredAt = Date.now();
        if (alertKey) {
          if (lastAlertTsRef.current?.key === alertKey) {
            occurredAt = lastAlertTsRef.current.ts;
          } else {
            lastAlertTsRef.current = { key: alertKey, ts: occurredAt };
          }
        } else {
          lastAlertTsRef.current = null;
        }
        const candidate: ConnectionAlert | null = draft ? { ...draft, occurredAt } : null;
        const visibleAlert = candidate && alertKey !== dismissedAlertKey ? candidate : null;
        const handleRetry = () => {
          setDismissedAlertKey(null);
          setAlertRetrying(true);
          if (appMode === 'historical') {
            setHistoricalAvailError(null);
            setHistAvailRetryNonce((n) => n + 1);
          } else {
            setBootstrapErrors({});
            setLiveBootstrapRetryNonce((n) => n + 1);
            resumeFeed();
            feedHub.setConfig(config);
          }
          window.setTimeout(() => setAlertRetrying(false), 900);
        };

        return (
          <ConnectionAlertStrip
            alert={visibleAlert}
            timeZone={timeZone}
            retrying={alertRetrying}
            onRetry={handleRetry}
            onDismiss={() => {
              if (alertKey) setDismissedAlertKey(alertKey);
            }}
          />
        );
      })()}

      {ladders.length > 0 && (
        <nav className="mobile-ladder-tabs" aria-label="Open price ladders">
          {ladders.map((slot) => {
            const activeId = ladders.some((l) => l.id === focusedId) ? focusedId : ladders[0].id;
            return (
              <button
                key={slot.id}
                type="button"
                className={`mobile-tab-pill ${slot.id === activeId ? 'active' : ''}`}
                onClick={() => setFocusedId(slot.id)}
                title={slot.spec.symbol}
              >
                {slot.spec.symbol}
              </button>
            );
          })}
        </nav>
      )}

      <main className="workspace-grid">
        {ladders.length === 0 ? (
          <div className="empty-workspace">
            <h2>No Price Ladders Open</h2>
            <p>Enter any symbol in the top bar or launch one below to view side-by-side market activity.</p>
            <div className="empty-quick-grid">
              {(appMode === 'historical'
                ? QUICK_LAUNCH_SYMBOLS.filter((sym) => sym !== 'ESH7' && sym !== 'NQH7')
                : QUICK_LAUNCH_SYMBOLS
              ).map((sym) => (
                <button
                  key={sym}
                  type="button"
                  className="btn"
                  onClick={() => addLadderForSymbol(sym, undefined)}
                >
                  + {sym}
                </button>
              ))}
            </div>
          </div>
        ) : (
          ladders.map((slot, index) => {
            const activeId = ladders.some((l) => l.id === focusedId) ? focusedId : ladders[0].id;
            return (
            <PriceLadderPanel
              key={slot.id}
              ladderId={slot.id}
              spec={slot.spec}
              index={index}
              totalCount={ladders.length}
              focused={slot.id === activeId}
              mobileHidden={slot.id !== activeId}
              isDragging={draggedId === slot.id}
              dropEdge={dropTarget?.id === slot.id ? dropTarget.edge : null}
              appMode={appMode}
              feedMode={config.mode}
              historicalAvailability={historicalAvailability}
              historicalAvailError={historicalAvailError}
              historicalStartEpochMs={histStartEpochMs}
              historicalTradingDate={histTradingDate}
              historicalDateError={histDateError}
              historicalLoadSeq={histLoadSeq}
              onHistoricalStatusChange={handleLadderHistStatusChange}
              timeZone={timeZone}
              resumeEpoch={resumeEpoch}
              liveBootstrapRetryNonce={liveBootstrapRetryNonce}
              connectionStatus={
                statusMap[slot.spec.assetClass] ?? {
                  state: 'connecting',
                  message: appMode === 'historical' ? 'Historical Replay' : 'Initializing stream…',
                }
              }
              onBootstrapError={handleBootstrapError}
              onFocus={() => setFocusedId(slot.id)}
              onChangeSpec={(nextSpec) => updateLadderSpec(slot.id, nextSpec)}
              onRemove={() => removeLadder(slot.id)}
              onMoveLeft={() => moveLadderByOffset(slot.id, -1)}
              onMoveRight={() => moveLadderByOffset(slot.id, 1)}
              onDragStart={(e) => {
                setDraggedId(slot.id);
                e.dataTransfer.effectAllowed = 'move';
                e.dataTransfer.setData('text/plain', slot.id);
              }}
              onDragOver={(e) => {
                if (!draggedId || draggedId === slot.id) return;
                e.preventDefault();
                e.dataTransfer.dropEffect = 'move';
                const rect = e.currentTarget.getBoundingClientRect();
                const edge = e.clientX < rect.left + rect.width / 2 ? 'before' : 'after';
                setDropTarget((prev) =>
                  prev?.id === slot.id && prev.edge === edge ? prev : { id: slot.id, edge }
                );
              }}
              onDragLeave={() => {
                setDropTarget((prev) => (prev?.id === slot.id ? null : prev));
              }}
              onDrop={(e) => {
                e.preventDefault();
                const sourceId = draggedId || e.dataTransfer.getData('text/plain');
                const edge = dropTarget?.id === slot.id ? dropTarget.edge : 'after';
                if (sourceId && sourceId !== slot.id) {
                  reorderLadder(sourceId, slot.id, edge);
                }
                setDraggedId(null);
                setDropTarget(null);
              }}
              onDragEnd={() => {
                setDraggedId(null);
                setDropTarget(null);
              }}
            />
            );
          })
        )}
      </main>

      {showHelpModal && <HelpModal onClose={() => setShowHelpModal(false)} />}

      {showConnModal && (
        <ConnectionModal
          config={config}
          serverHasKey={serverHasKey}
          onApply={applyConfig}
          onClose={() => setShowConnModal(false)}
        />
      )}
    </div>
  );
};
