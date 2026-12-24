import React, { useCallback, useEffect, useRef, useState } from 'react';
import { ConnectionModal } from './components/ConnectionModal';
import { HelpModal } from './components/HelpModal';
import { PriceLadderPanel } from './components/PriceLadderPanel';
import { TopBarClock } from './components/TopBarClock';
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
  ASSET_CLASS_OPTIONS,
  DEFAULT_TIME_ZONE,
  inferInstrumentSpec,
  INSTRUMENT_CATALOG,
  isValidTimeZone,
} from './engine/priceUtils';
import type {
  AppMode,
  AssetClass,
  ConnectionState,
  FeedConnectionConfig,
  HistoricalAvailability,
  InstrumentSpec,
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
    if (raw && isValidTimeZone(raw)) return raw;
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
  const [pauseReason, setPauseReason] = useState<FeedPauseReason | null>(null);
  const [resumeEpoch, setResumeEpoch] = useState(0);
  const [statusMap, setStatusMap] = useState<
    Partial<Record<AssetClass, { state: ConnectionState; message: string }>>
  >({});

  const lastInteractionRef = useRef(Date.now());
  const pauseReasonRef = useRef<FeedPauseReason | null>(null);
  const hiddenTimerRef = useRef<number | null>(null);
  pauseReasonRef.current = pauseReason;

  // Top-bar quick add symbol form
  const [newSymbol, setNewSymbol] = useState('');
  const [newAssetClass, setNewAssetClass] = useState<AssetClass | 'auto'>('auto');

  // Drag-and-drop reorder state
  const [draggedId, setDraggedId] = useState<string | null>(null);
  const [dropTarget, setDropTarget] = useState<{ id: string; edge: 'before' | 'after' } | null>(
    null
  );

  const [telemetry, setTelemetry] = useState({
    fps: 60,
    paintMs: 0.4,
    msgPerSec: 0,
    workerProcessUs: 0,
    wireLatencyMs: 0,
  });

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
      .then((res) => res.json())
      .then((data) => {
        if (cancelled) return;
        if (data?.ok && Array.isArray(data.dates)) {
          setHistoricalAvailability(data as HistoricalAvailability);
          setHistoricalAvailError(null);
        } else {
          setHistoricalAvailError(
            data?.message || 'Unable to load historical trading date availability.'
          );
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setHistoricalAvailError(`Historical availability unavailable: ${String(err)}`);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [appMode, historicalAvailability]);

  // Subscribe to worker connection statuses & push initial config
  useEffect(() => {
    const unsub = feedHub.subscribeStatus((assetClass, state, message) => {
      setStatusMap((prev) => ({ ...prev, [assetClass]: { state, message } }));
    });
    feedHub.setAppMode(appMode);
    feedHub.setConfig(config);
    return unsub;
  }, []);

  const handleSelectMode = useCallback(
    (nextMode: AppMode) => {
      if (nextMode === appMode) return;
      if (pauseReasonRef.current !== null) {
        resumeFeed();
      }
      setShowConnModal(false);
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
    (rawSymbol: string, explicitClass?: AssetClass | 'auto') => {
      const cleaned = rawSymbol.trim().toUpperCase();
      if (!cleaned) return;
      const spec = inferInstrumentSpec(
        cleaned,
        explicitClass && explicitClass !== 'auto' ? explicitClass : undefined
      );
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

  const handleTelemetrySample = useCallback(
    (sample: {
      fps: number;
      paintMs: number;
      msgPerSec: number;
      workerProcessUs: number;
      wireLatencyMs: number;
    }) => {
      setTelemetry(sample);
    },
    []
  );

  return (
    <div className="app-shell">
      <header className="top-bar">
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
            <TopBarClock timeZone={timeZone} onChangeTimeZone={setTimeZone} />
          </div>
        </div>

        <div className="toolbar-right">
          <form className="add-symbol-form" onSubmit={handleAddSymbolSubmit}>
            <input
              type="text"
              className="add-symbol-input"
              placeholder="Add symbol…"
              value={newSymbol}
              onChange={(e) => setNewSymbol(e.target.value)}
              aria-label="Add new symbol ladder"
            />
            <select
              className="add-symbol-select"
              value={newAssetClass}
              onChange={(e) => setNewAssetClass(e.target.value as AssetClass | 'auto')}
              aria-label="New ladder asset class"
            >
              <option value="auto">Auto</option>
              {ASSET_CLASS_OPTIONS.map((opt) => (
                <option key={opt.value} value={opt.value}>
                  {opt.shortLabel}
                </option>
              ))}
            </select>
            <button type="submit" className="btn btn-xs btn-primary">
              + Add Ladder
            </button>
            <span className="add-symbol-count" title="Active side-by-side ladders">
              {ladders.length}
            </span>
          </form>

          <div className="telemetry-strip" aria-label="Rendering telemetry">
            <div className="telemetry-item">
              <span className="telemetry-label">FPS</span>
              <span
                className={`telemetry-val telemetry-val-fps ${
                  telemetry.fps >= 55 ? 'good' : 'warn'
                }`}
              >
                {telemetry.fps}
              </span>
            </div>
            <div className="telemetry-item">
              <span className="telemetry-label">PAINT</span>
              <span
                className={`telemetry-val telemetry-val-paint ${
                  telemetry.paintMs < 2.5 ? 'good' : 'warn'
                }`}
              >
                {telemetry.paintMs.toFixed(2)}ms
              </span>
            </div>
            <div className="telemetry-item">
              <span className="telemetry-label">INGEST</span>
              <span className="telemetry-val telemetry-val-ingest">
                {telemetry.msgPerSec.toLocaleString()}/s
              </span>
            </div>
            <div className="telemetry-item">
              <span className="telemetry-label">PARSE</span>
              <span className="telemetry-val telemetry-val-parse">
                {Math.round(telemetry.workerProcessUs)}µs
              </span>
            </div>
          </div>

          {pauseReason !== null && (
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
              {QUICK_LAUNCH_SYMBOLS.map((sym) => (
                <button
                  key={sym}
                  type="button"
                  className="btn"
                  onClick={() => addLadderForSymbol(sym, 'auto')}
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
              timeZone={timeZone}
              resumeEpoch={resumeEpoch}
              connectionStatus={
                statusMap[slot.spec.assetClass] ?? {
                  state: 'connecting',
                  message: appMode === 'historical' ? 'Historical Replay' : 'Initializing stream…',
                }
              }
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
              onTelemetrySample={handleTelemetrySample}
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
