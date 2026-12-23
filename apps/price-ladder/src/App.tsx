import React, { useCallback, useEffect, useRef, useState } from 'react';
import { ConnectionModal } from './components/ConnectionModal';
import { PriceLadderPanel } from './components/PriceLadderPanel';
import { feedHub } from './engine/FeedHub';
import { inferInstrumentSpec, INSTRUMENT_CATALOG } from './engine/priceUtils';
import type {
  AssetClass,
  ConnectionState,
  FeedSourceMode,
  InstrumentSpec,
  MassiveConnectionConfig,
  SimSpeed,
} from './types/market';

interface LadderSlot {
  id: string;
  spec: InstrumentSpec;
}

const LAYOUT_STORAGE_KEY = 'massive-ladder-layout-v1';
const QUICK_LAUNCH_SYMBOLS = ['SPY', 'NVDA', 'AAPL', 'TSLA', 'QQQ', 'MSFT', 'ESH7', 'NQH7'];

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

const DEFAULT_SIM_LADDERS: LadderSlot[] = [
  { id: 'ladder-1', spec: INSTRUMENT_CATALOG[0] }, // ESH7 (Futures)
  { id: 'ladder-2', spec: INSTRUMENT_CATALOG[5] }, // NVDA (Equities)
];

const DEFAULT_LIVE_LADDERS: LadderSlot[] = [
  { id: 'ladder-1', spec: INSTRUMENT_CATALOG.find((c) => c.symbol === 'SPY') ?? INSTRUMENT_CATALOG[6] },
  { id: 'ladder-2', spec: INSTRUMENT_CATALOG.find((c) => c.symbol === 'NVDA') ?? INSTRUMENT_CATALOG[5] },
];

const INITIAL_CONFIG: MassiveConnectionConfig = {
  mode: 'sim-l2',
  route: 'relay',
  apiKey: '',
  customWsUrl: '',
  futuresExchange: '',
  simSpeed: 'active',
};

export const App: React.FC = () => {
  const savedInitialRef = useRef<LadderSlot[] | null>(loadSavedLayout());
  const [ladders, setLadders] = useState<LadderSlot[]>(
    savedInitialRef.current ?? DEFAULT_SIM_LADDERS
  );
  const [focusedId, setFocusedId] = useState<string>(
    (savedInitialRef.current ?? DEFAULT_SIM_LADDERS)[0]?.id ?? ''
  );
  const [config, setConfig] = useState<MassiveConnectionConfig>(INITIAL_CONFIG);
  const [showConnModal, setShowConnModal] = useState(false);
  const [serverHasKey, setServerHasKey] = useState(false);
  const [statusMap, setStatusMap] = useState<
    Partial<Record<AssetClass, { state: ConnectionState; message: string }>>
  >({});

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
    (savedInitialRef.current?.length ?? DEFAULT_SIM_LADDERS.length) + 1
  );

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

  // Check if server has MASSIVE_API_KEY configured; if so, default straight to live Massive relay
  useEffect(() => {
    fetch('/api/health')
      .then((res) => (res.ok ? res.json() : null))
      .then((data) => {
        if (data && data.serverKeyConfigured) {
          setServerHasKey(true);
          const liveConfig: MassiveConnectionConfig = {
            ...INITIAL_CONFIG,
            mode: 'massive-realtime',
            route: 'relay',
          };
          setConfig(liveConfig);
          feedHub.setConfig(liveConfig);
          if (!savedInitialRef.current) {
            setLadders(DEFAULT_LIVE_LADDERS);
            setFocusedId(DEFAULT_LIVE_LADDERS[0].id);
            nextIdRef.current = DEFAULT_LIVE_LADDERS.length + 1;
          }
        }
      })
      .catch(() => {
        // Standalone static preview without server stays on simulator
      });
  }, []);

  // Subscribe to worker connection statuses & push initial config
  useEffect(() => {
    const unsub = feedHub.subscribeStatus((assetClass, state, message) => {
      setStatusMap((prev) => ({ ...prev, [assetClass]: { state, message } }));
    });
    feedHub.setConfig(config);
    return unsub;
  }, []);

  const applyConfig = useCallback((next: MassiveConnectionConfig) => {
    setConfig(next);
    feedHub.setConfig(next);
  }, []);

  const setModeQuick = (mode: FeedSourceMode) => {
    if (mode === 'massive-realtime' || mode === 'massive-delayed') {
      if (!config.apiKey && !serverHasKey) {
        setConfig((prev) => ({ ...prev, mode }));
        setShowConnModal(true);
        return;
      }
    }
    applyConfig({ ...config, mode });
  };

  const setSimSpeed = (simSpeed: SimSpeed) => {
    applyConfig({ ...config, simSpeed });
  };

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

  const isSim = config.mode === 'sim-l2' || config.mode === 'sim-l1';

  return (
    <div className="app-shell">
      <header className="top-bar">
        <div className="brand-group">
          <div className="brand-mark">
            <span className="brand-icon">MD</span>
            <span>PRICE LADDER</span>
          </div>

          <div className="segmented" role="group" aria-label="Feed mode">
            <button
              type="button"
              className={config.mode === 'sim-l2' ? 'active' : ''}
              onClick={() => setModeQuick('sim-l2')}
              title="Simulated multi-level L2 book across Futures, Equities, Crypto, FX"
            >
              Sim L2
            </button>
            <button
              type="button"
              className={config.mode === 'sim-l1' ? 'active' : ''}
              onClick={() => setModeQuick('sim-l1')}
              title="Simulated Massive L1 NBBO + Trade Tape with Touched Trail"
            >
              Sim L1
            </button>
            <button
              type="button"
              className={config.mode === 'massive-delayed' ? 'active-live' : ''}
              onClick={() => setModeQuick('massive-delayed')}
              title="Connect to Massive Delayed WebSocket"
            >
              Massive Delayed
            </button>
            <button
              type="button"
              className={config.mode === 'massive-realtime' ? 'active-live' : ''}
              onClick={() => setModeQuick('massive-realtime')}
              title="Connect to Massive Real-Time WebSocket"
            >
              Massive Live
            </button>
          </div>

          {isSim && (
            <div className="segmented" role="group" aria-label="Simulator tick rate">
              <button
                type="button"
                className={config.simSpeed === 'normal' ? 'active' : ''}
                onClick={() => setSimSpeed('normal')}
              >
                Normal
              </button>
              <button
                type="button"
                className={config.simSpeed === 'active' ? 'active' : ''}
                onClick={() => setSimSpeed('active')}
              >
                Active
              </button>
              <button
                type="button"
                className={config.simSpeed === 'stress' ? 'active-stress' : ''}
                onClick={() => setSimSpeed('stress')}
                title="High-frequency stress burst (thousands of book updates/sec)"
              >
                Stress Burst
              </button>
            </div>
          )}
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
              <option value="stocks">Eq</option>
              <option value="futures">Fut</option>
              <option value="options">Opt</option>
              <option value="crypto">Cry</option>
              <option value="forex">FX</option>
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
              <span className={`telemetry-val ${telemetry.fps >= 55 ? 'good' : 'warn'}`}>
                {telemetry.fps}
              </span>
            </div>
            <div className="telemetry-item">
              <span className="telemetry-label">PAINT</span>
              <span className={`telemetry-val ${telemetry.paintMs < 2.5 ? 'good' : 'warn'}`}>
                {telemetry.paintMs.toFixed(2)}ms
              </span>
            </div>
            <div className="telemetry-item">
              <span className="telemetry-label">INGEST</span>
              <span className="telemetry-val">{telemetry.msgPerSec.toLocaleString()}/s</span>
            </div>
            <div className="telemetry-item">
              <span className="telemetry-label">PARSE</span>
              <span className="telemetry-val">{Math.round(telemetry.workerProcessUs)}µs</span>
            </div>
          </div>

          <button
            type="button"
            className="btn"
            onClick={() => setShowConnModal(true)}
          >
            API &amp; Feed
          </button>
        </div>
      </header>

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
          ladders.map((slot, index) => (
            <PriceLadderPanel
              key={slot.id}
              ladderId={slot.id}
              spec={slot.spec}
              index={index}
              totalCount={ladders.length}
              focused={slot.id === focusedId}
              isDragging={draggedId === slot.id}
              dropEdge={dropTarget?.id === slot.id ? dropTarget.edge : null}
              feedMode={config.mode}
              customApiKey={config.apiKey}
              connectionStatus={
                statusMap[slot.spec.assetClass] ?? {
                  state: 'connecting',
                  message: 'Initializing stream…',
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
          ))
        )}
      </main>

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
