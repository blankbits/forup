import type {
  AppMode,
  AssetClass,
  ConnectionState,
  FeedConnectionConfig,
  HistoricalPlaybackState,
  InstrumentSpec,
  PackedLadderFrame,
  PlaybackSpeed,
} from '../types/market';
import type {
  BootstrapPayload,
  HistoricalChunkMessage,
  WorkerInboundMessage,
  WorkerOutboundMessage,
} from '../workers/feedWorker';

type FrameListener = (frame: PackedLadderFrame) => void;
type StatusListener = (assetClass: AssetClass, state: ConnectionState, message: string) => void;
type HistoricalNeedChunkListener = (fromNs: string) => void;
type HistoricalStateListener = (state: HistoricalPlaybackState) => void;

/**
 * Main-thread bridge to the dedicated Market Data Web Worker.
 * Dispatches binary frames directly to canvas renderers without touching React state.
 */
class FeedHub {
  private worker: Worker | null = null;
  private frameListeners = new Map<string, FrameListener>();
  private statusListeners = new Set<StatusListener>();
  private statusByClass = new Map<AssetClass, { state: ConnectionState; message: string }>();
  private chunkListeners = new Map<string, HistoricalNeedChunkListener>();
  private histStateListeners = new Map<string, HistoricalStateListener>();

  private ensureWorker(): Worker {
    if (!this.worker) {
      this.worker = new Worker(new URL('../workers/feedWorker.ts', import.meta.url), {
        type: 'module',
      });
      this.worker.onmessage = (event: MessageEvent<WorkerOutboundMessage>) => {
        const msg = event.data;
        if (msg.type === 'frame') {
          const listener = this.frameListeners.get(msg.header.ladderId);
          if (listener) {
            listener({
              header: msg.header,
              rows: new Float64Array(msg.buffer),
              recentPrints: msg.recentPrints,
            });
          }
        } else if (msg.type === 'connection-status') {
          this.statusByClass.set(msg.assetClass, {
            state: msg.state,
            message: msg.message,
          });
          for (const cb of this.statusListeners) {
            cb(msg.assetClass, msg.state, msg.message);
          }
        } else if (msg.type === 'historical-need-chunk') {
          const cb = this.chunkListeners.get(msg.ladderId);
          if (cb) cb(msg.fromNs);
        } else if (msg.type === 'historical-state') {
          const cb = this.histStateListeners.get(msg.ladderId);
          if (cb) {
            cb({
              playing: msg.playing,
              speed: msg.speed,
              currentTimeMs: msg.currentTimeMs,
              eof: msg.eof,
            });
          }
        }
      };
    }
    return this.worker;
  }

  post(message: WorkerInboundMessage): void {
    this.ensureWorker().postMessage(message);
  }

  registerLadder(
    ladderId: string,
    spec: InstrumentSpec,
    centerTick: number,
    rowCount: number,
    groupMult: number,
    showGhostTrail: boolean,
    autoCenter: boolean,
    onFrame: FrameListener
  ): void {
    this.frameListeners.set(ladderId, onFrame);
    this.post({
      type: 'register-ladder',
      ladderId,
      spec,
      centerTick,
      rowCount,
      groupMult,
      showGhostTrail,
      autoCenter,
    });
  }

  unregisterLadder(ladderId: string): void {
    this.frameListeners.delete(ladderId);
    this.chunkListeners.delete(ladderId);
    this.histStateListeners.delete(ladderId);
    this.post({ type: 'unregister-ladder', ladderId });
  }

  updateViewport(
    ladderId: string,
    centerTick: number,
    rowCount: number,
    groupMult: number,
    showGhostTrail: boolean,
    autoCenter: boolean
  ): void {
    this.post({
      type: 'update-viewport',
      ladderId,
      centerTick,
      rowCount,
      groupMult,
      showGhostTrail,
      autoCenter,
    });
  }

  centerLadder(ladderId: string): void {
    this.post({ type: 'center-ladder', ladderId });
  }

  resetSession(ladderId: string): void {
    this.post({ type: 'reset-session', ladderId });
  }

  applyBootstrap(ladderId: string, payload: BootstrapPayload): void {
    this.post({ type: 'apply-bootstrap', ladderId, payload });
  }

  setConfig(config: FeedConnectionConfig): void {
    const origin = typeof window !== 'undefined' ? window.location.origin : '';
    this.post({ type: 'set-config', config, origin });
  }

  setAppMode(appMode: AppMode): void {
    this.post({ type: 'set-app-mode', appMode });
  }

  loadHistorical(
    ladderId: string,
    date: string,
    startTimeMs: number,
    maxTimestampMs: number,
    bootstrap: BootstrapPayload,
    chunk: HistoricalChunkMessage,
    speed: PlaybackSpeed,
    autoPlay = false
  ): void {
    this.post({
      type: 'historical-load',
      ladderId,
      date,
      startTimeMs,
      maxTimestampMs,
      bootstrap,
      chunk,
      speed,
      autoPlay,
    });
  }

  appendHistoricalChunk(ladderId: string, chunk: HistoricalChunkMessage): void {
    this.post({
      type: 'historical-append-chunk',
      ladderId,
      chunk,
    });
  }

  controlHistorical(
    ladderId: string,
    update: { playing?: boolean; speed?: PlaybackSpeed }
  ): void {
    this.post({
      type: 'historical-control',
      ladderId,
      ...update,
    });
  }

  clearHistorical(ladderId: string): void {
    this.post({ type: 'historical-clear', ladderId });
  }

  subscribeHistoricalNeedChunk(
    ladderId: string,
    listener: HistoricalNeedChunkListener
  ): () => void {
    this.chunkListeners.set(ladderId, listener);
    return () => {
      if (this.chunkListeners.get(ladderId) === listener) {
        this.chunkListeners.delete(ladderId);
      }
    };
  }

  subscribeHistoricalState(
    ladderId: string,
    listener: HistoricalStateListener
  ): () => void {
    this.histStateListeners.set(ladderId, listener);
    return () => {
      if (this.histStateListeners.get(ladderId) === listener) {
        this.histStateListeners.delete(ladderId);
      }
    };
  }

  setPaused(paused: boolean, reason?: string): void {
    this.post({ type: 'set-paused', paused, reason });
  }

  subscribeStatus(listener: StatusListener): () => void {
    this.statusListeners.add(listener);
    for (const [ac, st] of this.statusByClass.entries()) {
      listener(ac, st.state, st.message);
    }
    return () => {
      this.statusListeners.delete(listener);
    };
  }
}

export const feedHub = new FeedHub();
