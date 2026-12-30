import { computeReconnectDelayMs } from 'forup-node-lake/browser';
import { OrderBookEngine } from '../engine/OrderBookEngine';
import { parseConditionList } from '../engine/tradeConditions';
import {
  buildMassiveSubscribeParams,
  getMassiveWsUrl,
  parseMassivePayload,
} from '../engine/providers/massive';
import type {
  AppMode,
  AssetClass,
  ConnectionState,
  FeedConnectionConfig,
  HistoricalEvent,
  InstrumentSpec,
  NormalizedQuote,
  NormalizedTrade,
  PlaybackSpeed,
  VapTuple,
} from '../types/market';

export interface BootstrapPayload {
  sessionComplete?: boolean;
  vapComplete?: boolean;
  vapBackfilling?: boolean;
  sessionVap?: VapTuple[];
  lastTradeMs?: number;
  session?: {
    open?: number;
    high?: number;
    low?: number;
    volume?: number;
    vwap?: number;
  } | null;
  quote?: NormalizedQuote | null;
  trades?: NormalizedTrade[];
}

export interface HistoricalChunkMessage {
  nextFromNs: string | null;
  hasMore: boolean;
  events: HistoricalEvent[];
}

export type WorkerInboundMessage =
  | {
      type: 'register-ladder';
      ladderId: string;
      spec: InstrumentSpec;
      centerTick: number;
      rowCount: number;
      autoCenter: boolean;
    }
  | {
      type: 'unregister-ladder';
      ladderId: string;
    }
  | {
      type: 'update-viewport';
      ladderId: string;
      centerTick: number;
      rowCount: number;
      autoCenter: boolean;
    }
  | {
      type: 'center-ladder';
      ladderId: string;
    }
  | {
      type: 'apply-bootstrap';
      ladderId: string;
      payload: BootstrapPayload;
    }
  | {
      type: 'merge-session-vap';
      ladderId: string;
      entries: VapTuple[];
      complete: boolean;
    }
  | {
      type: 'set-vap-backfilling';
      ladderId: string;
      loading: boolean;
    }
  | {
      type: 'set-config';
      config: FeedConnectionConfig;
      origin: string;
    }
  | {
      type: 'historical-clear-prefetch';
      ladderId: string;
    }
  | {
      type: 'set-app-mode';
      appMode: AppMode;
    }
  | {
      type: 'historical-load';
      ladderId: string;
      date: string;
      startTimeMs: number;
      maxTimestampMs: number;
      bootstrap: BootstrapPayload;
      chunk: HistoricalChunkMessage;
    }
  | {
      type: 'historical-append-chunk';
      ladderId: string;
      chunk: HistoricalChunkMessage;
    }
  | {
      type: 'historical-control-global';
      playing?: boolean;
      speed?: PlaybackSpeed;
      startTimeMs?: number;
      resetClock?: boolean;
    }
  | {
      type: 'historical-clear';
      ladderId: string;
    }
  | {
      type: 'set-paused';
      paused: boolean;
      reason?: string;
    };

export type WorkerOutboundMessage =
  | {
      type: 'frame';
      header: ReturnType<OrderBookEngine['packFrame']>['header'];
      buffer: ArrayBuffer;
      recentPrints: ReturnType<OrderBookEngine['packFrame']>['recentPrints'];
    }
  | {
      type: 'connection-status';
      assetClass: AssetClass;
      state: ConnectionState;
      message: string;
    }
  | {
      type: 'historical-need-chunk';
      ladderId: string;
      fromNs: string;
    }
  | {
      type: 'historical-clock';
      playing: boolean;
      speed: PlaybackSpeed;
      currentTimeMs: number;
      eof: boolean;
    };

interface LadderHistoricalQueue {
  date: string;
  startTimeMs: number;
  maxTimestampMs: number;
  queue: HistoricalEvent[];
  cursor: number;
  nextFromNs: string | null;
  hasMore: boolean;
  prefetchRequestedFromNs: string | null;
}

interface GlobalHistoricalClock {
  playing: boolean;
  speed: PlaybackSpeed;
  startTimeMs: number;
  currentTimeMs: number;
  eof: boolean;
  lastTickPerfMs: number;
  lastStateEmitPerfMs: number;
}

interface LadderViewport {
  ladderId: string;
  spec: InstrumentSpec;
  engine: OrderBookEngine;
  centerTick: number;
  rowCount: number;
  autoCenter: boolean;
  dirty: boolean;
  initializedCenter: boolean;
  historical: LadderHistoricalQueue | null;
  liveBootstrapDone: boolean;
  lastBootstrapTradeMs: number;
  lastQuoteTimestampMs: number;
  preBootstrapTrades: NormalizedTrade[];
}

interface ClusterSocket {
  assetClass: AssetClass;
  ws: WebSocket | null;
  state: ConnectionState;
  authenticated: boolean;
  authFailed: boolean;
  subscribedSymbols: Set<string>;
  reconnectTimer: number | null;
  reconnectAttempt: number;
}

const ladders = new Map<string, LadderViewport>();
const sockets = new Map<AssetClass, ClusterSocket>();

let appMode: AppMode = 'live';
let currentConfig: FeedConnectionConfig = {
  mode: 'massive-realtime',
  route: 'relay',
  apiKey: '',
  customWsUrl: '',
  futuresExchange: '',
};
let appOrigin = '';
let isPaused = false;
let pauseReason = '';

const globalHistorical: GlobalHistoricalClock = {
  playing: false,
  speed: 1,
  startTimeMs: 0,
  currentTimeMs: 0,
  eof: false,
  lastTickPerfMs: 0,
  lastStateEmitPerfMs: 0,
};

// Telemetry ring
let msgCountWindow = 0;
let lastRateResetMs = performance.now();
let currentMsgPerSec = 0;
let ewmaProcessUs = 12;

let flushTimer: number | null = null;

function postStatus(assetClass: AssetClass, state: ConnectionState, message: string): void {
  const payload: WorkerOutboundMessage = {
    type: 'connection-status',
    assetClass,
    state,
    message,
  };
  self.postMessage(payload);
}

function postHistoricalClock(): void {
  const payload: WorkerOutboundMessage = {
    type: 'historical-clock',
    playing: globalHistorical.playing,
    speed: globalHistorical.speed,
    currentTimeMs: globalHistorical.currentTimeMs,
    eof: globalHistorical.eof,
  };
  self.postMessage(payload);
}

function resetGlobalHistoricalClock(): void {
  globalHistorical.playing = false;
  globalHistorical.startTimeMs = 0;
  globalHistorical.currentTimeMs = 0;
  globalHistorical.eof = false;
  globalHistorical.lastTickPerfMs = performance.now();
  globalHistorical.lastStateEmitPerfMs = performance.now();
  postHistoricalClock();
}

function maybeAutoCenter(vp: LadderViewport): void {
  const mid = vp.engine.getMidTick();
  if (!vp.initializedCenter && (vp.engine.bestBidTick >= 0 || vp.engine.lastTick >= 0)) {
    vp.centerTick = mid;
    vp.initializedCenter = true;
    return;
  }
  if (!vp.autoCenter) return;
  const maxDriftTicks = Math.max(3, Math.floor(vp.rowCount * 0.28));
  if (Math.abs(mid - vp.centerTick) > maxDriftTicks) {
    vp.centerTick = mid;
  }
}

function closeAllSockets(): void {
  for (const sock of sockets.values()) {
    if (sock.reconnectTimer !== null) {
      self.clearTimeout(sock.reconnectTimer);
      sock.reconnectTimer = null;
    }
    if (sock.ws) {
      sock.ws.onopen = null;
      sock.ws.onmessage = null;
      sock.ws.onerror = null;
      sock.ws.onclose = null;
      try {
        sock.ws.close();
      } catch {
        // ignore close error
      }
      sock.ws = null;
    }
    sock.authenticated = false;
    sock.subscribedSymbols.clear();
  }
  sockets.clear();
}

function getActiveSymbolsForClass(assetClass: AssetClass): string[] {
  const set = new Set<string>();
  for (const vp of ladders.values()) {
    if (vp.spec.assetClass === assetClass) {
      set.add(vp.spec.symbol.toUpperCase());
    }
  }
  return Array.from(set);
}

function syncClusterSubscriptions(assetClass: AssetClass): void {
  if (appMode !== 'live' || isPaused) return;

  const symbols = getActiveSymbolsForClass(assetClass);
  const existing = sockets.get(assetClass);

  if (symbols.length === 0) {
    if (existing) {
      if (existing.reconnectTimer !== null) self.clearTimeout(existing.reconnectTimer);
      if (existing.ws) {
        existing.ws.onopen = null;
        existing.ws.onmessage = null;
        existing.ws.onerror = null;
        existing.ws.onclose = null;
        existing.ws.close();
      }
      sockets.delete(assetClass);
    }
    return;
  }

  if (!existing) {
    openClusterSocket(assetClass);
    return;
  }

  if (existing.ws && existing.ws.readyState === WebSocket.OPEN && existing.authenticated) {
    const toSub = symbols.filter((s) => !existing.subscribedSymbols.has(s));
    const toUnsub = Array.from(existing.subscribedSymbols).filter((s) => !symbols.includes(s));

    if (toUnsub.length > 0) {
      const params = buildMassiveSubscribeParams(assetClass, toUnsub);
      existing.ws.send(JSON.stringify({ action: 'unsubscribe', params }));
      for (const s of toUnsub) existing.subscribedSymbols.delete(s);
    }
    if (toSub.length > 0) {
      const params = buildMassiveSubscribeParams(assetClass, toSub);
      existing.ws.send(JSON.stringify({ action: 'subscribe', params }));
      for (const s of toSub) existing.subscribedSymbols.add(s);
    }
  }
}

function openClusterSocket(assetClass: AssetClass, attempt = 0): void {
  if (appMode !== 'live' || isPaused) return;
  const sock: ClusterSocket = {
    assetClass,
    ws: null,
    state: 'connecting',
    authenticated: false,
    authFailed: false,
    subscribedSymbols: new Set(),
    reconnectTimer: null,
    reconnectAttempt: attempt,
  };
  sockets.set(assetClass, sock);

  let targetUrl: string;
  const useRelay = currentConfig.route === 'relay' && currentConfig.mode !== 'custom-ws' && appOrigin;
  if (useRelay) {
    const wsProto = appOrigin.startsWith('https') ? 'wss' : 'ws';
    const host = appOrigin.replace(/^https?:\/\//, '');
    const feed = currentConfig.mode === 'massive-delayed' ? 'delayed' : 'realtime';
    const params = new URLSearchParams({
      provider: 'massive',
      assetClass,
      feed,
      exchange: currentConfig.futuresExchange,
    });
    targetUrl = `${wsProto}://${host}/ws/feed?${params.toString()}`;
  } else {
    targetUrl = getMassiveWsUrl(
      assetClass,
      currentConfig.mode,
      currentConfig.customWsUrl,
      currentConfig.futuresExchange
    );
  }

  postStatus(assetClass, 'connecting', `Connecting to ${useRelay ? 'server relay' : targetUrl}...`);

  let ws: WebSocket;
  try {
    ws = new WebSocket(targetUrl);
  } catch (err) {
    sockets.delete(assetClass);
    sock.state = 'error';
    postStatus(assetClass, 'error', `WebSocket error: ${String(err)}`);
    return;
  }

  sock.ws = ws;

  ws.onopen = () => {
    if (sockets.get(assetClass) !== sock) return;
    sock.state = 'authenticating';
    if (currentConfig.mode === 'custom-ws' && !currentConfig.apiKey.trim()) {
      sock.reconnectAttempt = 0;
      sock.authenticated = true;
      sock.state = 'connected';
      postStatus(assetClass, 'connected', 'Connected to custom WebSocket');
      syncClusterSubscriptions(assetClass);
      return;
    }
    postStatus(assetClass, 'authenticating', 'Socket open, authenticating feed...');
    ws.send(JSON.stringify({ action: 'auth', params: currentConfig.apiKey.trim() }));
  };

  ws.onmessage = (event) => {
    if (sockets.get(assetClass) !== sock || appMode !== 'live') return;
    const t0 = performance.now();
    const receivedAtMs = Date.now();
    const raw = typeof event.data === 'string' ? event.data : '';
    if (!raw) return;

    const events = parseMassivePayload(raw, receivedAtMs, assetClass);
    msgCountWindow += events.length;

    for (let i = 0; i < events.length; i++) {
      const ev = events[i];
      if (ev.kind === 'status') {
        if (ev.status === 'connected') {
          // Auth frame is already sent once on ws.onopen.
        } else if (ev.status === 'auth_success') {
          sock.reconnectAttempt = 0;
          sock.authenticated = true;
          sock.state = 'connected';
          postStatus(assetClass, 'connected', `Authenticated (${assetClass.toUpperCase()})`);
          syncClusterSubscriptions(assetClass);
        } else if (ev.status === 'auth_failed') {
          sock.authFailed = true;
          sock.state = 'error';
          postStatus(assetClass, 'error', ev.message || 'Feed authentication failed');
          try {
            ws.close();
          } catch {
            // ignore close error
          }
          break;
        } else if (ev.status === 'error') {
          sock.state = 'error';
          postStatus(assetClass, 'error', ev.message || 'Feed error');
        }
        continue;
      }

      for (const vp of ladders.values()) {
        if (vp.spec.assetClass !== assetClass) continue;
        if (vp.spec.symbol.toUpperCase() !== ev.symbol) continue;
        if (ev.kind === 'quote') {
          if (vp.lastQuoteTimestampMs > 0 && ev.timestampMs < vp.lastQuoteTimestampMs) {
            continue;
          }
          if (ev.timestampMs > vp.lastQuoteTimestampMs) {
            vp.lastQuoteTimestampMs = ev.timestampMs;
          }
          vp.engine.applyQuote(ev);
        } else if (ev.kind === 'trade') {
          if (!vp.liveBootstrapDone) {
            vp.preBootstrapTrades.push(ev);
            if (vp.preBootstrapTrades.length > 500) {
              vp.preBootstrapTrades.shift();
            }
            continue;
          }
          vp.engine.applyTrade(ev);
        } else if (ev.kind === 'depth') {
          vp.engine.applyDepth(ev);
        }
        maybeAutoCenter(vp);
        vp.dirty = true;
      }
    }

    const dtUs = (performance.now() - t0) * 1000;
    ewmaProcessUs = ewmaProcessUs * 0.9 + dtUs * 0.1;
  };

  ws.onerror = () => {
    if (sockets.get(assetClass) !== sock) return;
    sock.state = 'error';
    postStatus(assetClass, 'error', `Connection error on ${assetClass} feed`);
  };

  ws.onclose = (ev) => {
    sock.ws = null;
    sock.authenticated = false;
    sock.subscribedSymbols.clear();
    if (sockets.get(assetClass) !== sock || appMode !== 'live' || isPaused || sock.authFailed) {
      return;
    }
    sock.state = 'disconnected';
    postStatus(
      assetClass,
      'disconnected',
      ev.reason || `Disconnected (code ${ev.code}) — reconnecting...`
    );
    const delay = computeReconnectDelayMs(sock.reconnectAttempt++);
    sock.reconnectTimer = self.setTimeout(() => {
      if (
        !isPaused &&
        appMode === 'live' &&
        sockets.get(assetClass) === sock &&
        getActiveSymbolsForClass(assetClass).length > 0
      ) {
        openClusterSocket(assetClass, sock.reconnectAttempt);
      }
    }, delay);
  };
}

function getActiveAssetClasses(): Set<AssetClass> {
  return new Set(Array.from(ladders.values()).map((v) => v.spec.assetClass));
}

function restartFeeds(): void {
  closeAllSockets();

  if (appMode === 'historical') {
    for (const vp of ladders.values()) {
      vp.engine.resetAll();
      vp.historical = null;
      vp.liveBootstrapDone = false;
      vp.lastBootstrapTradeMs = 0;
      vp.lastQuoteTimestampMs = 0;
      vp.preBootstrapTrades = [];
      vp.initializedCenter = false;
      vp.dirty = true;
    }
    resetGlobalHistoricalClock();
    for (const ac of getActiveAssetClasses()) {
      postStatus(
        ac,
        isPaused ? 'disconnected' : 'connected',
        isPaused ? pauseReason || 'Paused (idle) — interact to resume' : 'Historical Replay'
      );
    }
    return;
  }

  // Live WebSocket feeds
  resetGlobalHistoricalClock();
  for (const vp of ladders.values()) {
    vp.historical = null;
    vp.liveBootstrapDone = currentConfig.mode === 'custom-ws';
    vp.lastBootstrapTradeMs = 0;
    vp.lastQuoteTimestampMs = 0;
    vp.preBootstrapTrades = [];
    vp.engine.resetAll();
    vp.initializedCenter = false;
    vp.dirty = true;
  }
  if (isPaused) {
    for (const ac of getActiveAssetClasses()) {
      postStatus(ac, 'disconnected', pauseReason || 'Paused (idle) — interact to resume');
    }
    return;
  }
  for (const ac of getActiveAssetClasses()) {
    syncClusterSubscriptions(ac);
  }
}

function syncFlushTimer(): void {
  const shouldRun = !isPaused && ladders.size > 0;
  if (shouldRun && flushTimer === null) {
    flushTimer = self.setInterval(flushDirtyFrames, 8);
  } else if (!shouldRun && flushTimer !== null) {
    self.clearInterval(flushTimer);
    flushTimer = null;
  }
}

function setPaused(paused: boolean, reason?: string): void {
  if (paused) {
    isPaused = true;
    pauseReason = reason || 'Paused (idle) — interact to resume';
    syncFlushTimer();
    closeAllSockets();
    if (globalHistorical.playing) {
      globalHistorical.playing = false;
      postHistoricalClock();
    }
    for (const ac of getActiveAssetClasses()) {
      postStatus(ac, 'disconnected', pauseReason);
    }
    return;
  }

  if (!isPaused) return;
  isPaused = false;
  pauseReason = '';
  syncFlushTimer();

  if (appMode === 'live') {
    for (const vp of ladders.values()) {
      vp.engine.resetBook();
      vp.lastQuoteTimestampMs = 0;
      vp.liveBootstrapDone = currentConfig.mode === 'custom-ws';
      vp.lastBootstrapTradeMs = 0;
      vp.preBootstrapTrades = [];
    }
    for (const ac of getActiveAssetClasses()) {
      syncClusterSubscriptions(ac);
    }
  } else {
    globalHistorical.lastTickPerfMs = performance.now();
    for (const ac of getActiveAssetClasses()) {
      postStatus(ac, 'connected', 'Historical Replay');
    }
  }
}

function applyHistoricalEvent(vp: LadderViewport, ev: HistoricalEvent, nowMs: number): void {
  if (ev.k === 'q') {
    vp.engine.applyQuote({
      kind: 'quote',
      symbol: vp.spec.symbol,
      bidPrice: ev.bp > 0 ? ev.bp : null,
      bidSize: ev.bs,
      askPrice: ev.ap > 0 ? ev.ap : null,
      askSize: ev.as,
      bidExchange: ev.bx,
      askExchange: ev.ax,
      timestampMs: ev.t,
      exchangeTimestampMs: ev.t,
      receivedAtMs: nowMs,
    });
  } else {
    const conditions = parseConditionList(ev.c);
    vp.engine.applyTrade({
      kind: 'trade',
      symbol: vp.spec.symbol,
      price: ev.p,
      size: ev.s,
      exchange: ev.x,
      sideHint: 0,
      ...(conditions ? { conditions } : {}),
      timestampMs: ev.t,
      exchangeTimestampMs: ev.t,
      receivedAtMs: nowMs,
    });
  }
}

function stepHistoricalLadders(perfNow: number, nowMs: number): void {
  if (appMode !== 'historical' || isPaused || !globalHistorical.playing || globalHistorical.eof) {
    return;
  }

  const dtWallMs = Math.max(0, Math.min(100, perfNow - globalHistorical.lastTickPerfMs));
  globalHistorical.lastTickPerfMs = perfNow;
  globalHistorical.currentTimeMs += dtWallMs * globalHistorical.speed;

  let loadedCount = 0;
  let finishedCount = 0;
  let maxLoadedTs = globalHistorical.currentTimeMs;

  for (const vp of ladders.values()) {
    const h = vp.historical;
    if (!h) continue;
    loadedCount++;
    if (h.maxTimestampMs > maxLoadedTs) maxLoadedTs = h.maxTimestampMs;

    const t0 = performance.now();
    let processed = 0;

    while (h.cursor < h.queue.length && h.queue[h.cursor].t <= globalHistorical.currentTimeMs) {
      applyHistoricalEvent(vp, h.queue[h.cursor], nowMs);
      h.cursor++;
      processed++;
    }

    if (processed > 0) {
      msgCountWindow += processed;
      maybeAutoCenter(vp);
      vp.dirty = true;
      const dtUs = (performance.now() - t0) * 1000;
      ewmaProcessUs = ewmaProcessUs * 0.9 + dtUs * 0.1;
    }

    // Compact consumed events periodically to keep memory flat during long replays
    if (h.cursor >= 2048 && h.cursor * 2 >= h.queue.length) {
      h.queue = h.queue.slice(h.cursor);
      h.cursor = 0;
    }

    // Lookahead prefetch when remaining buffer drops below 30s * speed or 500 events
    const remainingCount = h.queue.length - h.cursor;
    const lastBufferedMs =
      h.queue.length > 0 ? h.queue[h.queue.length - 1].t : globalHistorical.currentTimeMs;
    const bufferedAheadMs = lastBufferedMs - globalHistorical.currentTimeMs;
    if (
      h.hasMore &&
      h.nextFromNs !== null &&
      h.prefetchRequestedFromNs !== h.nextFromNs &&
      (bufferedAheadMs < 30_000 * globalHistorical.speed || remainingCount < 500)
    ) {
      h.prefetchRequestedFromNs = h.nextFromNs;
      const needMsg: WorkerOutboundMessage = {
        type: 'historical-need-chunk',
        ladderId: vp.ladderId,
        fromNs: h.nextFromNs,
      };
      self.postMessage(needMsg);
    }

    if (
      !h.hasMore &&
      h.cursor >= h.queue.length &&
      globalHistorical.currentTimeMs >= h.maxTimestampMs
    ) {
      finishedCount++;
    }
  }

  // Stop cleanly once every loaded ladder reaches EOF (or no ladders are loaded)
  if (loadedCount === 0 || finishedCount === loadedCount) {
    if (loadedCount > 0) {
      globalHistorical.currentTimeMs = Math.min(globalHistorical.currentTimeMs, maxLoadedTs);
    }
    globalHistorical.playing = false;
    globalHistorical.eof = loadedCount > 0;
    globalHistorical.lastStateEmitPerfMs = perfNow;
    postHistoricalClock();
    return;
  }

  // Emit throttled replay clock update (~10Hz)
  if (perfNow - globalHistorical.lastStateEmitPerfMs >= 100) {
    globalHistorical.lastStateEmitPerfMs = perfNow;
    postHistoricalClock();
  }
}

function flushDirtyFrames(): void {
  const perfNow = performance.now();
  const nowMs = Date.now();

  if (appMode === 'historical') {
    stepHistoricalLadders(perfNow, nowMs);
  }

  const elapsed = perfNow - lastRateResetMs;
  if (elapsed >= 500) {
    currentMsgPerSec = Math.round((msgCountWindow * 1000) / elapsed);
    msgCountWindow = 0;
    lastRateResetMs = perfNow;
  }

  for (const vp of ladders.values()) {
    if (!vp.dirty) continue;
    const packed = vp.engine.packFrame(
      vp.ladderId,
      vp.centerTick,
      vp.rowCount,
      nowMs,
      currentMsgPerSec,
      ewmaProcessUs
    );
    vp.dirty = false;

    const msg: WorkerOutboundMessage = {
      type: 'frame',
      header: packed.header,
      buffer: packed.rows.buffer as ArrayBuffer,
      recentPrints: packed.recentPrints,
    };
    self.postMessage(msg, [packed.rows.buffer as ArrayBuffer]);
  }
}

// Coalesced 120Hz frame publisher & synchronized replay clock driver (started lazily by syncFlushTimer)

self.onmessage = (event: MessageEvent<WorkerInboundMessage>) => {
  const msg = event.data;

  switch (msg.type) {
    case 'register-ladder': {
      const engine = new OrderBookEngine(msg.spec);
      const vp: LadderViewport = {
        ladderId: msg.ladderId,
        spec: msg.spec,
        engine,
        centerTick: msg.centerTick,
        rowCount: msg.rowCount,
        autoCenter: msg.autoCenter,
        dirty: true,
        initializedCenter: false,
        historical: null,
        liveBootstrapDone: currentConfig.mode === 'custom-ws',
        lastBootstrapTradeMs: 0,
        lastQuoteTimestampMs: 0,
        preBootstrapTrades: [],
      };
      ladders.set(msg.ladderId, vp);
      syncFlushTimer();

      if (appMode === 'historical') {
        postStatus(
          msg.spec.assetClass,
          isPaused ? 'disconnected' : 'connected',
          isPaused ? pauseReason || 'Paused (idle) — interact to resume' : 'Historical Replay'
        );
      } else if (isPaused) {
        postStatus(
          msg.spec.assetClass,
          'disconnected',
          pauseReason || 'Paused (idle) — interact to resume'
        );
      } else {
        syncClusterSubscriptions(msg.spec.assetClass);
      }
      break;
    }

    case 'unregister-ladder': {
      const existing = ladders.get(msg.ladderId);
      if (existing) {
        ladders.delete(msg.ladderId);
        syncFlushTimer();
        if (appMode === 'live') {
          syncClusterSubscriptions(existing.spec.assetClass);
        } else {
          // If no historical ladders remain loaded, stop the global clock
          let anyLoaded = false;
          for (const vp of ladders.values()) {
            if (vp.historical) {
              anyLoaded = true;
              break;
            }
          }
          if (!anyLoaded && globalHistorical.playing) {
            globalHistorical.playing = false;
            postHistoricalClock();
          }
        }
      }
      break;
    }

    case 'update-viewport': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      const wasAutoCenter = vp.autoCenter;
      vp.centerTick = msg.centerTick;
      vp.rowCount = msg.rowCount;
      vp.autoCenter = msg.autoCenter;
      if (!wasAutoCenter && msg.autoCenter) {
        vp.centerTick = vp.engine.getMidTick();
      }
      vp.dirty = true;
      break;
    }

    case 'center-ladder': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.centerTick = vp.engine.getMidTick();
      vp.dirty = true;
      break;
    }

    case 'apply-bootstrap': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.engine.resetSession();
      const q = msg.payload.quote;
      const staleQ = q && vp.lastQuoteTimestampMs > 0 && q.timestampMs < vp.lastQuoteTimestampMs;
      const payloadToApply = staleQ ? { ...msg.payload, quote: null } : msg.payload;
      vp.engine.applyBootstrap(payloadToApply);
      const nextQTs = payloadToApply.quote?.timestampMs ?? 0;
      if (nextQTs > vp.lastQuoteTimestampMs) vp.lastQuoteTimestampMs = nextQTs;
      vp.liveBootstrapDone = true;
      vp.lastBootstrapTradeMs = msg.payload.lastTradeMs ?? 0;
      const cutoff = vp.lastBootstrapTradeMs;
      for (const tr of vp.preBootstrapTrades) {
        if (cutoff <= 0 || tr.timestampMs > cutoff) vp.engine.applyTrade(tr);
      }
      vp.preBootstrapTrades = [];
      vp.centerTick = vp.engine.getMidTick();
      vp.initializedCenter = vp.engine.bestBidTick >= 0 || vp.engine.lastTick >= 0;
      vp.dirty = true;
      break;
    }

    case 'merge-session-vap': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.engine.mergeSessionVap(msg.entries, msg.complete);
      vp.dirty = true;
      break;
    }

    case 'set-vap-backfilling': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.engine.setVapBackfilling(msg.loading);
      vp.dirty = true;
      break;
    }

    case 'set-config': {
      appOrigin = msg.origin;
      currentConfig = msg.config;
      if (appMode === 'live') {
        restartFeeds();
      }
      break;
    }

    case 'set-app-mode': {
      if (appMode === msg.appMode) return;
      appMode = msg.appMode;
      restartFeeds();
      break;
    }

    case 'historical-load': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      const nowMs = Date.now();
      const nowPerf = performance.now();
      vp.engine.resetAll();
      vp.lastQuoteTimestampMs = 0;

      // Normalize receivedAtMs to current wall clock so flashes & ghost trails match live mode
      const normalizedBootstrap: BootstrapPayload = {
        sessionComplete: msg.bootstrap.sessionComplete,
        vapComplete: msg.bootstrap.vapComplete !== false,
        vapBackfilling: false,
        sessionVap: msg.bootstrap.sessionVap,
        session: msg.bootstrap.session ?? null,
        quote: msg.bootstrap.quote
          ? { ...msg.bootstrap.quote, receivedAtMs: nowMs }
          : null,
        trades: Array.isArray(msg.bootstrap.trades)
          ? msg.bootstrap.trades.map((t) => ({ ...t, receivedAtMs: nowMs }))
          : [],
      };
      vp.engine.applyBootstrap(normalizedBootstrap);

      // Sync global clock if not yet set for this start time
      const alignTimeMs =
        globalHistorical.currentTimeMs >= msg.startTimeMs &&
        globalHistorical.startTimeMs === msg.startTimeMs
          ? globalHistorical.currentTimeMs
          : msg.startTimeMs;

      if (globalHistorical.startTimeMs !== msg.startTimeMs || globalHistorical.currentTimeMs === 0) {
        globalHistorical.startTimeMs = msg.startTimeMs;
        globalHistorical.currentTimeMs = msg.startTimeMs;
        globalHistorical.eof = false;
        globalHistorical.lastTickPerfMs = nowPerf;
        globalHistorical.lastStateEmitPerfMs = nowPerf;
      }

      const events = msg.chunk.events || [];
      let cursor = 0;
      while (cursor < events.length && events[cursor].t <= alignTimeMs) {
        applyHistoricalEvent(vp, events[cursor], nowMs);
        cursor++;
      }

      vp.centerTick = vp.engine.getMidTick();
      vp.initializedCenter = vp.engine.bestBidTick >= 0 || vp.engine.lastTick >= 0;
      vp.dirty = true;

      vp.historical = {
        date: msg.date,
        startTimeMs: msg.startTimeMs,
        maxTimestampMs: msg.maxTimestampMs,
        queue: events,
        cursor,
        nextFromNs: msg.chunk.nextFromNs,
        hasMore: msg.chunk.hasMore,
        prefetchRequestedFromNs: null,
      };

      if (
        msg.chunk.hasMore &&
        msg.chunk.nextFromNs !== null &&
        alignTimeMs >= (events[events.length - 1]?.t ?? alignTimeMs)
      ) {
        vp.historical.prefetchRequestedFromNs = msg.chunk.nextFromNs;
        self.postMessage({
          type: 'historical-need-chunk',
          ladderId: vp.ladderId,
          fromNs: msg.chunk.nextFromNs,
        } satisfies WorkerOutboundMessage);
      }

      globalHistorical.eof = false;
      postHistoricalClock();
      break;
    }

    case 'historical-append-chunk': {
      const vp = ladders.get(msg.ladderId);
      if (!vp || !vp.historical) return;
      const h = vp.historical;
      const chunkEvents = msg.chunk.events;
      for (let i = 0; i < chunkEvents.length; i++) {
        h.queue.push(chunkEvents[i]);
      }
      h.nextFromNs = msg.chunk.nextFromNs;
      h.hasMore = msg.chunk.hasMore;
      h.prefetchRequestedFromNs = null;
      const nowMs = Date.now();
      let applied = false;
      while (h.cursor < h.queue.length && h.queue[h.cursor].t <= globalHistorical.currentTimeMs) {
        applyHistoricalEvent(vp, h.queue[h.cursor], nowMs);
        h.cursor++;
        applied = true;
      }
      if (applied) {
        vp.dirty = true;
      }
      const lastEventMs = h.queue[h.queue.length - 1]?.t ?? -Infinity;
      if (
        h.hasMore &&
        h.nextFromNs !== null &&
        h.cursor >= h.queue.length &&
        globalHistorical.currentTimeMs >= lastEventMs
      ) {
        h.prefetchRequestedFromNs = h.nextFromNs;
        self.postMessage({
          type: 'historical-need-chunk',
          ladderId: vp.ladderId,
          fromNs: h.nextFromNs,
        } satisfies WorkerOutboundMessage);
      }
      break;
    }

    case 'historical-clear-prefetch': {
      const vp = ladders.get(msg.ladderId);
      if (!vp || !vp.historical) return;
      vp.historical.prefetchRequestedFromNs = null;
      break;
    }

    case 'historical-control-global': {
      const nowPerf = performance.now();
      if (msg.resetClock) {
        globalHistorical.playing = false;
        globalHistorical.eof = false;
        if (msg.startTimeMs !== undefined) {
          globalHistorical.startTimeMs = msg.startTimeMs;
          globalHistorical.currentTimeMs = msg.startTimeMs;
        }
        globalHistorical.lastTickPerfMs = nowPerf;
      }
      if (msg.speed !== undefined) {
        globalHistorical.speed = msg.speed;
      }
      if (msg.playing !== undefined) {
        let anyLoaded = false;
        for (const vp of ladders.values()) {
          if (vp.historical) {
            anyLoaded = true;
            break;
          }
        }
        globalHistorical.playing =
          msg.playing && !isPaused && !globalHistorical.eof && anyLoaded;
        if (globalHistorical.playing) {
          globalHistorical.lastTickPerfMs = nowPerf;
        }
      }
      globalHistorical.lastStateEmitPerfMs = nowPerf;
      postHistoricalClock();
      break;
    }

    case 'historical-clear': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.historical = null;
      vp.engine.resetAll();
      vp.initializedCenter = false;
      vp.dirty = true;
      let anyLoaded = false;
      for (const other of ladders.values()) {
        if (other.historical) {
          anyLoaded = true;
          break;
        }
      }
      if (!anyLoaded && globalHistorical.playing) {
        globalHistorical.playing = false;
        postHistoricalClock();
      }
      break;
    }

    case 'set-paused': {
      setPaused(msg.paused, msg.reason);
      break;
    }
  }
};

void flushTimer;
