import { OrderBookEngine } from '../engine/OrderBookEngine';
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
} from '../types/market';

export interface BootstrapPayload {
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
      groupMult: number;
      showGhostTrail: boolean;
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
      groupMult: number;
      showGhostTrail: boolean;
      autoCenter: boolean;
    }
  | {
      type: 'center-ladder';
      ladderId: string;
    }
  | {
      type: 'reset-session';
      ladderId: string;
    }
  | {
      type: 'apply-bootstrap';
      ladderId: string;
      payload: BootstrapPayload;
    }
  | {
      type: 'set-config';
      config: FeedConnectionConfig;
      origin: string;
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
      speed: PlaybackSpeed;
      autoPlay?: boolean;
    }
  | {
      type: 'historical-append-chunk';
      ladderId: string;
      chunk: HistoricalChunkMessage;
    }
  | {
      type: 'historical-control';
      ladderId: string;
      playing?: boolean;
      speed?: PlaybackSpeed;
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
      type: 'historical-state';
      ladderId: string;
      playing: boolean;
      speed: PlaybackSpeed;
      currentTimeMs: number;
      eof: boolean;
    };

interface HistoricalReplayState {
  date: string;
  startTimeMs: number;
  currentTimeMs: number;
  maxTimestampMs: number;
  playing: boolean;
  speed: PlaybackSpeed;
  eof: boolean;
  lastTickPerfMs: number;
  lastStateEmitPerfMs: number;
  queue: HistoricalEvent[];
  cursor: number;
  nextFromNs: string | null;
  hasMore: boolean;
  prefetchRequestedFromNs: string | null;
}

interface LadderViewport {
  ladderId: string;
  spec: InstrumentSpec;
  engine: OrderBookEngine;
  centerTick: number;
  rowCount: number;
  groupMult: number;
  showGhostTrail: boolean;
  autoCenter: boolean;
  dirty: boolean;
  initializedCenter: boolean;
  historical: HistoricalReplayState | null;
}

interface ClusterSocket {
  assetClass: AssetClass;
  ws: WebSocket | null;
  state: ConnectionState;
  authenticated: boolean;
  subscribedSymbols: Set<string>;
  reconnectTimer: number | null;
  backoffMs: number;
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

function postHistoricalState(vp: LadderViewport): void {
  const h = vp.historical;
  const payload: WorkerOutboundMessage = h
    ? {
        type: 'historical-state',
        ladderId: vp.ladderId,
        playing: h.playing,
        speed: h.speed,
        currentTimeMs: h.currentTimeMs,
        eof: h.eof,
      }
    : {
        type: 'historical-state',
        ladderId: vp.ladderId,
        playing: false,
        speed: 1,
        currentTimeMs: 0,
        eof: false,
      };
  self.postMessage(payload);
}

function maybeAutoCenter(vp: LadderViewport): void {
  const mid = vp.engine.getMidTick();
  if (!vp.initializedCenter && (vp.engine.bestBidTick >= 0 || vp.engine.lastTick >= 0)) {
    vp.centerTick = mid;
    vp.initializedCenter = true;
    return;
  }
  if (!vp.autoCenter) return;
  const maxDriftTicks = Math.max(3, Math.floor(vp.rowCount * 0.28)) * vp.groupMult;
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
      existing.ws?.close();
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

function openClusterSocket(assetClass: AssetClass): void {
  if (appMode !== 'live' || isPaused) return;
  const sock: ClusterSocket = {
    assetClass,
    ws: null,
    state: 'connecting',
    authenticated: false,
    subscribedSymbols: new Set(),
    reconnectTimer: null,
    backoffMs: 1000,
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
    sock.state = 'error';
    postStatus(assetClass, 'error', `WebSocket error: ${String(err)}`);
    return;
  }

  sock.ws = ws;

  ws.onopen = () => {
    sock.backoffMs = 1000;
    sock.state = 'authenticating';
    if (currentConfig.mode === 'custom-ws' && !currentConfig.apiKey.trim()) {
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
    if (appMode !== 'live') return;
    const t0 = performance.now();
    const receivedAtMs = Date.now();
    const raw = typeof event.data === 'string' ? event.data : '';
    if (!raw) return;

    const events = parseMassivePayload(raw, receivedAtMs);
    msgCountWindow += events.length;

    for (let i = 0; i < events.length; i++) {
      const ev = events[i];
      if (ev.kind === 'status') {
        if (ev.status === 'connected') {
          if (!sock.authenticated) {
            ws.send(JSON.stringify({ action: 'auth', params: currentConfig.apiKey.trim() }));
          }
        } else if (ev.status === 'auth_success') {
          sock.authenticated = true;
          sock.state = 'connected';
          postStatus(assetClass, 'connected', `Authenticated (${assetClass.toUpperCase()})`);
          syncClusterSubscriptions(assetClass);
        } else if (ev.status === 'auth_failed' || ev.status === 'error') {
          sock.state = 'error';
          postStatus(assetClass, 'error', ev.message || 'Feed authentication or plan error');
        }
        continue;
      }

      for (const vp of ladders.values()) {
        if (vp.spec.symbol.toUpperCase() !== ev.symbol) continue;
        if (ev.kind === 'quote') {
          vp.engine.applyQuote(ev);
        } else if (ev.kind === 'trade') {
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
    sock.state = 'error';
    postStatus(assetClass, 'error', `Connection error on ${assetClass} feed`);
  };

  ws.onclose = (ev) => {
    sock.ws = null;
    sock.authenticated = false;
    sock.subscribedSymbols.clear();
    if (sockets.get(assetClass) !== sock || appMode !== 'live' || isPaused) return;
    sock.state = 'disconnected';
    postStatus(
      assetClass,
      'disconnected',
      ev.reason || `Disconnected (code ${ev.code}) — reconnecting...`
    );
    const delay = sock.backoffMs;
    sock.backoffMs = Math.min(15_000, sock.backoffMs * 1.8);
    sock.reconnectTimer = self.setTimeout(() => {
      if (
        !isPaused &&
        appMode === 'live' &&
        sockets.get(assetClass) === sock &&
        getActiveSymbolsForClass(assetClass).length > 0
      ) {
        openClusterSocket(assetClass);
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
      vp.initializedCenter = false;
      vp.dirty = true;
      postHistoricalState(vp);
    }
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
  for (const vp of ladders.values()) {
    vp.historical = null;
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

function setPaused(paused: boolean, reason?: string): void {
  if (paused) {
    isPaused = true;
    pauseReason = reason || 'Paused (idle) — interact to resume';
    closeAllSockets();
    for (const vp of ladders.values()) {
      if (vp.historical && vp.historical.playing) {
        vp.historical.playing = false;
        postHistoricalState(vp);
      }
    }
    for (const ac of getActiveAssetClasses()) {
      postStatus(ac, 'disconnected', pauseReason);
    }
    return;
  }

  if (!isPaused) return;
  isPaused = false;
  pauseReason = '';

  if (appMode === 'live') {
    for (const ac of getActiveAssetClasses()) {
      syncClusterSubscriptions(ac);
    }
  } else {
    const nowPerf = performance.now();
    for (const vp of ladders.values()) {
      if (vp.historical) {
        vp.historical.lastTickPerfMs = nowPerf;
      }
    }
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
    vp.engine.applyTrade({
      kind: 'trade',
      symbol: vp.spec.symbol,
      price: ev.p,
      size: ev.s,
      exchange: ev.x,
      sideHint: 0,
      timestampMs: ev.t,
      exchangeTimestampMs: ev.t,
      receivedAtMs: nowMs,
    });
  }
}

function stepHistoricalLadders(perfNow: number, nowMs: number): void {
  if (appMode !== 'historical' || isPaused) return;

  for (const vp of ladders.values()) {
    const h = vp.historical;
    if (!h || !h.playing || h.eof) continue;

    const dtWallMs = Math.max(0, Math.min(100, perfNow - h.lastTickPerfMs));
    h.lastTickPerfMs = perfNow;
    h.currentTimeMs += dtWallMs * h.speed;

    const t0 = performance.now();
    let processed = 0;

    while (h.cursor < h.queue.length && h.queue[h.cursor].t <= h.currentTimeMs) {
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
      h.queue.length > 0 ? h.queue[h.queue.length - 1].t : h.currentTimeMs;
    const bufferedAheadMs = lastBufferedMs - h.currentTimeMs;
    if (
      h.hasMore &&
      h.nextFromNs !== null &&
      h.prefetchRequestedFromNs !== h.nextFromNs &&
      (bufferedAheadMs < 30_000 * h.speed || remainingCount < 500)
    ) {
      h.prefetchRequestedFromNs = h.nextFromNs;
      const needMsg: WorkerOutboundMessage = {
        type: 'historical-need-chunk',
        ladderId: vp.ladderId,
        fromNs: h.nextFromNs,
      };
      self.postMessage(needMsg);
    }

    // EOF detection once queue drained and no more chunks exist
    if (
      !h.hasMore &&
      h.cursor >= h.queue.length &&
      h.currentTimeMs >= h.maxTimestampMs
    ) {
      h.currentTimeMs = h.maxTimestampMs;
      h.playing = false;
      h.eof = true;
      h.lastStateEmitPerfMs = perfNow;
      postHistoricalState(vp);
      continue;
    }

    // Emit throttled replay clock update (~10Hz)
    if (perfNow - h.lastStateEmitPerfMs >= 100) {
      h.lastStateEmitPerfMs = perfNow;
      postHistoricalState(vp);
    }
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
      vp.groupMult,
      vp.showGhostTrail,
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

// Coalesced 120Hz frame publisher & replay clock driver
flushTimer = self.setInterval(flushDirtyFrames, 8);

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
        groupMult: msg.groupMult,
        showGhostTrail: msg.showGhostTrail,
        autoCenter: msg.autoCenter,
        dirty: true,
        initializedCenter: false,
        historical: null,
      };
      ladders.set(msg.ladderId, vp);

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
        if (appMode === 'live') {
          syncClusterSubscriptions(existing.spec.assetClass);
        }
      }
      break;
    }

    case 'update-viewport': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.centerTick = msg.centerTick;
      vp.rowCount = msg.rowCount;
      vp.groupMult = msg.groupMult;
      vp.showGhostTrail = msg.showGhostTrail;
      vp.autoCenter = msg.autoCenter;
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

    case 'reset-session': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.engine.resetSession();
      vp.dirty = true;
      break;
    }

    case 'apply-bootstrap': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.engine.applyBootstrap(msg.payload);
      vp.centerTick = vp.engine.getMidTick();
      vp.initializedCenter = true;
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

      // Normalize receivedAtMs to current wall clock so flashes & ghost trails match live mode
      const normalizedBootstrap: BootstrapPayload = {
        session: msg.bootstrap.session ?? null,
        quote: msg.bootstrap.quote
          ? { ...msg.bootstrap.quote, receivedAtMs: nowMs }
          : null,
        trades: Array.isArray(msg.bootstrap.trades)
          ? msg.bootstrap.trades.map((t) => ({ ...t, receivedAtMs: nowMs }))
          : [],
      };
      vp.engine.applyBootstrap(normalizedBootstrap);

      // Apply any events stamped exactly at or before startTimeMs immediately
      const events = msg.chunk.events || [];
      let cursor = 0;
      while (cursor < events.length && events[cursor].t <= msg.startTimeMs) {
        applyHistoricalEvent(vp, events[cursor], nowMs);
        cursor++;
      }

      vp.centerTick = vp.engine.getMidTick();
      vp.initializedCenter = vp.engine.bestBidTick >= 0 || vp.engine.lastTick >= 0;
      vp.dirty = true;

      const atEof =
        !msg.chunk.hasMore &&
        cursor >= events.length &&
        msg.startTimeMs >= msg.maxTimestampMs;

      vp.historical = {
        date: msg.date,
        startTimeMs: msg.startTimeMs,
        currentTimeMs: msg.startTimeMs,
        maxTimestampMs: msg.maxTimestampMs,
        playing: Boolean(msg.autoPlay) && !isPaused && !atEof,
        speed: msg.speed,
        eof: atEof,
        lastTickPerfMs: nowPerf,
        lastStateEmitPerfMs: nowPerf,
        queue: events,
        cursor,
        nextFromNs: msg.chunk.nextFromNs,
        hasMore: msg.chunk.hasMore,
        prefetchRequestedFromNs: null,
      };

      postHistoricalState(vp);
      break;
    }

    case 'historical-append-chunk': {
      const vp = ladders.get(msg.ladderId);
      if (!vp || !vp.historical) return;
      const h = vp.historical;
      if (msg.chunk.events.length > 0) {
        h.queue.push(...msg.chunk.events);
      }
      h.nextFromNs = msg.chunk.nextFromNs;
      h.hasMore = msg.chunk.hasMore;
      h.prefetchRequestedFromNs = null;
      break;
    }

    case 'historical-control': {
      const vp = ladders.get(msg.ladderId);
      if (!vp || !vp.historical) return;
      const h = vp.historical;
      if (msg.speed !== undefined) {
        h.speed = msg.speed;
      }
      if (msg.playing !== undefined) {
        h.playing = msg.playing && !isPaused && !h.eof;
        if (h.playing) {
          h.lastTickPerfMs = performance.now();
        }
      }
      h.lastStateEmitPerfMs = performance.now();
      postHistoricalState(vp);
      break;
    }

    case 'historical-clear': {
      const vp = ladders.get(msg.ladderId);
      if (!vp) return;
      vp.historical = null;
      vp.engine.resetAll();
      vp.initializedCenter = false;
      vp.dirty = true;
      postHistoricalState(vp);
      break;
    }

    case 'set-paused': {
      setPaused(msg.paused, msg.reason);
      break;
    }
  }
};

void flushTimer;
