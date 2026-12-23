import { OrderBookEngine } from '../engine/OrderBookEngine';
import {
  buildMassiveSubscribeParams,
  getMassiveWsUrl,
  parseMassivePayload,
} from '../engine/providers/massive';
import { priceToTick, tickToPrice } from '../engine/priceUtils';
import type {
  AssetClass,
  ConnectionState,
  FeedConnectionConfig,
  InstrumentSpec,
  NormalizedDepthLevel,
  NormalizedQuote,
  NormalizedTrade,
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
    };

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
  simMidTick: number;
  simSpreadTicks: number;
  simMomentum: number;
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

let currentConfig: FeedConnectionConfig = {
  mode: 'sim-l2',
  route: 'relay',
  apiKey: '',
  customWsUrl: '',
  futuresExchange: '',
  simSpeed: 'active',
};
let appOrigin = '';
let isPaused = false;
let pauseReason = '';

// Telemetry ring
let msgCountWindow = 0;
let lastRateResetMs = performance.now();
let currentMsgPerSec = 0;
let ewmaProcessUs = 12;

let simTimer: number | null = null;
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

function seedSimulatorBook(vp: LadderViewport): void {
  const { spec, engine } = vp;
  engine.resetBook();
  engine.resetSession();

  const refTick = priceToTick(spec.referencePrice, spec.tickSize);
  vp.simMidTick = refTick;
  vp.simSpreadTicks = spec.assetClass === 'stocks' ? 1 : 1;
  vp.simMomentum = 0;

  const now = Date.now();
  const baseSize = spec.avgLevelSize;

  // Seed initial VAP bell curve around reference price so the ladder looks immediately informative
  for (let offset = -12; offset <= 12; offset++) {
    const weight = Math.exp(-(offset * offset) / 28);
    const p = tickToPrice(refTick + offset, spec.tickSize);
    const vol = Math.max(1, Math.round(baseSize * 12 * weight * (0.7 + Math.random() * 0.6)));
    engine.applyTrade({
      kind: 'trade',
      symbol: spec.symbol,
      price: p,
      size: vol,
      exchange: spec.assetClass === 'stocks' ? 12 : 0,
      sideHint: Math.random() > 0.48 ? 1 : -1,
      timestampMs: now - 1000,
      exchangeTimestampMs: now - 1000,
      receivedAtMs: now - 1000,
    });
  }

  if (currentConfig.mode === 'sim-l2') {
    const bids: NormalizedDepthLevel[] = [];
    const asks: NormalizedDepthLevel[] = [];
    for (let i = 0; i < 24; i++) {
      const bTick = refTick - i;
      const aTick = refTick + vp.simSpreadTicks + i;
      const depthProfile = 0.65 + Math.sin(i * 0.35) * 0.25 + Math.random() * 0.85;
      bids.push({
        price: tickToPrice(bTick, spec.tickSize),
        size: Math.max(1, Math.round(baseSize * depthProfile)),
        orderCount: Math.max(1, Math.round(2 + Math.random() * 14)),
      });
      asks.push({
        price: tickToPrice(aTick, spec.tickSize),
        size: Math.max(1, Math.round(baseSize * depthProfile)),
        orderCount: Math.max(1, Math.round(2 + Math.random() * 14)),
      });
    }
    engine.applyDepth({
      kind: 'depth',
      symbol: spec.symbol,
      snapshot: true,
      bids,
      asks,
      timestampMs: now,
      receivedAtMs: now,
    });
  } else {
    // Massive-faithful L1 NBBO
    engine.applyQuote({
      kind: 'quote',
      symbol: spec.symbol,
      bidPrice: tickToPrice(refTick, spec.tickSize),
      bidSize: Math.max(1, Math.round(baseSize * (0.7 + Math.random() * 0.8))),
      askPrice: tickToPrice(refTick + vp.simSpreadTicks, spec.tickSize),
      askSize: Math.max(1, Math.round(baseSize * (0.7 + Math.random() * 0.8))),
      bidExchange: spec.assetClass === 'stocks' ? 12 : 0,
      askExchange: spec.assetClass === 'stocks' ? 11 : 0,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
  }

  vp.centerTick = refTick;
  vp.initializedCenter = true;
  vp.dirty = true;
}

function stepSimulator(): void {
  if (currentConfig.mode !== 'sim-l2' && currentConfig.mode !== 'sim-l1') return;
  if (ladders.size === 0) return;

  const t0 = performance.now();
  const now = Date.now();
  const isStress = currentConfig.simSpeed === 'stress';
  const batchPerLadder =
    currentConfig.simSpeed === 'stress' ? 65 : currentConfig.simSpeed === 'active' ? 6 : 2;

  const stockExchanges = [10, 11, 12, 15, 19, 8];

  for (const vp of ladders.values()) {
    const { spec, engine } = vp;
    const baseSize = spec.avgLevelSize;

    for (let k = 0; k < batchPerLadder; k++) {
      msgCountWindow++;

      // Ornstein-Uhlenbeck momentum walk with occasional liquidity sweep
      const r = Math.random();
      if (r < (isStress ? 0.08 : 0.14)) {
        vp.simMomentum = vp.simMomentum * 0.72 + (Math.random() - 0.5) * 0.9;
        if (Math.abs(vp.simMomentum) > 0.42) {
          const step = vp.simMomentum > 0 ? 1 : -1;
          vp.simMidTick += step;
          vp.simMomentum *= 0.3;
        }
      }

      // Dynamic spread for equities / crypto (1-3 ticks), tight 1 tick for liquid futures
      if (r > 0.96) {
        vp.simSpreadTicks =
          spec.assetClass === 'futures' ? 1 : Math.random() < 0.75 ? 1 : Math.random() < 0.85 ? 2 : 3;
      }

      const bestBidTick = vp.simMidTick;
      const bestAskTick = vp.simMidTick + vp.simSpreadTicks;

      if (currentConfig.mode === 'sim-l2') {
        // Incremental L2 pulling/stacking updates across top 18 levels
        const bids: NormalizedDepthLevel[] = [];
        const asks: NormalizedDepthLevel[] = [];

        // Keep top-of-book synchronized cleanly
        const levelsToTouch = isStress ? 2 : 3;
        for (let m = 0; m < levelsToTouch; m++) {
          const lvlOffset = Math.floor(Math.pow(Math.random(), 1.8) * 18);
          const isBid = Math.random() < 0.5;
          const tick = isBid ? bestBidTick - lvlOffset : bestAskTick + lvlOffset;
          const sizeMult =
            lvlOffset === 0
              ? 0.45 + Math.random() * 1.4
              : 0.55 + Math.random() * 1.65;
          const newSize = Math.max(1, Math.round(baseSize * sizeMult));
          const lvl: NormalizedDepthLevel = {
            price: tickToPrice(tick, spec.tickSize),
            size: newSize,
            orderCount: Math.max(1, Math.round(1 + Math.random() * 16)),
          };
          if (isBid) bids.push(lvl);
          else asks.push(lvl);
        }

        // Clean crossed levels if mid shifted
        if (engine.bestBidTick > bestBidTick) {
          for (let t = bestBidTick + 1; t <= engine.bestBidTick; t++) {
            bids.push({ price: tickToPrice(t, spec.tickSize), size: 0 });
          }
        }
        if (engine.bestAskTick >= 0 && engine.bestAskTick < bestAskTick) {
          for (let t = engine.bestAskTick; t < bestAskTick; t++) {
            asks.push({ price: tickToPrice(t, spec.tickSize), size: 0 });
          }
        }

        // Ensure immediate inside touch always has resting size
        if (engine.bestBidTick !== bestBidTick) {
          bids.push({
            price: tickToPrice(bestBidTick, spec.tickSize),
            size: Math.max(1, Math.round(baseSize * (0.5 + Math.random() * 1.2))),
            orderCount: Math.max(1, Math.round(3 + Math.random() * 12)),
          });
        }
        if (engine.bestAskTick !== bestAskTick) {
          asks.push({
            price: tickToPrice(bestAskTick, spec.tickSize),
            size: Math.max(1, Math.round(baseSize * (0.5 + Math.random() * 1.2))),
            orderCount: Math.max(1, Math.round(3 + Math.random() * 12)),
          });
        }

        engine.applyDepth({
          kind: 'depth',
          symbol: spec.symbol,
          snapshot: false,
          bids,
          asks,
          timestampMs: now,
          receivedAtMs: now,
        });
      } else {
        // Massive-faithful L1 NBBO quote
        const bx =
          spec.assetClass === 'stocks'
            ? stockExchanges[Math.floor(Math.random() * stockExchanges.length)]
            : 0;
        const ax =
          spec.assetClass === 'stocks'
            ? stockExchanges[Math.floor(Math.random() * stockExchanges.length)]
            : 0;
        engine.applyQuote({
          kind: 'quote',
          symbol: spec.symbol,
          bidPrice: tickToPrice(bestBidTick, spec.tickSize),
          bidSize: Math.max(1, Math.round(baseSize * (0.35 + Math.random() * 1.5))),
          askPrice: tickToPrice(bestAskTick, spec.tickSize),
          askSize: Math.max(1, Math.round(baseSize * (0.35 + Math.random() * 1.5))),
          bidExchange: bx,
          askExchange: ax,
          timestampMs: now,
          exchangeTimestampMs: now,
          receivedAtMs: now,
        });
      }

      // Trade prints (~30% of events)
      if (Math.random() < 0.32) {
        const liftAsk = Math.random() < 0.5 + vp.simMomentum * 0.15;
        const tradeTick = liftAsk ? bestAskTick : bestBidTick;
        const tradeSize = Math.max(
          1,
          Math.round(baseSize * (0.04 + Math.pow(Math.random(), 3) * 0.65))
        );
        engine.applyTrade({
          kind: 'trade',
          symbol: spec.symbol,
          price: tickToPrice(tradeTick, spec.tickSize),
          size: tradeSize,
          exchange:
            spec.assetClass === 'stocks'
              ? Math.random() < 0.2
                ? 4 // TRF/Dark pool print
                : stockExchanges[Math.floor(Math.random() * stockExchanges.length)]
              : 0,
          sideHint: liftAsk ? 1 : -1,
          timestampMs: now,
          exchangeTimestampMs: now,
          receivedAtMs: now,
        });
      }
    }

    maybeAutoCenter(vp);
    vp.dirty = true;
  }

  const dtUs = (performance.now() - t0) * 1000;
  ewmaProcessUs = ewmaProcessUs * 0.9 + dtUs * 0.1;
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
  if (isPaused) return;
  const isLive =
    currentConfig.mode === 'massive-realtime' ||
    currentConfig.mode === 'massive-delayed' ||
    currentConfig.mode === 'custom-ws';
  if (!isLive) return;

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
  if (isPaused) return;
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
      // Custom WS may not require auth handshake
      sock.authenticated = true;
      sock.state = 'connected';
      postStatus(assetClass, 'connected', 'Connected to custom WebSocket');
      syncClusterSubscriptions(assetClass);
      return;
    }
    postStatus(assetClass, 'authenticating', 'Socket open, authenticating feed...');
    // If routing via server relay with server-side key, send auth frame with key (or empty string to let server inject env key)
    ws.send(JSON.stringify({ action: 'auth', params: currentConfig.apiKey.trim() }));
  };

  ws.onmessage = (event) => {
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

      // Route normalized event to every matching ladder viewport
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
    if (sockets.get(assetClass) !== sock || isPaused) return; // intentionally closed or paused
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

function startSimulatorLoop(): void {
  if (simTimer !== null) {
    self.clearInterval(simTimer);
    simTimer = null;
  }
  const intervalMs =
    currentConfig.simSpeed === 'stress' ? 16 : currentConfig.simSpeed === 'active' ? 40 : 110;
  simTimer = self.setInterval(stepSimulator, intervalMs);
  for (const ac of getActiveAssetClasses()) {
    postStatus(
      ac,
      'connected',
      currentConfig.mode === 'sim-l2'
        ? `Simulated L2 Order Book (${currentConfig.simSpeed})`
        : `Simulated L1 NBBO + Tape (${currentConfig.simSpeed})`
    );
  }
}

function restartFeeds(): void {
  closeAllSockets();
  if (simTimer !== null) {
    self.clearInterval(simTimer);
    simTimer = null;
  }

  if (currentConfig.mode === 'sim-l2' || currentConfig.mode === 'sim-l1') {
    for (const vp of ladders.values()) {
      seedSimulatorBook(vp);
    }
    if (isPaused) {
      for (const ac of getActiveAssetClasses()) {
        postStatus(ac, 'disconnected', pauseReason || 'Paused (idle) — interact to resume');
      }
      return;
    }
    startSimulatorLoop();
  } else {
    // Live / Delayed provider WebSocket or Custom WS
    for (const vp of ladders.values()) {
      vp.engine.resetBook();
      vp.engine.resetSession();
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
}

function setPaused(paused: boolean, reason?: string): void {
  if (paused) {
    isPaused = true;
    pauseReason = reason || 'Paused (idle) — interact to resume';
    closeAllSockets();
    if (simTimer !== null) {
      self.clearInterval(simTimer);
      simTimer = null;
    }
    for (const ac of getActiveAssetClasses()) {
      postStatus(ac, 'disconnected', pauseReason);
    }
    return;
  }

  if (!isPaused) return;
  isPaused = false;
  pauseReason = '';

  if (currentConfig.mode === 'sim-l2' || currentConfig.mode === 'sim-l1') {
    startSimulatorLoop();
  } else {
    for (const ac of getActiveAssetClasses()) {
      syncClusterSubscriptions(ac);
    }
  }
}

function flushDirtyFrames(): void {
  const perfNow = performance.now();
  const elapsed = perfNow - lastRateResetMs;
  if (elapsed >= 500) {
    currentMsgPerSec = Math.round((msgCountWindow * 1000) / elapsed);
    msgCountWindow = 0;
    lastRateResetMs = perfNow;
  }

  const nowMs = Date.now();
  for (const vp of ladders.values()) {
    // Always repaint if dirty or if flashes are actively decaying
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
    // Zero-copy Transferable ArrayBuffer handoff
    self.postMessage(msg, [packed.rows.buffer as ArrayBuffer]);
  }
}

// Coalesced 120Hz frame publisher (decouples network bursts from main thread paint)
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
        simMidTick: priceToTick(msg.spec.referencePrice, msg.spec.tickSize),
        simSpreadTicks: 1,
        simMomentum: 0,
      };
      ladders.set(msg.ladderId, vp);

      if (currentConfig.mode === 'sim-l2' || currentConfig.mode === 'sim-l1') {
        seedSimulatorBook(vp);
        if (isPaused) {
          postStatus(
            msg.spec.assetClass,
            'disconnected',
            pauseReason || 'Paused (idle) — interact to resume'
          );
        } else if (simTimer === null) {
          restartFeeds();
        } else {
          postStatus(
            msg.spec.assetClass,
            'connected',
            currentConfig.mode === 'sim-l2'
              ? `Simulated L2 Order Book (${currentConfig.simSpeed})`
              : `Simulated L1 NBBO + Tape (${currentConfig.simSpeed})`
          );
        }
      } else {
        if (isPaused) {
          postStatus(
            msg.spec.assetClass,
            'disconnected',
            pauseReason || 'Paused (idle) — interact to resume'
          );
        } else {
          syncClusterSubscriptions(msg.spec.assetClass);
        }
      }
      break;
    }

    case 'unregister-ladder': {
      const existing = ladders.get(msg.ladderId);
      if (existing) {
        ladders.delete(msg.ladderId);
        syncClusterSubscriptions(existing.spec.assetClass);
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
      restartFeeds();
      break;
    }

    case 'set-paused': {
      setPaused(msg.paused, msg.reason);
      break;
    }
  }
};

// Keep TypeScript happy about flushTimer lifecycle reference
void flushTimer;
