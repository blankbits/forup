export type AssetClass = 'futures' | 'stocks' | 'options' | 'crypto' | 'forex';

export type PriceFormat = 'decimal' | 'treasury32' | 'treasury32_half' | 'treasury32_quarter';

export type FeedSourceMode =
  | 'sim-l2'
  | 'sim-l1'
  | 'massive-realtime'
  | 'massive-delayed'
  | 'custom-ws';

export type ConnectionRoute = 'relay' | 'direct';

export type SimSpeed = 'normal' | 'active' | 'stress';

export type ConnectionState =
  | 'disconnected'
  | 'connecting'
  | 'authenticating'
  | 'connected'
  | 'error';

export interface InstrumentSpec {
  symbol: string;
  displayName: string;
  assetClass: AssetClass;
  tickSize: number;
  decimals: number;
  priceFormat: PriceFormat;
  multiplier: number;
  exchange: string;
  lotUnit: string;
  referencePrice: number;
  avgLevelSize: number;
}

export interface MassiveConnectionConfig {
  mode: FeedSourceMode;
  route: ConnectionRoute;
  apiKey: string;
  customWsUrl: string;
  futuresExchange: '' | 'cme' | 'cbot' | 'comex' | 'nymex';
  simSpeed: SimSpeed;
}

export interface NormalizedQuote {
  kind: 'quote';
  symbol: string;
  bidPrice: number | null;
  bidSize: number;
  askPrice: number | null;
  askSize: number;
  bidExchange: number;
  askExchange: number;
  timestampMs: number;
  exchangeTimestampMs: number;
  receivedAtMs: number;
}

export interface NormalizedTrade {
  kind: 'trade';
  symbol: string;
  price: number;
  size: number;
  exchange: number;
  /** 1 = buy aggressor, -1 = sell aggressor, 0 = unknown (inferred via Lee-Ready quote rule) */
  sideHint: -1 | 0 | 1;
  timestampMs: number;
  exchangeTimestampMs: number;
  receivedAtMs: number;
}

export interface NormalizedDepthLevel {
  price: number;
  size: number;
  orderCount?: number;
}

export interface NormalizedDepthUpdate {
  kind: 'depth';
  symbol: string;
  snapshot: boolean;
  bids: NormalizedDepthLevel[];
  asks: NormalizedDepthLevel[];
  timestampMs: number;
  receivedAtMs: number;
}

export interface ProtocolStatus {
  kind: 'status';
  status: string;
  message: string;
}

export type NormalizedMarketEvent =
  | NormalizedQuote
  | NormalizedTrade
  | NormalizedDepthUpdate
  | ProtocolStatus;

export interface TimeSalesPrint {
  id: number;
  price: number;
  size: number;
  side: -1 | 0 | 1;
  timestampMs: number;
  exchange: number;
}

export interface LaserLine {
  id: string;
  tick: number;
  color: string;
  label: string;
}

/**
 * Stride (number of float64 slots) per price row in the packed frame buffer.
 * Row layout (14 float64 values = 112 bytes per row):
 *  0: tick (integer tick index of grouped row)
 *  1: price (float64 price)
 *  2: bidSize (active resting bid size)
 *  3: askSize (active resting ask size)
 *  4: bidDelta (pulling/stacking delta)
 *  5: askDelta (pulling/stacking delta)
 *  6: bidOrders (order count / venue count)
 *  7: askOrders (order count / venue count)
 *  8: vapBuy (session buy-aggressor volume at price)
 *  9: vapSell (session sell-aggressor volume at price)
 * 10: recentBidTrade (recent prints hitting bid at this level)
 * 11: recentAskTrade (recent prints lifting ask at this level)
 * 12: flags bitmask (1=bestBid, 2=bestAsk, 4=lastTrade, 8=poc, 16=high, 32=low, 64=vwap, 128=open, 256=ghostBid, 512=ghostAsk)
 * 13: flashIntensity (-1..+1: >0 bid/buy flash, <0 ask/sell flash, magnitude decays)
 */
export const ROW_STRIDE = 14;

export const ROW_FLAG_BEST_BID = 1;
export const ROW_FLAG_BEST_ASK = 2;
export const ROW_FLAG_LAST_TRADE = 4;
export const ROW_FLAG_POC = 8;
export const ROW_FLAG_HIGH = 16;
export const ROW_FLAG_LOW = 32;
export const ROW_FLAG_VWAP = 64;
export const ROW_FLAG_OPEN = 128;
export const ROW_FLAG_GHOST_BID = 256;
export const ROW_FLAG_GHOST_ASK = 512;

export interface LadderFrameHeader {
  ladderId: string;
  symbol: string;
  assetClass: AssetClass;
  tickSize: number;
  groupMult: number;
  rowCount: number;
  centerTick: number;
  bestBidTick: number;
  bestAskTick: number;
  bestBidPrice: number;
  bestAskPrice: number;
  bestBidSize: number;
  bestAskSize: number;
  bestBidExchange: number;
  bestAskExchange: number;
  lastPrice: number;
  lastSize: number;
  lastSide: -1 | 0 | 1;
  openPrice: number;
  highPrice: number;
  lowPrice: number;
  vwap: number;
  pocTick: number;
  pocVolume: number;
  totalVolume: number;
  totalBidDepth: number;
  totalAskDepth: number;
  maxRowDepth: number;
  maxRowVap: number;
  isL1Only: boolean;
  seq: number;
  workerTimestampMs: number;
  lastEventTimestampMs: number;
  wireLatencyMs: number;
  msgPerSec: number;
  workerProcessUs: number;
}

export interface PackedLadderFrame {
  header: LadderFrameHeader;
  rows: Float64Array;
  recentPrints: TimeSalesPrint[];
}

export interface LadderDisplayConfig {
  showDeltaCols: boolean;
  showTradeCols: boolean;
  showVapCol: boolean;
  showDepthBars: boolean;
  showGhostTrail: boolean;
  autoCenter: boolean;
  rowHeight: number;
  groupMult: number;
}
