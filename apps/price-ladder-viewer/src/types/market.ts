export type KnownAssetClass =
  | 'stocks'
  | 'futures'
  | 'options'
  | 'crypto'
  | 'forex'
  | 'bonds'
  | 'indices';

export type AssetClass = KnownAssetClass | (string & {});

export type PriceFormat = 'decimal' | 'treasury32' | 'treasury32_half' | 'treasury32_quarter';

export type AppMode = 'live' | 'historical';

export type PlaybackSpeed = 0.1 | 0.5 | 1 | 2 | 5 | 10;

export const PLAYBACK_SPEEDS: readonly PlaybackSpeed[] = [0.1, 0.5, 1, 2, 5, 10];

export type VapTuple = [number, number, number] | [number, number];

export type FeedSourceMode = 'massive-realtime' | 'massive-delayed' | 'custom-ws';

export type ConnectionRoute = 'relay' | 'direct';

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

export interface FeedConnectionConfig {
  mode: FeedSourceMode;
  route: ConnectionRoute;
  apiKey: string;
  customWsUrl: string;
  futuresExchange: '' | 'cme' | 'cbot' | 'comex' | 'nymex';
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

export type RawTradeCondition = number | string;

export type TradeConditionTone =
  | 'regular'
  | 'sweep'
  | 'odd'
  | 'extended'
  | 'dark'
  | 'block'
  | 'auction'
  | 'implied'
  | 'offtape';

export interface NormalizedTrade {
  kind: 'trade';
  symbol: string;
  price: number;
  size: number;
  exchange: number;
  /** 1 = buy aggressor, -1 = sell aggressor, 0 = unknown (inferred via Lee-Ready quote rule) */
  sideHint: -1 | 0 | 1;
  conditions?: RawTradeCondition[];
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
  cumAtPrice: number;
  side: -1 | 0 | 1;
  conditions?: RawTradeCondition[];
  timestampMs: number;
  exchange: number;
}

/**
 * Stride (number of float64 slots) per price row in the packed frame buffer.
 * Row layout (12 float64 values = 96 bytes per row):
 *  0: tick (integer tick index of grouped row)
 *  1: price (float64 price)
 *  2: bidSize (active resting bid size)
 *  3: askSize (active resting ask size)
 *  4: bidOrders (order count / venue count)
 *  5: askOrders (order count / venue count)
 *  6: vapBuy (session buy-aggressor volume at price)
 *  7: vapSell (session sell-aggressor volume at price)
 *  8: vapBase (backfilled / causal session baseline volume at price)
 *  9: reserved (0)
 * 10: flags bitmask (1=bestBid, 2=bestAsk, 4=lastTrade, 8=poc, 16=high, 32=low, 64=vwap, 128=open, 256=ghostBid, 512=ghostAsk)
 * 11: flashIntensity (-1..+1: >0 bid/buy flash, <0 ask/sell flash, magnitude decays)
 */
export const ROW_STRIDE = 12;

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
  hasFullSessionStats: boolean;
  hasFullSessionVap: boolean;
  vapBackfilling: boolean;
  pocTick: number;
  pocVolume: number;
  totalVolume: number;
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
  showVapCol: boolean;
  showDepthBars: boolean;
  showGhostTrail: boolean;
  autoCenter: boolean;
  rowHeight: number;
  groupMult: number;
}

export interface HistoricalQuoteEvent {
  k: 'q';
  t: number;
  bp: number;
  bs: number;
  ap: number;
  as: number;
  bx: number;
  ax: number;
}

export interface HistoricalTradeEvent {
  k: 't';
  t: number;
  p: number;
  s: number;
  x: number;
  c?: string | RawTradeCondition[];
}

export type HistoricalEvent = HistoricalQuoteEvent | HistoricalTradeEvent;

export interface HistoricalChunkPayload {
  fromNs: string;
  nextFromNs: string | null;
  hasMore: boolean;
  events: HistoricalEvent[];
}

export interface HistoricalAvailability {
  ok: boolean;
  dates: string[];
  minDate: string | null;
  maxDate: string | null;
  assetClasses: string[];
  storageConfigured: boolean;
}

export interface HistoricalValidationResult {
  ok: boolean;
  valid: boolean;
  reason?:
    | 'unsupported_asset_class'
    | 'invalid_symbol'
    | 'date_unavailable'
    | 'invalid_time'
    | 'symbol_not_found'
    | 'incomplete_data'
    | 'time_out_of_range';
  message?: string;
  symbol?: string;
  date?: string;
  minDate?: string | null;
  maxDate?: string | null;
  startTimeMs?: number;
  minTimestampMs?: number;
  maxTimestampMs?: number;
  quoteCount?: number;
  tradeCount?: number;
}

export interface HistoricalPlaybackState {
  playing: boolean;
  speed: PlaybackSpeed;
  currentTimeMs: number;
  eof: boolean;
}
