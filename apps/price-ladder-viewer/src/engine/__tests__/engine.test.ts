import { describe, expect, it } from 'vitest';
import { OrderBookEngine } from '../OrderBookEngine';
import {
  buildMassiveSubscribeParams,
  getMassiveWsUrl,
  parseMassivePayload,
} from '../providers/massive';
import {
  ASSET_CLASS_OPTIONS,
  epochMsToZonedDateTime,
  formatCompactSize,
  formatPrice,
  formatShortTimeInZone,
  formatSize,
  formatTimestampMs,
  getExchangeLabel,
  getSupportedAssetClassOptions,
  getTimeZoneAbbrAt,
  inferInstrumentSpec,
  isValidTimeZone,
  priceToTick,
  tickToPrice,
  TIME_ZONE_OPTIONS,
  tradingDateForEpochMs,
  zonedDateTimeToEpochMs,
} from '../priceUtils';
import {
  IDLE_SLEEP_AFTER_MS,
  isIdleExpired,
  pauseMessageForReason,
} from '../idlePolicy';
import {
  PLAYBACK_SPEEDS,
  ROW_FLAG_BEST_ASK,
  ROW_FLAG_BEST_BID,
  ROW_FLAG_HIGH,
  ROW_FLAG_LAST_TRADE,
  ROW_FLAG_LOW,
  ROW_FLAG_OPEN,
  ROW_FLAG_POC,
  ROW_FLAG_VWAP,
  ROW_STRIDE,
} from '../../types/market';
import { parseConditionList, resolveTradeCondition } from '../tradeConditions';

describe('priceUtils cross-asset tick math & formatting', () => {
  it('avoids floating point drift for futures and equities ticks', () => {
    const esTick = priceToTick(6042.75, 0.25);
    expect(esTick).toBe(24171);
    expect(tickToPrice(esTick, 0.25)).toBe(6042.75);

    const eqTick = priceToTick(138.42, 0.01);
    expect(eqTick).toBe(13842);
    expect(tickToPrice(eqTick, 0.01)).toBe(138.42);
  });

  it('formats CME 10Y Treasury half-32nd prices authentically', () => {
    expect(formatPrice(110.5, 6, 'treasury32_half')).toBe("110'160");
    expect(formatPrice(110 + 16.5 / 32, 6, 'treasury32_half')).toBe("110'165");
    expect(formatPrice(110 + 31.5 / 32, 6, 'treasury32_half')).toBe("110'315");
  });

  it('formats millisecond print timestamps as HH:MM:SS.mmm in the chosen time zone', () => {
    const sample = Date.UTC(2026, 11, 23, 5, 0, 5, 42);
    expect(formatTimestampMs(sample, 'UTC')).toBe('05:00:05.042');
    expect(formatTimestampMs(sample, 'America/New_York')).toBe('00:00:05.042');
    expect(formatTimestampMs(sample, 'Asia/Tokyo')).toBe('14:00:05.042');
    expect(formatTimestampMs(0, 'UTC')).toBe('—');
    expect(formatTimestampMs(Number.NaN, 'UTC')).toBe('—');
  });

  it('infers asset classes across futures, equities, options, crypto, forex, indices, and bonds', () => {
    expect(inferInstrumentSpec('ESH7')).toMatchObject({ assetClass: 'futures', tickSize: 0.25 });
    expect(inferInstrumentSpec('NQZ6').tickSize).toBe(0.25);
    expect(inferInstrumentSpec('AAPL').assetClass).toBe('stocks');
    expect(inferInstrumentSpec('O:SPY261218C00600000').assetClass).toBe('options');
    expect(inferInstrumentSpec('BTC-USD').assetClass).toBe('crypto');
    expect(inferInstrumentSpec('SHIB-USD')).toMatchObject({
      assetClass: 'crypto',
      decimals: 6,
    });
    expect(inferInstrumentSpec('EUR-USD').assetClass).toBe('forex');
    expect(inferInstrumentSpec('I:SPX').assetClass).toBe('indices');
    expect(inferInstrumentSpec('US10Y').assetClass).toBe('bonds');
  });

  it('supports string venue labels and formats exact BID/ASK/QTY sizes vs compact VAP sizes', () => {
    expect(getExchangeLabel('binance', 'crypto')).toBe('BINANCE');
    expect(formatSize(0.25, 'stocks')).toBe('0.25');
    expect(formatSize(0.0042, 'crypto')).toBe('0.0042');
    expect(formatSize(10_000, 'stocks')).toBe('10,000');
    expect(formatSize(125_400, 'stocks')).toBe('125,400');
    expect(formatSize(999_999, 'stocks')).toBe('999,999');
    expect(formatSize(1_200_000, 'stocks')).toBe('1.2M');
    expect(formatSize(1_500_000_000, 'stocks')).toBe('1.5B');

    expect(formatCompactSize(9_999, 'stocks')).toBe('9,999');
    expect(formatCompactSize(10_000, 'stocks')).toBe('10.0K');
    expect(formatCompactSize(256_000, 'stocks')).toBe('256K');
    expect(formatCompactSize(1_200_000, 'stocks')).toBe('1.2M');
    expect(formatCompactSize(1_500_000_000, 'stocks')).toBe('1.5B');
  });
});

describe('massiveProvider adapter normalizer', () => {
  it('builds exact Massive subscription topics per asset class', () => {
    expect(buildMassiveSubscribeParams('stocks', ['AAPL', 'NVDA'])).toBe(
      'Q.AAPL,T.AAPL,Q.NVDA,T.NVDA'
    );
    expect(buildMassiveSubscribeParams('futures', ['ESH7'])).toBe('Q.ESH7,T.ESH7');
    expect(buildMassiveSubscribeParams('crypto', ['BTC-USD'])).toBe('XQ.BTC-USD,XT.BTC-USD');
    expect(buildMassiveSubscribeParams('forex', ['EUR-USD'])).toBe('C.EUR/USD');
  });

  it('resolves Massive realtime, delayed, and futures exchange cluster URLs', () => {
    expect(getMassiveWsUrl('stocks', 'massive-realtime')).toBe(
      'wss://socket.massive.com/stocks'
    );
    expect(getMassiveWsUrl('futures', 'massive-delayed')).toBe(
      'wss://delayed.massive.com/futures'
    );
    expect(getMassiveWsUrl('futures', 'massive-realtime', '', 'cme')).toBe(
      'wss://socket.massive.com/cme/futures'
    );
  });

  it('parses batched Massive Stocks, Futures, Crypto, and L2 payloads into unified events', () => {
    const raw = JSON.stringify([
      {
        ev: 'Q',
        sym: 'NVDA',
        bp: 138.41,
        bs: 400,
        bx: 12,
        ap: 138.42,
        as: 250,
        ax: 11,
        t: 1734103628360,
      },
      {
        ev: 'Q',
        sym: 'ESH7',
        bp: 6042.25,
        bs: 55,
        bt: 1734103628360,
        ap: 6042.5,
        as: 61,
        at: 1734103628355,
        t: 1734103628361,
      },
      {
        ev: 'T',
        sym: 'ESH7',
        p: 6042.5,
        s: 12,
        c: [14, 37],
        t: 1734103628362,
      },
      {
        ev: 'XT',
        pair: 'BTC-USD',
        p: 96420.5,
        s: 0.45,
        c: [2],
        x: 1,
        t: 1734103628363,
      },
      {
        ev: 'L2',
        sym: 'ESH7',
        snapshot: true,
        bids: [[6042.25, 50], [6042.0, 80]],
        asks: [[6042.5, 45], [6042.75, 90]],
        t: 1734103628364,
      },
    ]);

    const events = parseMassivePayload(raw, 1734103628370);
    expect(events).toHaveLength(5);
    expect(events[0].kind).toBe('quote');
    expect(events[1].kind).toBe('quote');
    expect(events[2]).toMatchObject({ kind: 'trade', symbol: 'ESH7', conditions: [14, 37] });
    expect(events[3]).toMatchObject({ kind: 'trade', symbol: 'BTC-USD', sideHint: 1 });
    expect(events[4]).toMatchObject({ kind: 'depth', symbol: 'ESH7', snapshot: true });
  });
});

describe('OrderBookEngine binary frame packing', () => {
  it('tracks L1 NBBO, touched ghost trail, VAP, and packs deterministic Float64Array rows', () => {
    const spec = inferInstrumentSpec('ESH7');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();

    engine.applyQuote({
      kind: 'quote',
      symbol: 'ESH7',
      bidPrice: 6042.25,
      bidSize: 40,
      askPrice: 6042.5,
      askSize: 35,
      bidExchange: 0,
      askExchange: 0,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });

    // Trade lifts the ask -> positive buy aggressor
    engine.applyTrade({
      kind: 'trade',
      symbol: 'ESH7',
      price: 6042.5,
      size: 15,
      exchange: 0,
      sideHint: 0,
      timestampMs: now + 5,
      exchangeTimestampMs: now + 5,
      receivedAtMs: now + 5,
    });

    // Bid moves up one tick, leaving 6042.25 as a ghost touched level
    engine.applyQuote({
      kind: 'quote',
      symbol: 'ESH7',
      bidPrice: 6042.5,
      bidSize: 22,
      askPrice: 6042.75,
      askSize: 30,
      bidExchange: 0,
      askExchange: 0,
      timestampMs: now + 10,
      exchangeTimestampMs: now + 10,
      receivedAtMs: now + 10,
    });

    const centerTick = priceToTick(6042.5, 0.25);
    const frame = engine.packFrame('test', centerTick, 11, now + 20, 1200, 18);

    expect(frame.header.bestBidPrice).toBe(6042.5);
    expect(frame.header.bestAskPrice).toBe(6042.75);
    expect(frame.header.hasFullSessionStats).toBe(false);
    expect(frame.header.openPrice).toBe(0);
    expect(frame.header.highPrice).toBe(0);
    expect(frame.header.lowPrice).toBe(0);
    expect(frame.header.vwap).toBe(0);
    expect(frame.header.totalVolume).toBe(0);
    expect(frame.header.lastSide).toBe(1);
    expect(frame.rows.length).toBe(11 * ROW_STRIDE);

    const sessionMask = ROW_FLAG_OPEN | ROW_FLAG_HIGH | ROW_FLAG_LOW;
    for (let i = 0; i < frame.header.rowCount; i++) {
      expect(frame.rows[i * ROW_STRIDE + 10] & sessionMask).toBe(0);
    }

    // Inspect center row (6042.50 = bestBid + lastTrade)
    const centerIdx = 5 * ROW_STRIDE;
    expect(frame.rows[centerIdx + 1]).toBe(6042.5);
    expect(frame.rows[centerIdx + 2]).toBe(22);
    expect(frame.rows[centerIdx + 6]).toBe(15); // vapBuy
    expect(frame.rows[centerIdx + 10] & ROW_FLAG_BEST_BID).not.toBe(0);
    expect(frame.rows[centerIdx + 10] & ROW_FLAG_LAST_TRADE).not.toBe(0);

    // Row above center (6042.75 = bestAsk)
    const askIdx = 4 * ROW_STRIDE;
    expect(frame.rows[askIdx + 1]).toBe(6042.75);
    expect(frame.rows[askIdx + 3]).toBe(30);
    expect(frame.rows[askIdx + 10] & ROW_FLAG_BEST_ASK).not.toBe(0);

    // Row below center (6042.25 = cleared previous bid, no ghost trail)
    const oldBidIdx = 6 * ROW_STRIDE;
    expect(frame.rows[oldBidIdx + 1]).toBe(6042.25);
    expect(frame.rows[oldBidIdx + 2]).toBe(0);
  });

  it('seeds session OHLC/VWAP, initial quote, and recent trades via applyBootstrap', () => {
    const spec = inferInstrumentSpec('SPY');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();

    engine.applyBootstrap({
      sessionComplete: true,
      session: {
        open: 599.1,
        high: 602.5,
        low: 598.4,
        volume: 12_500_000,
        vwap: 600.85,
      },
      quote: {
        kind: 'quote',
        symbol: 'SPY',
        bidPrice: 601.18,
        bidSize: 300,
        askPrice: 601.19,
        askSize: 400,
        bidExchange: 12,
        askExchange: 11,
        timestampMs: now - 100,
        exchangeTimestampMs: now - 100,
        receivedAtMs: now - 100,
      },
      trades: [
        {
          kind: 'trade',
          symbol: 'SPY',
          price: 601.18,
          size: 100,
          exchange: 12,
          sideHint: 0,
          timestampMs: now - 50,
          exchangeTimestampMs: now - 50,
          receivedAtMs: now - 50,
        },
        {
          kind: 'trade',
          symbol: 'SPY',
          price: 601.19,
          size: 250,
          exchange: 11,
          sideHint: 0,
          timestampMs: now - 20,
          exchangeTimestampMs: now - 20,
          receivedAtMs: now - 20,
        },
      ],
    });

    const centerTick = priceToTick(601.18, 0.01);
    const frame = engine.packFrame('spy', centerTick, 9, now, 50, 12);

    expect(frame.header.bestBidPrice).toBe(601.18);
    expect(frame.header.bestAskPrice).toBe(601.19);
    expect(frame.header.lastPrice).toBe(601.19);
    expect(frame.header.lastSize).toBe(250);
    expect(frame.header.lastSide).toBe(1);
    expect(frame.header.hasFullSessionStats).toBe(true);
    expect(frame.header.openPrice).toBe(599.1);
    expect(frame.header.highPrice).toBe(602.5);
    expect(frame.header.lowPrice).toBe(598.4);
    expect(frame.header.totalVolume).toBe(12_500_000);
    expect(frame.header.vwap).toBeCloseTo(600.85, 2);
    expect(frame.recentPrints).toHaveLength(2);
    expect(frame.recentPrints[0].price).toBe(601.19);
    expect(frame.recentPrints[0].side).toBe(1);
    expect(frame.recentPrints[1].side).toBe(-1);
  });

  it('gates O/H/L/VWAP/VOL and M flags when sessionComplete is false vs true', () => {
    const spec = inferInstrumentSpec('ESH7', 'futures');
    const now = Date.now();
    const sessionMask = ROW_FLAG_OPEN | ROW_FLAG_HIGH | ROW_FLAG_LOW;

    // 1. Partial live futures bootstrap (session: null, sessionComplete: false)
    const liveFut = new OrderBookEngine(spec);
    liveFut.applyBootstrap({
      sessionComplete: false,
      session: null,
      trades: [
        {
          kind: 'trade',
          symbol: 'ESH7',
          price: 6042.5,
          size: 10,
          exchange: 0,
          sideHint: 1,
          timestampMs: now,
          exchangeTimestampMs: now,
          receivedAtMs: now,
        },
      ],
    });
    const liveFrame = liveFut.packFrame('fut-live', priceToTick(6042.5, 0.25), 5, now + 5, 1, 5);
    expect(liveFrame.header.hasFullSessionStats).toBe(false);
    expect(liveFrame.header.openPrice).toBe(0);
    expect(liveFrame.header.highPrice).toBe(0);
    expect(liveFrame.header.lowPrice).toBe(0);
    expect(liveFrame.header.vwap).toBe(0);
    expect(liveFrame.header.totalVolume).toBe(0);
    for (let i = 0; i < liveFrame.header.rowCount; i++) {
      expect(liveFrame.rows[i * ROW_STRIDE + 10] & sessionMask).toBe(0);
    }

    // 2. Historical start-of-session bootstrap (session: null, sessionComplete: true)
    const histFut = new OrderBookEngine(spec);
    histFut.applyBootstrap({
      sessionComplete: true,
      session: null,
      trades: [],
    });
    histFut.applyTrade({
      kind: 'trade',
      symbol: 'ESH7',
      price: 6042.5,
      size: 10,
      exchange: 0,
      sideHint: 1,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    const histFrame = histFut.packFrame('fut-hist', priceToTick(6042.5, 0.25), 5, now + 5, 1, 5);
    expect(histFrame.header.hasFullSessionStats).toBe(true);
    expect(histFrame.header.openPrice).toBe(6042.5);
    expect(histFrame.header.highPrice).toBe(6042.5);
    expect(histFrame.header.lowPrice).toBe(6042.5);
    expect(histFrame.header.vwap).toBe(6042.5);
    expect(histFrame.header.totalVolume).toBe(10);
    const centerFlags = histFrame.rows[2 * ROW_STRIDE + 10];
    expect(centerFlags & sessionMask).toBe(sessionMask);
    expect(centerFlags & (ROW_FLAG_VWAP | ROW_FLAG_POC)).toBe(0);
  });

  it('tracks running cumAtPrice volume per price level on Time & Sales prints', () => {
    const spec = inferInstrumentSpec('SPY');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();

    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 601.19,
      size: 100,
      exchange: 12,
      sideHint: 1,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 601.18,
      size: 50,
      exchange: 11,
      sideHint: -1,
      timestampMs: now + 10,
      exchangeTimestampMs: now + 10,
      receivedAtMs: now + 10,
    });
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 601.19,
      size: 250,
      exchange: 12,
      sideHint: 1,
      timestampMs: now + 20,
      exchangeTimestampMs: now + 20,
      receivedAtMs: now + 20,
    });

    const centerTick = priceToTick(601.19, 0.01);
    const frame = engine.packFrame('spy', centerTick, 9, now + 30, 10, 5);
    expect(frame.recentPrints).toHaveLength(3);
    expect(frame.recentPrints[0]).toMatchObject({ price: 601.19, size: 250, cumAtPrice: 350 });
    expect(frame.recentPrints[1]).toMatchObject({ price: 601.18, size: 50, cumAtPrice: 50 });
    expect(frame.recentPrints[2]).toMatchObject({ price: 601.19, size: 100, cumAtPrice: 100 });
  });

  it('retains the 100 most recent prints in packFrame and drops older ones', () => {
    const spec = inferInstrumentSpec('SPY');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();

    for (let i = 1; i <= 120; i++) {
      engine.applyTrade({
        kind: 'trade',
        symbol: 'SPY',
        price: 600 + i * 0.01,
        size: i,
        exchange: 12,
        sideHint: 1,
        timestampMs: now + i,
        exchangeTimestampMs: now + i,
        receivedAtMs: now + i,
      });
    }

    const frame = engine.packFrame('spy', priceToTick(601, 0.01), 9, now + 200, 10, 5);
    expect(frame.recentPrints).toHaveLength(100);
    expect(frame.recentPrints[0].size).toBe(120);
    expect(frame.recentPrints[99].size).toBe(21);
  });
});

describe('idlePolicy', () => {
  it('expires idle timers at or after the 10-minute threshold', () => {
    const t0 = 1_000_000;
    expect(isIdleExpired(t0, t0 + IDLE_SLEEP_AFTER_MS - 1)).toBe(false);
    expect(isIdleExpired(t0, t0 + IDLE_SLEEP_AFTER_MS)).toBe(true);
    expect(isIdleExpired(t0, t0 + IDLE_SLEEP_AFTER_MS + 5_000)).toBe(true);
  });

  it('formats distinct pause messages for idle and hidden reasons', () => {
    expect(pauseMessageForReason('idle')).toBe('Paused (idle) — interact to resume');
    expect(pauseMessageForReason('hidden')).toBe('Paused while tab is hidden');
  });
});

describe('historical playback helpers & resetAll', () => {
  it('exposes the required playback speed options', () => {
    expect(PLAYBACK_SPEEDS).toEqual([0.1, 0.5, 1, 2, 5, 10]);
  });

  it('converts EST and EDT wall-clock date/times accurately to UTC epoch ms', () => {
    // Winter (EST = UTC-5): 2025-01-02 09:30:00 EST -> 2025-01-02T14:30:00Z
    const estMs = zonedDateTimeToEpochMs('2025-01-02', '09:30:00', 'America/New_York');
    expect(estMs).toBe(Date.parse('2025-01-02T14:30:00.000Z'));
    expect(epochMsToZonedDateTime(estMs!, 'America/New_York')).toEqual({
      date: '2025-01-02',
      time: '09:30:00',
      tzAbbr: 'EST',
    });
    expect(formatShortTimeInZone(estMs!, 'America/New_York')).toBe('09:30:00');

    // Summer (EDT = UTC-4): 2025-07-02 09:30:00 EDT -> 2025-07-02T13:30:00Z
    const edtMs = zonedDateTimeToEpochMs('2025-07-02', '09:30:00', 'America/New_York');
    expect(edtMs).toBe(Date.parse('2025-07-02T13:30:00.000Z'));
    expect(epochMsToZonedDateTime(edtMs!, 'America/New_York').tzAbbr).toBe('EDT');

    // Cross-midnight Tokyo conversion resolves back to the US SIP NY trading date
    const tokyo = epochMsToZonedDateTime(estMs!, 'Asia/Tokyo');
    expect(tokyo.date).toBe('2025-01-02');
    expect(tokyo.time).toBe('23:30:00');
    const lateUsMs = zonedDateTimeToEpochMs('2025-01-03', '00:30:00', 'Asia/Tokyo');
    expect(lateUsMs).toBe(Date.parse('2025-01-02T15:30:00.000Z'));
    expect(tradingDateForEpochMs(lateUsMs!)).toBe('2025-01-02');

    // Rejects invalid calendar rollover
    expect(zonedDateTimeToEpochMs('2025-02-30', '09:30:00', 'America/New_York')).toBeNull();
  });

  it('resetAll clears book depth, session stats, last trade, and prints', () => {
    const spec = inferInstrumentSpec('SPY');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();
    engine.applyQuote({
      kind: 'quote',
      symbol: 'SPY',
      bidPrice: 585.1,
      bidSize: 300,
      askPrice: 585.12,
      askSize: 400,
      bidExchange: 12,
      askExchange: 11,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 585.12,
      size: 100,
      exchange: 12,
      sideHint: 1,
      timestampMs: now + 10,
      exchangeTimestampMs: now + 10,
      receivedAtMs: now + 10,
    });
    expect(engine.totalVolume).toBe(100);
    expect(engine.bestBidTick).toBeGreaterThan(0);

    engine.resetAll();
    expect(engine.bestBidTick).toBe(-1);
    expect(engine.bestAskTick).toBe(-1);
    expect(engine.lastPrice).toBe(0);
    expect(engine.lastTick).toBe(-1);
    expect(engine.openPrice).toBe(0);
    expect(engine.highPrice).toBe(0);
    expect(engine.lowPrice).toBe(0);
    expect(engine.totalVolume).toBe(0);
    expect(engine.pocTick).toBe(-1);
    expect(engine.lastEventTimestampMs).toBe(0);
    const frame = engine.packFrame('spy', priceToTick(585, 0.01), 9, now + 20, 0, 0);
    expect(frame.recentPrints).toHaveLength(0);
  });

  it('validates every TIME_ZONE_OPTIONS entry is a valid IANA zone with DST abbreviations', () => {
    const winterMs = Date.parse('2025-01-15T14:30:00.000Z');
    const summerMs = Date.parse('2025-03-31T13:30:00.000Z');

    for (const opt of TIME_ZONE_OPTIONS) {
      expect(isValidTimeZone(opt.value), opt.label).toBe(true);
      expect(getTimeZoneAbbrAt(winterMs, opt.value), `${opt.label} winter`).toBeTruthy();
      expect(getTimeZoneAbbrAt(summerMs, opt.value), `${opt.label} summer`).toBeTruthy();
    }

    const frankfurt = TIME_ZONE_OPTIONS.find((opt) => opt.value === 'Europe/Berlin');
    expect(frankfurt?.label).toContain('Frankfurt');
    expect(getTimeZoneAbbrAt(winterMs, frankfurt?.value ?? '')).toBe('GMT+1');
    expect(getTimeZoneAbbrAt(summerMs, frankfurt?.value ?? '')).toBe('GMT+2');

    expect(TIME_ZONE_OPTIONS.some((opt) => opt.value === 'Asia/Hong_Kong')).toBe(true);
    expect(TIME_ZONE_OPTIONS.some((opt) => opt.value === 'Asia/Singapore')).toBe(false);
    expect(TIME_ZONE_OPTIONS.map((opt) => opt.value)).toEqual([
      'America/New_York',
      'America/Chicago',
      'America/Los_Angeles',
      'UTC',
      'Europe/London',
      'Europe/Berlin',
      'Asia/Tokyo',
      'Asia/Hong_Kong',
      'Australia/Sydney',
    ]);
  });

  it('seeds causal sessionVap with zero double-counting and merges live backfill into VAP/POC/prints', () => {
    const spec = inferInstrumentSpec('SPY');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();

    // Historical bootstrap: 3-tuple sessionVap already includes the 100 shares at 585.00 replayed in trades.
    // Replayed trade has sideHint: 1 (buy), while authoritative causal sessionVap says 120 buy / 130 sell:
    // reconciliation preserves exact causal [120, 130] split with zero double-counting.
    engine.applyBootstrap({
      sessionComplete: true,
      vapComplete: true,
      sessionVap: [
        [584.99, 300, 200],
        [585.0, 120, 130],
      ],
      trades: [
        {
          kind: 'trade',
          symbol: 'SPY',
          price: 585.0,
          size: 100,
          exchange: 12,
          sideHint: 1,
          timestampMs: now,
          exchangeTimestampMs: now,
          receivedAtMs: now,
        },
      ],
    });

    const frame1 = engine.packFrame('spy', priceToTick(585.0, 0.01), 5, now + 10, 10, 5);
    expect(frame1.header.hasFullSessionVap).toBe(true);
    expect(frame1.header.vapBackfilling).toBe(false);
    expect(frame1.header.pocTick).toBe(priceToTick(584.99, 0.01));
    expect(frame1.header.pocVolume).toBe(500);
    const row585 = 2 * ROW_STRIDE;
    expect(frame1.rows[row585 + 6]).toBe(120); // vapBuy
    expect(frame1.rows[row585 + 7]).toBe(130); // vapSell
    expect(frame1.rows[row585 + 8]).toBe(0); // vapBase
    for (let i = 0; i < frame1.header.rowCount; i++) {
      expect(frame1.rows[i * ROW_STRIDE + 10] & ROW_FLAG_POC).toBe(0);
    }
    expect(frame1.recentPrints[0].cumAtPrice).toBe(250);

    // Live 3-tuple backfill merge: adds 600 buy / 300 sell at 585.00 and flips POC to 585.00 (1150 total)
    engine.setVapBackfilling(true);
    expect(engine.vapBackfilling).toBe(true);
    engine.mergeSessionVap([[585.0, 600, 300]], true);
    const frame2 = engine.packFrame('spy', priceToTick(585.0, 0.01), 5, now + 20, 10, 5);
    expect(frame2.header.vapBackfilling).toBe(false);
    expect(frame2.header.hasFullSessionVap).toBe(true);
    expect(frame2.header.pocTick).toBe(priceToTick(585.0, 0.01));
    expect(frame2.header.pocVolume).toBe(1150);
    expect(frame2.rows[row585 + 6]).toBe(720);
    expect(frame2.rows[row585 + 7]).toBe(430);
    expect(frame2.rows[row585 + 8]).toBe(0);
    expect(frame2.recentPrints[0].cumAtPrice).toBe(1150);
    for (let i = 0; i < frame2.header.rowCount; i++) {
      expect(frame2.rows[i * ROW_STRIDE + 10] & ROW_FLAG_POC).toBe(0);
    }

    // Backward-compatible legacy 2-tuple merge deposits into vapBase without disturbing buy/sell split
    engine.mergeSessionVap([[585.0, 50]], true);
    const frame3 = engine.packFrame('spy', priceToTick(585.0, 0.01), 5, now + 30, 10, 5);
    expect(frame3.rows[row585 + 6]).toBe(720);
    expect(frame3.rows[row585 + 7]).toBe(430);
    expect(frame3.rows[row585 + 8]).toBe(50);
    expect(frame3.header.pocVolume).toBe(1200);
    expect(frame3.recentPrints[0].cumAtPrice).toBe(1200);

    // Partial session (vapComplete: false) must NOT emit ROW_FLAG_POC while live backfill is incomplete
    const partial = new OrderBookEngine(spec);
    partial.applyBootstrap({
      sessionComplete: true,
      vapComplete: false,
      trades: [
        {
          kind: 'trade',
          symbol: 'SPY',
          price: 585.0,
          size: 100,
          exchange: 12,
          sideHint: 1,
          timestampMs: now,
          exchangeTimestampMs: now,
          receivedAtMs: now,
        },
      ],
    });
    const partialFrame = partial.packFrame('spy', priceToTick(585.0, 0.01), 5, now + 10, 10, 5);
    expect(partialFrame.header.hasFullSessionVap).toBe(false);
    for (let i = 0; i < partialFrame.header.rowCount; i++) {
      expect(partialFrame.rows[i * ROW_STRIDE + 10] & ROW_FLAG_POC).toBe(0);
    }

    // Legacy 2-tuple applyBootstrap also works seamlessly
    const legacy = new OrderBookEngine(spec);
    legacy.applyBootstrap({
      sessionComplete: true,
      vapComplete: true,
      sessionVap: [[585.0, 400]],
      trades: [
        {
          kind: 'trade',
          symbol: 'SPY',
          price: 585.0,
          size: 100,
          exchange: 12,
          sideHint: 0,
          timestampMs: now,
          exchangeTimestampMs: now,
          receivedAtMs: now,
        },
      ],
    });
    const legacyFrame = legacy.packFrame('spy', priceToTick(585.0, 0.01), 5, now + 10, 10, 5);
    expect(legacyFrame.rows[row585 + 6]).toBe(50); // neutral 50/50 split on unknown-side trade
    expect(legacyFrame.rows[row585 + 7]).toBe(50);
    expect(legacyFrame.rows[row585 + 8]).toBe(300);
    for (let i = 0; i < legacyFrame.header.rowCount; i++) {
      expect(legacyFrame.rows[i * ROW_STRIDE + 10] & ROW_FLAG_POC).toBe(0);
    }
    expect(legacyFrame.recentPrints[0].cumAtPrice).toBe(400);
  });
});

describe('tradeConditions parser & cross-asset COND resolver', () => {
  it('normalizes array and comma-separated condition strings without empty allocations', () => {
    expect(parseConditionList(undefined)).toBeUndefined();
    expect(parseConditionList('')).toBeUndefined();
    expect(parseConditionList('   ')).toBeUndefined();
    expect(parseConditionList([])).toBeUndefined();
    expect(parseConditionList('14,37')).toEqual([14, 37]);
    expect(parseConditionList([12, ' 37 ', 'blk'])).toEqual([12, 37, 'BLK']);
    expect(parseConditionList('EFRP, tas')).toEqual(['EFRP', 'TAS']);
  });

  it('classifies equity SIP condition precedence, TRF dark/block heuristics, and ignores SSR state codes', () => {
    // Regular lit round-lot stays blank
    expect(resolveTradeCondition('stocks', undefined, 12, 100)).toMatchObject({
      label: '',
      tone: 'regular',
      isNonNbbo: false,
    });

    // SSR / financial status codes are ignored
    expect(resolveTradeCondition('stocks', [60], 12, 100)).toMatchObject({
      label: '',
      tone: 'regular',
      isNonNbbo: false,
    });

    // ISO + ODD prioritizes ISO and keeps both descriptions in tooltip
    const isoOdd = resolveTradeCondition('stocks', [14, 37], 12, 50);
    expect(isoOdd).toMatchObject({ label: 'ISO', tone: 'sweep', isNonNbbo: false });
    expect(isoOdd.tooltip).toContain('Intermarket Sweep');
    expect(isoOdd.tooltip).toContain('Odd Lot');

    // Non-NBBO precedence
    expect(resolveTradeCondition('stocks', [22, 37], 12, 100)).toMatchObject({
      label: 'PRP',
      tone: 'offtape',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('stocks', [2, 12], 12, 500)).toMatchObject({
      label: 'AVG',
      tone: 'offtape',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('stocks', [53, 37], 4, 250)).toMatchObject({
      label: 'QCT',
      tone: 'block',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('stocks', [16], 10, 50_000)).toMatchObject({
      label: 'OPEN',
      tone: 'auction',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('stocks', [15], 12, 80_000)).toMatchObject({
      label: 'CLS',
      tone: 'auction',
      isNonNbbo: true,
    });

    // TRF heuristics
    expect(resolveTradeCondition('stocks', undefined, 4, 15_000)).toMatchObject({
      label: 'BLK',
      tone: 'block',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('stocks', undefined, 4, 200)).toMatchObject({
      label: 'DRK',
      tone: 'dark',
      isNonNbbo: true,
    });
    const trfOdd = resolveTradeCondition('stocks', [37], 4, 25);
    expect(trfOdd).toMatchObject({ label: 'ODD', tone: 'odd', isNonNbbo: false });
    expect(trfOdd.tooltip).toContain('Off-Exchange / TRF');
  });

  it('supports futures and options canonical tags while ignoring raw crypto side flags', () => {
    expect(resolveTradeCondition('futures', undefined, 0, 5)).toMatchObject({
      label: '',
      tone: 'regular',
      isNonNbbo: false,
      tooltip: 'Regular electronic trade',
    });
    expect(resolveTradeCondition('futures', ['BLK'], 0, 100)).toMatchObject({
      label: 'BLK',
      tone: 'block',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('futures', ['EFRP'], 0, 50)).toMatchObject({
      label: 'EFRP',
      tone: 'block',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('futures', ['TAS'], 0, 20)).toMatchObject({
      label: 'TAS',
      tone: 'offtape',
      isNonNbbo: true,
    });
    expect(resolveTradeCondition('futures', ['IMP'], 0, 2)).toMatchObject({
      label: 'IMP',
      tone: 'implied',
      isNonNbbo: false,
    });
    expect(resolveTradeCondition('options', [219], 0, 10)).toMatchObject({
      label: 'ISO',
      tone: 'sweep',
      isNonNbbo: false,
    });
    // Raw crypto numeric flags (1=sell, 2=buy) must not map to equity Average Price / Acquisition
    expect(resolveTradeCondition('crypto', [2], 1, 0.5)).toMatchObject({
      label: '',
      tone: 'regular',
      isNonNbbo: false,
    });
  });

  it('preserves trade conditions on OrderBookEngine recentPrints', () => {
    const spec = inferInstrumentSpec('SPY', 'stocks');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 600.01,
      size: 100,
      exchange: 12,
      sideHint: 1,
      conditions: [14, 37],
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    const frame = engine.packFrame('spy', priceToTick(600.01, 0.01), 5, now + 5, 1, 1);
    expect(frame.recentPrints[0].conditions).toEqual([14, 37]);
  });
});

describe('Wave 3 trading-domain fixes', () => {
  it('scales US equities WS quote sizes by 100 and keeps FX sizes at 0', () => {
    const stockEvents = parseMassivePayload(
      JSON.stringify([{ ev: 'Q', sym: 'SPY', bp: 600.0, bs: 3, ap: 600.01, as: 5, t: 1734103628360 }]),
      1734103628370,
      'stocks'
    );
    expect(stockEvents[0]).toMatchObject({
      kind: 'quote',
      bidSize: 300,
      askSize: 500,
    });

    const fxEvents = parseMassivePayload(
      JSON.stringify([{ ev: 'C', p: 'EUR/USD', b: 1.05, a: 1.0501, t: 1734103628360 }]),
      1734103628370,
      'forex'
    );
    expect(fxEvents[0]).toMatchObject({
      kind: 'quote',
      bidSize: 0,
      askSize: 0,
    });
  });

  it('clears crossed or excluded stock quotes, preserves CTA tag 81, and drops BASE_EXCLUDED trades', () => {
    const events = parseMassivePayload(
      JSON.stringify([
        { ev: 'Q', sym: 'SPY', bp: 601.0, bs: 2, ap: 600.0, as: 3, t: 1734103628360 },
        { ev: 'Q', sym: 'SPY', bp: 600.0, bs: 2, ap: 600.1, as: 3, c: [14], t: 1734103628361 },
        { ev: 'T', sym: 'SPY', p: 600.05, s: 100, c: [15], t: 1734103628362 },
        { ev: 'T', sym: 'SPY', p: 600.05, s: 100, c: [44], t: 1734103628363 },
        { ev: 'T', sym: 'SPY', p: 600.05, s: 100, c: [37], t: 1734103628364 },
        { ev: 'Q', sym: 'JPM', bp: 240.1, bs: 6, ap: 240.2, as: 4, c: [1, 81], t: 1734103628365 },
      ]),
      1734103628370,
      'stocks'
    );
    expect(events).toHaveLength(4);
    expect(events[0]).toMatchObject({ kind: 'quote', bidPrice: null, askPrice: null, bidSize: 0, askSize: 0 });
    expect(events[1]).toMatchObject({ kind: 'quote', bidPrice: null, askPrice: null, bidSize: 0, askSize: 0 });
    expect(events[2]).toMatchObject({ kind: 'trade', price: 600.05, size: 100, conditions: [37] });
    expect(events[3]).toMatchObject({ kind: 'quote', symbol: 'JPM', bidPrice: 240.1, askPrice: 240.2, bidSize: 600, askSize: 400 });
  });

  it('classifies inside-spread trades using the Lee-Ready midpoint rule', () => {
    const spec = inferInstrumentSpec('SPY', 'stocks');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();
    engine.applyQuote({
      kind: 'quote',
      symbol: 'SPY',
      bidPrice: 100.0,
      bidSize: 100,
      askPrice: 100.1,
      askSize: 100,
      bidExchange: 12,
      askExchange: 12,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });

    // Above midpoint (100.05) -> buy (+1)
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 100.07,
      size: 10,
      exchange: 12,
      sideHint: 0,
      timestampMs: now + 1,
      exchangeTimestampMs: now + 1,
      receivedAtMs: now + 1,
    });
    expect(engine.lastSide).toBe(1);

    // Below midpoint (100.05) -> sell (-1)
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 100.03,
      size: 10,
      exchange: 12,
      sideHint: 0,
      timestampMs: now + 2,
      exchangeTimestampMs: now + 2,
      receivedAtMs: now + 2,
    });
    expect(engine.lastSide).toBe(-1);

    // Exactly at midpoint (100.05) -> tick rule vs prev 100.03 -> uptick (+1)
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 100.05,
      size: 10,
      exchange: 12,
      sideHint: 0,
      timestampMs: now + 3,
      exchangeTimestampMs: now + 3,
      receivedAtMs: now + 3,
    });
    expect(engine.lastSide).toBe(1);
  });

  it('emits zero for removed quote and trade flash slots', () => {
    const spec = inferInstrumentSpec('SPY', 'stocks');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();
    engine.applyQuote({
      kind: 'quote',
      symbol: 'SPY',
      bidPrice: 100.0,
      bidSize: 100,
      askPrice: 100.01,
      askSize: 100,
      bidExchange: 12,
      askExchange: 12,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    engine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 100.01,
      size: 50,
      exchange: 12,
      sideHint: 0,
      timestampMs: now + 5,
      exchangeTimestampMs: now + 5,
      receivedAtMs: now + 5,
    });
    const frame = engine.packFrame('spy', priceToTick(100.01, 0.01), 5, now + 10, 1, 1);
    for (let i = 0; i < frame.header.rowCount; i++) {
      const base = i * ROW_STRIDE;
      expect(frame.rows[base + 9]).toBe(0);
      expect(frame.rows[base + 11]).toBe(0);
    }
  });
});

describe('getSupportedAssetClassOptions', () => {
  it('returns only supported equities for Massive Live and Historical, and all clean options for custom-ws', () => {
    expect(getSupportedAssetClassOptions('historical', 'massive-realtime').map((o) => o.value)).toEqual([
      'stocks',
    ]);
    expect(getSupportedAssetClassOptions('live', 'massive-realtime').map((o) => o.value)).toEqual([
      'stocks',
    ]);
    expect(getSupportedAssetClassOptions('live', 'massive-delayed').map((o) => o.value)).toEqual([
      'stocks',
    ]);
    expect(getSupportedAssetClassOptions('live', 'massive-realtime')[0].shortLabel).toBe('Eq');

    const custom = getSupportedAssetClassOptions('live', 'custom-ws');
    expect(custom).toEqual(ASSET_CLASS_OPTIONS);
    expect(custom).toHaveLength(7);
    for (const opt of custom) {
      expect(opt.shortLabel).not.toMatch(/[()]/);
    }
  });

  it('carries over treasury32_quarter when rounded quarter equals 4', () => {
    expect(formatPrice(110 + 5.95 / 32, 6, 'treasury32_quarter')).toBe("110'060");
    expect(formatPrice(110 + 31.95 / 32, 6, 'treasury32_quarter')).toBe("111'000");
  });

  it('clears previous best bid and ask when a quote reports null or zero price/size', () => {
    const spec = inferInstrumentSpec('SPY', 'stocks');
    const engine = new OrderBookEngine(spec);
    const now = Date.now();

    engine.applyQuote({
      kind: 'quote',
      symbol: 'SPY',
      bidPrice: 500.0,
      bidSize: 100,
      askPrice: 500.05,
      askSize: 200,
      bidExchange: 1,
      askExchange: 2,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    expect(engine.bestBidTick).toBeGreaterThanOrEqual(0);
    expect(engine.bestAskTick).toBeGreaterThanOrEqual(0);

    engine.applyQuote({
      kind: 'quote',
      symbol: 'SPY',
      bidPrice: null,
      bidSize: 0,
      askPrice: 0,
      askSize: 0,
      bidExchange: 1,
      askExchange: 2,
      timestampMs: now + 100,
      exchangeTimestampMs: now + 100,
      receivedAtMs: now + 100,
    });
    expect(engine.bestBidTick).toBe(-1);
    expect(engine.bestAskTick).toBe(-1);
    const frame = engine.packFrame('clear-test', priceToTick(500.0, 0.01), 5, now + 200, 1, 5);
    expect(frame.header.bestBidSize).toBe(0);
    expect(frame.header.bestAskSize).toBe(0);
  });

  it('classifies sub-penny midpoint trades on raw price, accepts forex zero-size BBO, and resets notionalSum when vwap missing', () => {
    const now = Date.now();
    const eqEngine = new OrderBookEngine(inferInstrumentSpec('SPY', 'stocks'));
    eqEngine.applyQuote({
      kind: 'quote',
      symbol: 'SPY',
      bidPrice: 100.0,
      bidSize: 100,
      askPrice: 100.01,
      askSize: 100,
      bidExchange: 1,
      askExchange: 1,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    eqEngine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 100.004,
      size: 50,
      sideHint: 0,
      exchange: 1,
      timestampMs: now + 1,
      exchangeTimestampMs: now + 1,
      receivedAtMs: now + 1,
    });
    // Raw price 100.004 < midpoint 100.005 -> sell (-1), not rounded down/up by tick.
    expect(eqEngine.lastSide).toBe(-1);

    // Bootstrap with larger volume and missing vwap clears stale notionalSum and disables VWAP.
    eqEngine.applyBootstrap({
      sessionComplete: true,
      session: { volume: 10_000 },
      trades: [],
    });
    expect(eqEngine.totalVolume).toBe(10_000);
    expect(eqEngine.notionalSum).toBe(0);
    expect(eqEngine.hasValidVwap).toBe(false);
    eqEngine.applyTrade({
      kind: 'trade',
      symbol: 'SPY',
      price: 100.0,
      size: 50,
      sideHint: 1,
      exchange: 1,
      timestampMs: now + 2,
      exchangeTimestampMs: now + 2,
      receivedAtMs: now + 2,
    });
    expect(eqEngine.packFrame('vwap-test', priceToTick(100.0, 0.01), 5, now + 3, 1, 1).header.vwap).toBe(0);

    // Forex accepts price-only zero-size BBO.
    const fxEngine = new OrderBookEngine(inferInstrumentSpec('EUR/USD', 'forex'));
    fxEngine.applyQuote({
      kind: 'quote',
      symbol: 'EUR/USD',
      bidPrice: 1.085,
      bidSize: 0,
      askPrice: 1.0852,
      askSize: 0,
      bidExchange: 1,
      askExchange: 1,
      timestampMs: now,
      exchangeTimestampMs: now,
      receivedAtMs: now,
    });
    expect(fxEngine.bestBidPrice).toBeCloseTo(1.085, 6);
    expect(fxEngine.bestAskPrice).toBeCloseTo(1.0852, 6);
  });

  it('preserves FeedHub chunk listeners across unregisterLadder until explicit unsubscribe', async () => {
    const { feedHub } = await import('../FeedHub');
    const hub = feedHub as unknown as {
      worker: { postMessage: () => void; onmessage: ((ev: unknown) => void) | null } | null;
      chunkListeners: Map<string, (fromNs: string) => void>;
    };
    const origWorker = hub.worker;
    const posted: unknown[] = [];
    hub.worker = {
      postMessage: () => {
        posted.push(true);
      },
      onmessage: null,
    };
    try {
      const calls: string[] = [];
      const unsub = feedHub.subscribeHistoricalNeedChunk('L1', (ns) => calls.push(ns));
      feedHub.unregisterLadder('L1');
      expect(hub.chunkListeners.has('L1')).toBe(true);
      unsub();
      expect(hub.chunkListeners.has('L1')).toBe(false);
    } finally {
      hub.worker = origWorker;
    }
  });
});

