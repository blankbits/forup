import { describe, expect, it } from 'vitest';
// @ts-expect-error ESM JS helper tested directly
import { isValidQuotePair } from '../../../quoteSanitizer.js';
import { inferInstrumentSpec } from '../priceUtils';
import { OrderBookEngine } from '../OrderBookEngine';
import { parseMassivePayload } from '../providers/massive';

describe('Audit 3 price-ladder-viewer fixes (PLV-1, PLV-3, PLV-4)', () => {
  it('filters stub and crossed quotes across sanitizer, provider, and OrderBookEngine (PLV-1)', () => {
    expect(isValidQuotePair(0.01, 100.0)).toBe(false);
    expect(isValidQuotePair(1.0, 200.0)).toBe(false);
    expect(isValidQuotePair(100.5, 100.0)).toBe(false);
    expect(isValidQuotePair(100.0, 100.05)).toBe(true);

    // Crossed crypto & forex quotes dropped
    const raw = JSON.stringify([
      { ev: 'XQ', pair: 'BTC-USD', bp: 100001, ap: 100000, bs: 1, as: 1, t: 1000 },
      { ev: 'C', p: 'EUR/USD', b: 1.11, a: 1.1, t: 1000 },
    ]);
    expect(parseMassivePayload(raw, 1000, 'crypto')).toHaveLength(0);
    expect(parseMassivePayload(raw, 1000, 'forex')).toHaveLength(0);

    // OrderBookEngine clears stale L1 levels when a stub/crossed quote arrives
    const engine = new OrderBookEngine(inferInstrumentSpec('AAPL'));
    engine.applyQuote({
      kind: 'quote',
      symbol: 'AAPL',
      bidPrice: 100.0,
      bidSize: 100,
      askPrice: 100.1,
      askSize: 100,
      bidExchange: 1,
      askExchange: 1,
      timestampMs: 1000,
      exchangeTimestampMs: 1000,
      receivedAtMs: 1000,
    });
    expect(engine.bestBidPrice).toBe(100.0);
    engine.applyQuote({
      kind: 'quote',
      symbol: 'AAPL',
      bidPrice: 0.01,
      bidSize: 100,
      askPrice: 100.0,
      askSize: 100,
      bidExchange: 1,
      askExchange: 1,
      timestampMs: 2000,
      exchangeTimestampMs: 2000,
      receivedAtMs: 2000,
    });
    expect(engine.bestBidPrice).toBe(0);
    expect(engine.bestAskPrice).toBe(0);
  });

  it('excludes price-excluded trade conditions from session O/H/L while keeping volume (PLV-3)', () => {
    const engine = new OrderBookEngine(inferInstrumentSpec('AAPL'));
    engine.applyTrade({
      kind: 'trade',
      symbol: 'AAPL',
      price: 100.0,
      size: 100,
      exchange: 1,
      sideHint: 1,
      timestampMs: 1000,
      exchangeTimestampMs: 1000,
      receivedAtMs: 1000,
    });
    // Odd-lot print (cond=37) at extreme price must NOT update high/low
    engine.applyTrade({
      kind: 'trade',
      symbol: 'AAPL',
      price: 150.0,
      size: 10,
      exchange: 1,
      sideHint: 1,
      conditions: [37],
      timestampMs: 2000,
      exchangeTimestampMs: 2000,
      receivedAtMs: 2000,
    });
    expect(engine.highPrice).toBe(100.0);
    expect(engine.lowPrice).toBe(100.0);
    expect(engine.totalVolume).toBe(110);
  });

  it('uses tick rule at exact locked price while keeping strictly above/below classifications (PLV-4)', () => {
    const engine = new OrderBookEngine(inferInstrumentSpec('AAPL'));
    // Prime lastPrice=99.90, lastSide=-1
    engine.applyTrade({
      kind: 'trade',
      symbol: 'AAPL',
      price: 99.9,
      size: 100,
      exchange: 1,
      sideHint: -1,
      timestampMs: 1000,
      exchangeTimestampMs: 1000,
      receivedAtMs: 1000,
    });
    engine.applyQuote({
      kind: 'quote',
      symbol: 'AAPL',
      bidPrice: 100.0,
      bidSize: 100,
      askPrice: 100.0,
      askSize: 100,
      bidExchange: 1,
      askExchange: 1,
      timestampMs: 2000,
      exchangeTimestampMs: 2000,
      receivedAtMs: 2000,
    });
    // At exact locked price 100.0 > lastPrice 99.9 -> tick rule +1
    engine.applyTrade({
      kind: 'trade',
      symbol: 'AAPL',
      price: 100.0,
      size: 50,
      exchange: 1,
      sideHint: 0,
      timestampMs: 3000,
      exchangeTimestampMs: 3000,
      receivedAtMs: 3000,
    });
    expect(engine.lastSide).toBe(1);
    // Repeat at 100.0 -> zero tick preserves +1; drop to 99.95 -> strictly below locked bid -> -1
    engine.applyTrade({
      kind: 'trade',
      symbol: 'AAPL',
      price: 99.95,
      size: 50,
      exchange: 1,
      sideHint: 0,
      timestampMs: 4000,
      exchangeTimestampMs: 4000,
      receivedAtMs: 4000,
    });
    expect(engine.lastSide).toBe(-1);
  });
});
