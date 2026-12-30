/**
 * Shared quote and trade condition sanitization helpers for TS engine/providers (PLV-1, PLV-3).
 */
import type { RawTradeCondition } from '../types/market';

export const PRICE_EXCLUDED_TRADE_CONDITIONS = new Set<number>([
  2, 5, 7, 10, 12, 13, 20, 21, 22, 29, 30, 32, 33, 35, 37, 52, 53,
]);

export function isStubQuote(bp: number, ap: number): boolean {
  if (!Number.isFinite(bp) || !Number.isFinite(ap) || bp <= 0 || ap <= 0) return false;
  return (bp <= 0.01 && ap >= 100.0) || ap > bp * 100.0;
}

export function isCrossedOrStubQuote(bp: number | null, ap: number | null): boolean {
  if (bp === null || ap === null || bp <= 0 || ap <= 0) return false;
  if (!Number.isFinite(bp) || !Number.isFinite(ap)) return true;
  return bp > ap || isStubQuote(bp, ap);
}

export function isPriceExcludedTrade(conditions: RawTradeCondition[] | undefined): boolean {
  if (!Array.isArray(conditions) || conditions.length === 0) return false;
  for (let i = 0; i < conditions.length; i++) {
    if (PRICE_EXCLUDED_TRADE_CONDITIONS.has(Number(conditions[i]))) {
      return true;
    }
  }
  return false;
}
