/**
 * FIGI-scoped split resolution helpers for `price-chart` (PC-2, PC-3).
 */

export function resolveMemberFigiAtDate(intervals, dateStr, allowFallback = true) {
  if (!intervals || intervals.length === 0) return null;
  for (let i = 0; i < intervals.length; i++) {
    const iv = intervals[i];
    if (iv.validFrom <= dateStr && (iv.validTo === null || dateStr < iv.validTo)) {
      return iv.figi;
    }
  }
  if (!allowFallback) return null;
  let fallback = null;
  for (let i = 0; i < intervals.length; i++) {
    const iv = intervals[i];
    if (iv.validFrom <= dateStr) {
      fallback = iv.figi;
    }
  }
  return fallback;
}

function resolveReusedTarget(intervals, dateStr) {
  let targetIdx = -1;
  for (let i = 0; i < intervals.length; i++) {
    const iv = intervals[i];
    if (iv.validFrom <= dateStr && (iv.validTo === null || dateStr < iv.validTo)) {
      targetIdx = i;
      break;
    }
    if (
      i > 0 &&
      intervals[i - 1].validTo !== null &&
      intervals[i - 1].validTo <= dateStr &&
      dateStr < iv.validFrom
    ) {
      targetIdx = i;
      break;
    }
  }
  if (targetIdx < 0) return null;
  const figi = intervals[targetIdx].figi;
  let minDate = null;
  for (let j = targetIdx - 1; j >= 0; j--) {
    if (intervals[j].figi !== figi && intervals[j].validTo !== null) {
      if (minDate === null || intervals[j].validTo > minDate) minDate = intervals[j].validTo;
      break;
    }
  }
  let maxDate = null;
  for (let j = targetIdx + 1; j < intervals.length; j++) {
    if (intervals[j].figi !== figi) {
      maxDate = intervals[j].validFrom;
      break;
    }
  }
  return { figi, minDate, maxDate };
}

export function adjustBarWithRelevantSplits(bar, relevant) {
  let priceMult = 1;
  let volMult = 1;
  for (let i = 0; i < relevant.length; i++) {
    const sp = relevant[i];
    if (bar.tradingDate < sp.executionDate) {
      priceMult *= sp.priceFactor;
      volMult *= sp.volumeFactor;
    }
  }
  if (priceMult === 1 && volMult === 1) return bar;
  return {
    ...bar,
    o: bar.o * priceMult,
    h: bar.h * priceMult,
    l: bar.l * priceMult,
    c: bar.c * priceMult,
    v: Math.round(bar.v * volMult),
  };
}

export function applySplitAdjustments(bars, splitsForTicker, windowEndDate) {
  if (!splitsForTicker || splitsForTicker.length === 0 || bars.length === 0) return bars;
  const relevant = splitsForTicker.filter((s) => s.executionDate <= windowEndDate);
  if (relevant.length === 0) return bars;
  return bars.map((bar) => adjustBarWithRelevantSplits(bar, relevant));
}

export function applySplitsForSymbol(bars, symbol, windowEndDate, splitsResult) {
  if (!bars || bars.length === 0) return bars;
  const intervals = splitsResult.membershipsByTicker.get(symbol);
  if (splitsResult.hasFigi && intervals && intervals.length > 0) {
    const distinctFigis = new Set(intervals.map((iv) => iv.figi));
    const isReused = distinctFigis.size > 1;
    if (!isReused) {
      // Single-FIGI symbol: also cover pre-validFrom history via intervals[0].figi.
      const targetFigi = resolveMemberFigiAtDate(intervals, windowEndDate, true) || intervals[0].figi;
      const figiSplits = splitsResult.byFigi.get(targetFigi);
      if (!figiSplits || figiSplits.length === 0) return bars;
      return applySplitAdjustments(bars, figiSplits, windowEndDate);
    }
    const target = resolveReusedTarget(intervals, windowEndDate);
    if (!target) return bars;
    const figiSplits = splitsResult.byFigi.get(target.figi);
    if (!figiSplits || figiSplits.length === 0) return bars;
    const relevant = figiSplits.filter((s) => s.executionDate <= windowEndDate);
    if (relevant.length === 0) return bars;
    return bars.map((bar) => {
      if (target.minDate !== null && bar.tradingDate < target.minDate) return bar;
      if (target.maxDate !== null && bar.tradingDate >= target.maxDate) return bar;
      const barFigi = resolveMemberFigiAtDate(intervals, bar.tradingDate, false);
      if (barFigi !== null && barFigi !== target.figi) return bar;
      if (barFigi === null && target.minDate === null) return bar;
      return adjustBarWithRelevantSplits(bar, relevant);
    });
  }

  const tickerSplits = splitsResult.byTicker.get(symbol);
  if (!tickerSplits || tickerSplits.length === 0) return bars;
  if (splitsResult.hasFigi) {
    const nonEmptyFigis = new Set(
      tickerSplits.map((s) => s.compositeFigi).filter((f) => Boolean(f))
    );
    if (nonEmptyFigis.size > 1) {
      // Non-membership ticker with multiple distinct FIGIs: avoid cross-issuer mixing.
      return bars;
    }
  }
  return applySplitAdjustments(bars, tickerSplits, windowEndDate);
}
