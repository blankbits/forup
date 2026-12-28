import type { AssetClass, RawTradeCondition, TradeConditionTone } from '../types/market';

export interface ResolvedTradeCondition {
  /** Compact 3-4 char COND badge text ('' for regular lit round-lot / CLOB trade). */
  label: string;
  tone: TradeConditionTone;
  /** True for off-NBBO / delayed / benchmark / auction / block off-book prints. */
  isNonNbbo: boolean;
  /** Full human-readable breakdown including official SIP/exchange codes. */
  tooltip: string;
}

interface ConditionDef {
  label: string;
  tone: TradeConditionTone;
  priority: number;
  isNonNbbo: boolean;
  description: string;
  /** If true, included in tooltip when present, but never triggers a badge on its own. */
  infoOnly?: boolean;
}

// Higher priority wins when multiple conditions appear on one print (e.g. [14, 37] -> ISO).
const PRIORITY = {
  INFO: 0,
  ODD: 10,
  DARK: 20,
  EXTENDED: 30,
  IMPLIED: 35,
  SWEEP: 40,
  AUCTION: 50,
  BLOCK: 60,
  OFFTAPE: 70,
} as const;

const STOCK_TRADE_CONDITIONS: Record<number, ConditionDef> = {
  // Non-NBBO stale / benchmark / delayed / special settlement (highest priority)
  22: {
    label: 'PRP',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 9,
    isNonNbbo: true,
    description: 'Prior Reference Price [P] (off-NBBO, >90s prior price)',
  },
  2: {
    label: 'AVG',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 8,
    isNonNbbo: true,
    description: 'Average Price Trade [W] (VWAP/benchmark, off-NBBO)',
  },
  21: {
    label: 'VAR',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 7,
    isNonNbbo: true,
    description: 'Price Variation Trade [H] (away from NBBO)',
  },
  10: {
    label: 'DER',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 6,
    isNonNbbo: true,
    description: 'Derivatively Priced [4] (off-NBBO, Reg NMS 611(b)(7))',
  },
  32: {
    label: 'LATE',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 5,
    isNonNbbo: true,
    description: 'Sold Out of Sequence [Z] (reported late)',
  },
  30: {
    label: 'LATE',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 4,
    isNonNbbo: true,
    description: 'Sold Last [L] (reported late)',
  },
  33: {
    label: 'LATE',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 4,
    isNonNbbo: true,
    description: 'Sold Out of Sequence & Stopped Stock [3]',
  },
  13: {
    label: 'LATE',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 3,
    isNonNbbo: true,
    description: 'Extended Hours Sold Out of Sequence [U]',
  },
  7: {
    label: 'SETT',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 2,
    isNonNbbo: true,
    description: 'Cash Sale [C] (same-day settlement)',
  },
  20: {
    label: 'SETT',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 2,
    isNonNbbo: true,
    description: 'Next Day Settlement [N]',
  },
  29: {
    label: 'SETT',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 2,
    isNonNbbo: true,
    description: "Seller's Option [R]",
  },

  // Institutional block / contingent / cross
  53: {
    label: 'QCT',
    tone: 'block',
    priority: PRIORITY.BLOCK + 9,
    isNonNbbo: true,
    description: 'Qualified Contingent Trade [7] (multi-leg, Reg NMS 611 exempt)',
  },
  52: {
    label: 'QCT',
    tone: 'block',
    priority: PRIORITY.BLOCK + 8,
    isNonNbbo: true,
    description: 'Contingent Trade [V]',
  },
  35: {
    label: 'QCT',
    tone: 'block',
    priority: PRIORITY.BLOCK + 7,
    isNonNbbo: true,
    description: 'Stock-Option Trade',
  },
  24: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 6,
    isNonNbbo: true,
    description: 'NYSE Rule 127 Block Trade',
  },
  23: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 5,
    isNonNbbo: true,
    description: 'AMEX Rule 155 Block Trade [K]',
  },
  4: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 4,
    isNonNbbo: true,
    description: 'Bunched Trade [B]',
  },
  5: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 5,
    isNonNbbo: true,
    description: 'Bunched Sold Trade [G] (reported late)',
  },
  11: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 4,
    isNonNbbo: true,
    description: 'Distribution Block [D]',
  },
  9: {
    label: 'CRS',
    tone: 'block',
    priority: PRIORITY.BLOCK + 3,
    isNonNbbo: true,
    description: 'Cross Trade [X]',
  },
  1: {
    label: 'CRS',
    tone: 'block',
    priority: PRIORITY.BLOCK + 2,
    isNonNbbo: true,
    description: 'Acquisition [A]',
  },
  34: {
    label: 'CRS',
    tone: 'block',
    priority: PRIORITY.BLOCK + 2,
    isNonNbbo: true,
    description: 'Split Trade [S]',
  },

  // Auctions
  16: {
    label: 'OPEN',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 3,
    isNonNbbo: true,
    description: 'Market Center Official Open [Q]',
  },
  17: {
    label: 'OPEN',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 2,
    isNonNbbo: true,
    description: 'Market Center Opening Trade',
  },
  25: {
    label: 'OPEN',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 1,
    isNonNbbo: true,
    description: 'Opening Prints [O]',
  },
  15: {
    label: 'CLS',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 3,
    isNonNbbo: true,
    description: 'Market Center Official Close [M]',
  },
  19: {
    label: 'CLS',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 2,
    isNonNbbo: true,
    description: 'Market Center Closing Trade',
  },
  8: {
    label: 'CLS',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 1,
    isNonNbbo: true,
    description: 'Closing Prints [6]',
  },
  38: {
    label: 'CLS',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 2,
    isNonNbbo: true,
    description: 'Corrected Consolidated Close [9]',
  },
  18: {
    label: 'REOP',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 2,
    isNonNbbo: true,
    description: 'Market Center Reopening Trade',
  },
  28: {
    label: 'REOP',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 1,
    isNonNbbo: true,
    description: 'Re-Opening Prints [5]',
  },

  // Aggressive lit sweep
  14: {
    label: 'ISO',
    tone: 'sweep',
    priority: PRIORITY.SWEEP,
    isNonNbbo: false,
    description: 'Intermarket Sweep Order [F]',
  },

  // Extended hours in-sequence
  12: {
    label: 'EXT',
    tone: 'extended',
    priority: PRIORITY.EXTENDED,
    isNonNbbo: false,
    description: 'Form T / Extended Hours [T]',
  },

  // Odd lot
  37: {
    label: 'ODD',
    tone: 'odd',
    priority: PRIORITY.ODD,
    isNonNbbo: false,
    description: 'Odd Lot Trade [I]',
  },

  // Regular / informational modifiers (blank badge unless combined with another flag)
  3: {
    label: '',
    tone: 'regular',
    priority: PRIORITY.INFO,
    isNonNbbo: false,
    description: 'Automatic Execution',
    infoOnly: true,
  },
  27: {
    label: '',
    tone: 'regular',
    priority: PRIORITY.INFO,
    isNonNbbo: false,
    description: 'Stopped Stock (Regular Trade)',
    infoOnly: true,
  },
  36: {
    label: '',
    tone: 'regular',
    priority: PRIORITY.INFO,
    isNonNbbo: false,
    description: 'Yellow Flag Regular Trade [Y]',
    infoOnly: true,
  },
  41: {
    label: '',
    tone: 'regular',
    priority: PRIORITY.INFO,
    isNonNbbo: false,
    description: 'Trade-Through Exempt',
    infoOnly: true,
  },
};

// Security-state indicators ride alongside equity trade codes but do not describe execution type.
function isEquityStateIndicator(code: number): boolean {
  return (code >= 57 && code <= 60) || (code >= 62 && code <= 71);
}

// Common OPRA / Massive options numeric condition IDs
const OPTIONS_TRADE_CONDITIONS: Record<number, ConditionDef> = {
  209: {
    label: '',
    tone: 'regular',
    priority: PRIORITY.INFO,
    isNonNbbo: false,
    description: 'Regular / Auto-Electronic Execution',
    infoOnly: true,
  },
  219: {
    label: 'ISO',
    tone: 'sweep',
    priority: PRIORITY.SWEEP,
    isNonNbbo: false,
    description: 'Intermarket Sweep Order (ISO)',
  },
  227: {
    label: 'ISO',
    tone: 'sweep',
    priority: PRIORITY.SWEEP,
    isNonNbbo: false,
    description: 'Single-Leg Auction ISO',
  },
  232: {
    label: 'ISO',
    tone: 'sweep',
    priority: PRIORITY.SWEEP,
    isNonNbbo: false,
    description: 'Single-Leg Cross ISO',
  },
  233: {
    label: 'ISO',
    tone: 'sweep',
    priority: PRIORITY.SWEEP,
    isNonNbbo: false,
    description: 'Intermarket Sweep Order',
  },
  224: {
    label: 'MLTI',
    tone: 'block',
    priority: PRIORITY.BLOCK + 2,
    isNonNbbo: true,
    description: 'Multi-Leg Auto-Electronic Trade',
  },
  225: {
    label: 'MLTI',
    tone: 'block',
    priority: PRIORITY.BLOCK + 2,
    isNonNbbo: true,
    description: 'Multi-Leg Auction Trade',
  },
  226: {
    label: 'MLTI',
    tone: 'block',
    priority: PRIORITY.BLOCK + 2,
    isNonNbbo: true,
    description: 'Multi-Leg Cross Trade',
  },
  237: {
    label: 'QCT',
    tone: 'block',
    priority: PRIORITY.BLOCK + 5,
    isNonNbbo: true,
    description: 'Stock-Option Multi-Leg Trade',
  },
  238: {
    label: 'FLR',
    tone: 'block',
    priority: PRIORITY.BLOCK + 3,
    isNonNbbo: true,
    description: 'Floor Trade',
  },
};

// Shared canonical string token map for futures, options, crypto, FX, and future providers
const CANONICAL_STRING_CONDITIONS: Record<string, ConditionDef> = {
  BLK: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 6,
    isNonNbbo: true,
    description: 'Block Trade',
  },
  BLOCK: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 6,
    isNonNbbo: true,
    description: 'Block Trade',
  },
  QCT: {
    label: 'QCT',
    tone: 'block',
    priority: PRIORITY.BLOCK + 9,
    isNonNbbo: true,
    description: 'Qualified Contingent Trade',
  },
  EFRP: {
    label: 'EFRP',
    tone: 'block',
    priority: PRIORITY.BLOCK + 7,
    isNonNbbo: true,
    description: 'Exchange for Related Position',
  },
  EFP: {
    label: 'EFRP',
    tone: 'block',
    priority: PRIORITY.BLOCK + 7,
    isNonNbbo: true,
    description: 'Exchange for Physical (EFRP)',
  },
  EFS: {
    label: 'EFRP',
    tone: 'block',
    priority: PRIORITY.BLOCK + 7,
    isNonNbbo: true,
    description: 'Exchange for Swap (EFRP)',
  },
  EOO: {
    label: 'EFRP',
    tone: 'block',
    priority: PRIORITY.BLOCK + 7,
    isNonNbbo: true,
    description: 'Exchange for Options (EFRP)',
  },
  TAS: {
    label: 'TAS',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 6,
    isNonNbbo: true,
    description: 'Trade at Settlement',
  },
  TAM: {
    label: 'TAS',
    tone: 'offtape',
    priority: PRIORITY.OFFTAPE + 6,
    isNonNbbo: true,
    description: 'Trade at Marker / Settlement',
  },
  FLR: {
    label: 'FLR',
    tone: 'block',
    priority: PRIORITY.BLOCK + 3,
    isNonNbbo: true,
    description: 'Floor / Pit Trade',
  },
  PIT: {
    label: 'FLR',
    tone: 'block',
    priority: PRIORITY.BLOCK + 3,
    isNonNbbo: true,
    description: 'Floor / Pit Trade',
  },
  FLOOR: {
    label: 'FLR',
    tone: 'block',
    priority: PRIORITY.BLOCK + 3,
    isNonNbbo: true,
    description: 'Floor / Pit Trade',
  },
  CRS: {
    label: 'CRS',
    tone: 'block',
    priority: PRIORITY.BLOCK + 3,
    isNonNbbo: true,
    description: 'Cross Trade',
  },
  CROSS: {
    label: 'CRS',
    tone: 'block',
    priority: PRIORITY.BLOCK + 3,
    isNonNbbo: true,
    description: 'Cross Trade',
  },
  MULTI: {
    label: 'MLTI',
    tone: 'block',
    priority: PRIORITY.BLOCK + 2,
    isNonNbbo: true,
    description: 'Multi-Leg Trade',
  },
  OPEN: {
    label: 'OPEN',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 2,
    isNonNbbo: true,
    description: 'Opening Auction',
  },
  CLS: {
    label: 'CLS',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 2,
    isNonNbbo: true,
    description: 'Closing Auction',
  },
  REOP: {
    label: 'REOP',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 2,
    isNonNbbo: true,
    description: 'Reopening Auction',
  },
  AUC: {
    label: 'AUC',
    tone: 'auction',
    priority: PRIORITY.AUCTION + 1,
    isNonNbbo: true,
    description: 'Auction Cross',
  },
  ISO: {
    label: 'ISO',
    tone: 'sweep',
    priority: PRIORITY.SWEEP,
    isNonNbbo: false,
    description: 'Intermarket Sweep Order',
  },
  SWEEP: {
    label: 'ISO',
    tone: 'sweep',
    priority: PRIORITY.SWEEP,
    isNonNbbo: false,
    description: 'Sweep Execution',
  },
  IMP: {
    label: 'IMP',
    tone: 'implied',
    priority: PRIORITY.IMPLIED + 1,
    isNonNbbo: false,
    description: 'Implied Spread Match',
  },
  IMPLIED: {
    label: 'IMP',
    tone: 'implied',
    priority: PRIORITY.IMPLIED + 1,
    isNonNbbo: false,
    description: 'Implied Spread Match',
  },
  SPRD: {
    label: 'SPRD',
    tone: 'implied',
    priority: PRIORITY.IMPLIED,
    isNonNbbo: false,
    description: 'Spread / Strategy Leg',
  },
  SPREAD: {
    label: 'SPRD',
    tone: 'implied',
    priority: PRIORITY.IMPLIED,
    isNonNbbo: false,
    description: 'Spread / Strategy Leg',
  },
  LEG: {
    label: 'SPRD',
    tone: 'implied',
    priority: PRIORITY.IMPLIED,
    isNonNbbo: false,
    description: 'Spread / Strategy Leg',
  },
  EXT: {
    label: 'EXT',
    tone: 'extended',
    priority: PRIORITY.EXTENDED,
    isNonNbbo: false,
    description: 'Extended Session Trade',
  },
  OTC: {
    label: 'OTC',
    tone: 'dark',
    priority: PRIORITY.DARK,
    isNonNbbo: true,
    description: 'Off-Exchange / OTC Trade',
  },
  DRK: {
    label: 'DRK',
    tone: 'dark',
    priority: PRIORITY.DARK,
    isNonNbbo: true,
    description: 'Off-Exchange / Dark Pool Print',
  },
};

const FUTURES_STRING_OVERRIDES: Record<string, ConditionDef> = {
  BLK: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 6,
    isNonNbbo: true,
    description: 'Block Trade (Rule 526)',
  },
  BLOCK: {
    label: 'BLK',
    tone: 'block',
    priority: PRIORITY.BLOCK + 6,
    isNonNbbo: true,
    description: 'Block Trade (Rule 526)',
  },
};

const OFF_EXCHANGE_BLOCK_SHARES = 10_000;

const REGULAR_LIT: ResolvedTradeCondition = {
  label: '',
  tone: 'regular',
  isNonNbbo: false,
  tooltip: 'Regular lit trade',
};

const REGULAR_CLOB: ResolvedTradeCondition = {
  label: '',
  tone: 'regular',
  isNonNbbo: false,
  tooltip: 'Regular electronic trade',
};

const REGULAR_OTHER: ResolvedTradeCondition = {
  label: '',
  tone: 'regular',
  isNonNbbo: false,
  tooltip: 'Regular trade',
};

/**
 * Normalize trade conditions from arrays (WS/REST) or comma/whitespace-separated strings (Parquet)
 * into a compact array of numeric codes or uppercased string tokens.
 * Returns `undefined` when empty so regular trades incur zero allocation.
 */
export function parseConditionList(raw: unknown): RawTradeCondition[] | undefined {
  if (raw == null) return undefined;

  let out: RawTradeCondition[] | undefined;

  const pushToken = (item: unknown) => {
    if (typeof item === 'number') {
      if (Number.isFinite(item)) {
        if (!out) out = [];
        out.push(item);
      }
      return;
    }
    if (typeof item === 'string') {
      const trimmed = item.trim();
      if (!trimmed) return;
      if (/^-?\d+$/.test(trimmed)) {
        const num = Number(trimmed);
        if (Number.isFinite(num)) {
          if (!out) out = [];
          out.push(num);
        }
        return;
      }
      if (!out) out = [];
      out.push(trimmed.toUpperCase());
    }
  };

  if (Array.isArray(raw)) {
    for (let i = 0; i < raw.length; i++) {
      pushToken(raw[i]);
    }
    return out;
  }

  if (typeof raw === 'string') {
    const trimmed = raw.trim();
    if (!trimmed) return undefined;
    const parts = trimmed.split(/[\s,;]+/);
    for (let i = 0; i < parts.length; i++) {
      pushToken(parts[i]);
    }
    return out;
  }

  return undefined;
}

/**
 * Resolve asset-class-specific raw trade conditions, venue, and size into a compact
 * institutional Time & Sales `COND` badge, visual tone, non-NBBO flag, and hover tooltip.
 */
export function resolveTradeCondition(
  assetClass: AssetClass,
  conditions: RawTradeCondition[] | undefined,
  exchange: number,
  size: number
): ResolvedTradeCondition {
  const isStock = assetClass === 'stocks';
  const isFutures = assetClass === 'futures';
  const isOptions = assetClass === 'options';
  const isOffExchange = isStock && (exchange === 4 || exchange === 62);

  let best: ConditionDef | null = null;
  let descriptions: string[] | null = null;

  const recordDef = (def: ConditionDef) => {
    if (!descriptions) descriptions = [];
    if (!descriptions.includes(def.description)) {
      descriptions.push(def.description);
    }
    if (!def.infoOnly && (!best || def.priority > best.priority)) {
      best = def;
    }
  };

  if (conditions && conditions.length > 0) {
    for (let i = 0; i < conditions.length; i++) {
      const code = conditions[i];
      if (typeof code === 'number') {
        if (isStock) {
          if (isEquityStateIndicator(code)) continue;
          const def = STOCK_TRADE_CONDITIONS[code];
          if (def) recordDef(def);
        } else if (isOptions) {
          const def = OPTIONS_TRADE_CONDITIONS[code];
          if (def) recordDef(def);
        }
        // Ignore raw numeric side flags on crypto (1/2) or unknown non-equity codes
      } else if (typeof code === 'string') {
        const key = code.trim().toUpperCase();
        if (!key) continue;
        const def =
          (isFutures ? FUTURES_STRING_OVERRIDES[key] : undefined) ??
          CANONICAL_STRING_CONDITIONS[key];
        if (def) recordDef(def);
      }
    }
  }

  if (isOffExchange) {
    const hasHighPriority = best !== null && (best as ConditionDef).priority >= PRIORITY.BLOCK;
    if (size >= OFF_EXCHANGE_BLOCK_SHARES && !hasHighPriority) {
      const label = exchange === 62 ? 'OTC' : 'TRF';
      recordDef({
        label: 'BLK',
        tone: 'block',
        priority: PRIORITY.BLOCK + 6,
        isNonNbbo: true,
        description: `Off-Exchange Block (≥${OFF_EXCHANGE_BLOCK_SHARES.toLocaleString('en-US')} sh, ${label})`,
      });
    } else if (!best) {
      recordDef({
        label: 'DRK',
        tone: 'dark',
        priority: PRIORITY.DARK,
        isNonNbbo: true,
        description:
          exchange === 62 ? 'Off-Exchange / OTC Print' : 'Off-Exchange / TRF Dark Pool Print',
      });
    } else {
      if (!descriptions) descriptions = [];
      const tag = exchange === 62 ? 'Off-Exchange / OTC' : 'Off-Exchange / TRF';
      if (!descriptions.includes(tag)) descriptions.push(tag);
    }
  }

  if (!best) {
    if (descriptions && descriptions.length > 0) {
      return {
        label: '',
        tone: 'regular',
        isNonNbbo: false,
        tooltip: descriptions.join(' · '),
      };
    }
    if (isStock) return REGULAR_LIT;
    if (isFutures) return REGULAR_CLOB;
    return REGULAR_OTHER;
  }

  const chosen = best as ConditionDef;
  return {
    label: chosen.label,
    tone: chosen.tone,
    isNonNbbo: chosen.isNonNbbo,
    tooltip: descriptions ? descriptions.join(' · ') : chosen.description,
  };
}
