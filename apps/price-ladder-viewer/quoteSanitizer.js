/**
 * Shared quote and trade condition sanitization helpers for Node backend (PLV-1, PLV-3).
 */

export const VALID_NBBO_STUB_SQL = `
  AND NOT (bid_price <= 0.01 AND ask_price >= 100.0)
  AND ask_price <= bid_price * 100.0
`;

export const BASE_EXCLUDED_TRADE_COND_LIST =
  "'15','16','38','42','43','44','46','48','49','50','51','54'";

export const BASE_EXCLUDED_TRADE_FILTER_SQL = `
  AND (
    conditions IS NULL
    OR trim(CAST(conditions AS VARCHAR)) = ''
    OR NOT list_bool_or(
      list_transform(
        string_split(trim(CAST(conditions AS VARCHAR)), ','),
        lambda c: trim(c, ' []') IN (${BASE_EXCLUDED_TRADE_COND_LIST})
      )
    )
  )
`;

export const PRICE_EXCLUDED_TRADE_COND_LIST =
  "'2','5','7','10','12','13','20','21','22','29','30','32','33','35','37','52','53'";

export const IS_PRICE_ELIGIBLE_SQL = `(
  conditions IS NULL
  OR trim(CAST(conditions AS VARCHAR)) = ''
  OR NOT list_bool_or(
    list_transform(
      string_split(trim(CAST(conditions AS VARCHAR)), ','),
      lambda c: trim(c, ' []') IN (${PRICE_EXCLUDED_TRADE_COND_LIST})
    )
  )
)`;

export function isStubQuote(bp, ap) {
  if (!Number.isFinite(bp) || !Number.isFinite(ap) || bp <= 0 || ap <= 0) return false;
  return (bp <= 0.01 && ap >= 100.0) || ap > bp * 100.0;
}

export function isValidQuotePair(bp, ap) {
  const bValid = Number.isFinite(bp) && bp > 0;
  const aValid = Number.isFinite(ap) && ap > 0;
  if (bValid && aValid) {
    if (bp > ap) return false;
    if (isStubQuote(bp, ap)) return false;
  }
  return bValid || aValid;
}
