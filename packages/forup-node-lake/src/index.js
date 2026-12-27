export {
  DATE_PATH_RE,
  DEFAULT_LAKE_URI,
  FORBIDDEN_ROOT_SUFFIXES,
  NS_PER_MS,
  encodeObjectPath,
  nsToMs,
  parseGsUri,
  parseYearMonthDay,
  resolveLakeDomainUri,
  scanLocalParquetDates,
  sqlString,
  sqlStringList,
  toBigIntOrNull,
  toNum,
} from './utils.js';

export { createDuckDbLakeClient } from './duckdbClient.js';
