import fs from 'node:fs';
import path from 'node:path';

export const DEFAULT_LAKE_URI = './data';
export const NS_PER_MS = 1_000_000n;
export const DATE_PATH_RE = /\/date=(\d{4}-\d{2}-\d{2})\/[^/]+\.parquet$/i;
export const FORBIDDEN_ROOT_SUFFIXES = [
  '/massive',
  '/refdata',
  '/derived',
  '/signals',
  '/experiments',
];

/**
 * Resolve a lake domain URI (`massive`, `refdata`, etc.) from an explicit
 * override, `FORUP_STORAGE_URI` (validated to point to the lake root), or
 * a fallback URI.
 *
 * @param {string} domain
 * @param {string | undefined} explicitOverride
 * @param {string} fallbackUri
 */
export function resolveLakeDomainUri(domain, explicitOverride, fallbackUri) {
  const override = String(explicitOverride ?? '').trim();
  if (override) return override.replace(/\/+$/, '');
  const lakeRoot = String(process.env.FORUP_STORAGE_URI ?? '').trim().replace(/\/+$/, '');
  if (lakeRoot) {
    for (const suffix of FORBIDDEN_ROOT_SUFFIXES) {
      if (lakeRoot.endsWith(suffix)) {
        const suggested = lakeRoot.slice(0, -suffix.length) || DEFAULT_LAKE_URI;
        throw new Error(
          `FORUP_STORAGE_URI must point to the lake root (e.g. '${suggested}'), not '${lakeRoot}'.`
        );
      }
    }
    return `${lakeRoot}/${domain}`;
  }
  return fallbackUri;
}

export function sqlString(value) {
  return `'${String(value).replace(/'/g, "''")}'`;
}

export function sqlStringList(values) {
  return `[${values.map((v) => sqlString(v)).join(', ')}]`;
}

export function encodeObjectPath(objPath) {
  return objPath
    .split('/')
    .map((seg) => encodeURIComponent(seg))
    .join('/');
}

export function parseGsUri(uri) {
  const m = /^gs:\/\/([^/]+)\/?(.*)$/.exec(uri);
  if (!m) return null;
  return {
    bucket: m[1],
    prefix: m[2].replace(/^\/+|\/+$/g, ''),
  };
}

export function toBigIntOrNull(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return null;
    return BigInt(Math.trunc(value));
  }
  const s = String(value).trim();
  if (!s) return null;
  try {
    return BigInt(s);
  } catch {
    return null;
  }
}

export function toNum(value, fallback = 0) {
  if (value === null || value === undefined) return fallback;
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

export function nsToMs(ns) {
  return Number(ns / NS_PER_MS);
}

export function parseYearMonthDay(dateStr) {
  const [year, month] = dateStr.split('-');
  return { year, month };
}

/**
 * Recursively scan a local dataset directory for hive-partitioned Parquet files
 * matching `.../date=YYYY-MM-DD/*.parquet`.
 *
 * @param {string} datasetDir
 * @returns {Map<string, string>}
 */
export function scanLocalParquetDates(datasetDir) {
  /** @type {Map<string, string>} */
  const map = new Map();
  if (!fs.existsSync(datasetDir)) return map;

  const walk = (dir) => {
    let entries;
    try {
      entries = fs.readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      const fullPath = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        walk(fullPath);
      } else if (entry.isFile() && entry.name.endsWith('.parquet')) {
        const normalized = fullPath.split(path.sep).join('/');
        const match = DATE_PATH_RE.exec(normalized);
        if (match) {
          const existing = map.get(match[1]);
          if (!existing || entry.name === 'data.parquet') {
            map.set(match[1], fullPath);
          }
        }
      }
    }
  };

  walk(datasetDir);
  return map;
}

export function resolveEnvDuckDbOptions(defaultMemoryLimit, defaultThreads) {
  const envMem = String(process.env.FORUP_DUCKDB_MEMORY_LIMIT ?? '').trim();
  const envThreadsRaw = String(process.env.FORUP_DUCKDB_THREADS ?? '').trim();
  const envThreads = envThreadsRaw ? Number(envThreadsRaw) : Number.NaN;
  return {
    memoryLimit: envMem || defaultMemoryLimit,
    threads:
      Number.isInteger(envThreads) && envThreads > 0 ? envThreads : defaultThreads,
  };
}

export function formatLakeObjectUri(gsInfo, rawPath, localBase, httpBaseUrl) {
  if (httpBaseUrl) {
    const base = String(httpBaseUrl).replace(/\/+$/, '');
    const rawRel =
      localBase && path.isAbsolute(rawPath) ? path.relative(localBase, rawPath) : rawPath;
    const relPosix = String(rawRel).split(path.sep).join('/');
    if (path.isAbsolute(rawRel) || relPosix.startsWith('/')) {
      throw new Error(`Object path escapes local storage base: ${rawPath}`);
    }
    const normalized = path.posix.normalize(relPosix);
    if (normalized === '..' || normalized.startsWith('../') || path.posix.isAbsolute(normalized)) {
      throw new Error(`Object path escapes local storage base: ${rawPath}`);
    }
    return `${base}/${encodeObjectPath(normalized.replace(/^\.\/+/, ''))}`;
  }
  if (gsInfo) {
    return `https://storage.googleapis.com/${gsInfo.bucket}/${encodeObjectPath(rawPath)}`;
  }
  return rawPath;
}
