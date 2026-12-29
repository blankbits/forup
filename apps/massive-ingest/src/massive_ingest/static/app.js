const POLL_ACTIVE_MS = 3000;
const POLL_IDLE_MS = 60000;
const IDLE_SLEEP_AFTER_MS = 10 * 60 * 1000;

const DEFAULT_RUNS_SORT = { key: 'updated_at_utc', dir: 'desc' };
const DEFAULT_INGESTED_SORT = { key: 'trading_date', dir: 'desc' };
const VALID_RUNS_SORT_KEYS = new Set([
  'name',
  'status',
  'dates',
  'progress',
  'silver_bytes',
  'updated_at_utc',
]);
const VALID_INGESTED_SORT_KEYS = new Set([
  'storage_path',
  'dataset',
  'trading_date',
  'ingested_at_utc',
  'distinct_tickers',
  'row_count',
  'silver_size_bytes',
]);
const VALID_SORT_DIRS = new Set(['asc', 'desc']);

function readStateFromUrl() {
  const params = new URLSearchParams(window.location.search);
  const view = params.get('view');
  if (view === 'ingested' || view === 'runs') {
    state.view = view;
  }
  const sortKey = params.get('sort');
  const sortDir = params.get('dir');
  if (sortKey && VALID_RUNS_SORT_KEYS.has(sortKey)) {
    state.sortKey = sortKey;
  }
  if (sortDir && VALID_SORT_DIRS.has(sortDir)) {
    state.sortDir = sortDir;
  }
  const ingSortKey = params.get('ing_sort');
  const ingSortDir = params.get('ing_dir');
  if (ingSortKey && VALID_INGESTED_SORT_KEYS.has(ingSortKey)) {
    state.ingestedSortKey = ingSortKey;
  }
  if (ingSortDir && VALID_SORT_DIRS.has(ingSortDir)) {
    state.ingestedSortDir = ingSortDir;
  }
}

function syncStateToUrl() {
  const params = new URLSearchParams(window.location.search);
  if (state.view === 'ingested') {
    params.set('view', 'ingested');
  } else {
    params.delete('view');
  }
  if (state.sortKey !== DEFAULT_RUNS_SORT.key || state.sortDir !== DEFAULT_RUNS_SORT.dir) {
    params.set('sort', state.sortKey);
    params.set('dir', state.sortDir);
  } else {
    params.delete('sort');
    params.delete('dir');
  }
  if (
    state.ingestedSortKey !== DEFAULT_INGESTED_SORT.key
    || state.ingestedSortDir !== DEFAULT_INGESTED_SORT.dir
  ) {
    params.set('ing_sort', state.ingestedSortKey);
    params.set('ing_dir', state.ingestedSortDir);
  } else {
    params.delete('ing_sort');
    params.delete('ing_dir');
  }
  const qs = params.toString();
  const nextUrl = `${window.location.pathname}${qs ? `?${qs}` : ''}${window.location.hash}`;
  window.history.replaceState(null, '', nextUrl);
}

const state = {
  view: 'runs', // 'runs' | 'ingested'
  meta: null,
  runs: [],
  searchByView: { runs: '', ingested: '' },
  sortKey: DEFAULT_RUNS_SORT.key,
  sortDir: DEFAULT_RUNS_SORT.dir,
  selectedRunId: null,
  dateMode: 'range',
  pollTimer: null,
  pollInFlight: false,
  pollPending: false,
  pollingPausedForIdle: false,
  lastInteractionMs: Date.now(),
  // Ingested browser state
  ingested: null,
  ingestedPrefix: '',
  ingestedSortKey: DEFAULT_INGESTED_SORT.key,
  ingestedSortDir: DEFAULT_INGESTED_SORT.dir,
  expandedFolders: new Set(),
  treeSeeded: false,
  // Estimator state
  estimateTimer: null,
  estimateAbort: null,
  ingestedAbort: null,
  ingestedSeq: 0,
  detailAbort: null,
  detailSeq: 0,
};

const els = {
  runsView: document.getElementById('runs-view'),
  ingestedView: document.getElementById('ingested-view'),
  runsTbody: document.getElementById('runs-tbody'),
  tableEmpty: document.getElementById('table-empty'),
  searchInput: document.getElementById('search-input'),
  searchClear: document.getElementById('search-clear'),
  searchCount: document.getElementById('search-count'),
  batchEtaPill: document.getElementById('batch-eta-pill'),
  btnClearHistory: document.getElementById('btn-clear-history'),
  btnNewRun: document.getElementById('btn-new-run'),
  btnHelp: document.getElementById('btn-help'),
  // Ingested browser
  storageTree: document.getElementById('storage-tree'),
  ingestedBreadcrumb: document.getElementById('ingested-breadcrumb'),
  ingestedTbody: document.getElementById('ingested-tbody'),
  ingestedEmpty: document.getElementById('ingested-empty'),
  ingestedFooterStatus: document.getElementById('ingested-footer-status'),
  ingestedStorageUri: document.getElementById('ingested-storage-uri'),
  // New run modal
  newRunModal: document.getElementById('new-run-modal'),
  newRunForm: document.getElementById('new-run-form'),
  formError: document.getElementById('form-error'),
  backendPill: document.getElementById('backend-pill'),
  runName: document.getElementById('run-name'),
  runDatesSection: document.getElementById('run-dates-section'),
  refOnlyNote: document.getElementById('ref-only-note'),
  runDatasetsLabel: document.getElementById('run-datasets-label'),
  dateRangeFields: document.getElementById('date-range-fields'),
  dateListFields: document.getElementById('date-list-fields'),
  runStart: document.getElementById('run-start'),
  runEnd: document.getElementById('run-end'),
  runDates: document.getElementById('run-dates'),
  datasetChecks: document.getElementById('dataset-checks'),
  runTasksWrap: document.getElementById('run-tasks-wrap'),
  runWorkersWrap: document.getElementById('run-workers-wrap'),
  runForceWrap: document.getElementById('run-force-wrap'),
  runTasks: document.getElementById('run-tasks'),
  runWorkers: document.getElementById('run-workers'),
  runForce: document.getElementById('run-force'),
  runDryRun: document.getElementById('run-dry-run'),
  cliPreview: document.getElementById('cli-preview'),
  btnCopyPreview: document.getElementById('btn-copy-preview'),
  btnSubmitRun: document.getElementById('btn-submit-run'),
  // Estimate box
  estimateHeadline: document.getElementById('estimate-headline'),
  estimateSource: document.getElementById('estimate-source'),
  estimateBarSkip: document.getElementById('estimate-bar-skip'),
  estimateBarExpand: document.getElementById('estimate-bar-expand'),
  estimateBarIngest: document.getElementById('estimate-bar-ingest'),
  estimateBreakdown: document.getElementById('estimate-breakdown'),
  // Detail modal
  detailModal: document.getElementById('detail-modal'),
  detailTitle: document.getElementById('detail-title'),
  detailStatusBadge: document.getElementById('detail-status-badge'),
  detailBody: document.getElementById('detail-body'),
  detailActionsLeft: document.getElementById('detail-actions-left'),
  // File modal
  fileModal: document.getElementById('file-modal'),
  fileModalTitle: document.getElementById('file-modal-title'),
  fileModalBadge: document.getElementById('file-modal-badge'),
  fileModalBody: document.getElementById('file-modal-body'),
  // Help modal
  helpModal: document.getElementById('help-modal'),
};

const alertStrip = window.ForupAlertStrip.mount('conn-alert-strip');

function esc(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function fmtBytes(bytes) {
  let num = Number(bytes || 0);
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let idx = 0;
  while (num >= 1024 && idx < units.length - 1) {
    num /= 1024;
    idx += 1;
  }
  return `${num.toFixed(idx === 0 ? 0 : 1)} ${units[idx]}`;
}

function fmtInt(n) {
  return Number(n || 0).toLocaleString('en-US');
}

function fmtRelativeTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  const diffS = Math.max(0, Math.floor((Date.now() - d.getTime()) / 1000));
  if (diffS < 60) return `${diffS}s ago`;
  if (diffS < 3600) return `${Math.floor(diffS / 60)}m ago`;
  if (diffS < 86400) return `${Math.floor(diffS / 3600)}h ago`;
  return d.toISOString().slice(0, 10);
}

function fmtUtcTimestamp(iso) {
  if (!iso) return '—';
  return `${String(iso).slice(0, 16).replace('T', ' ')} UTC`;
}

function shortDataset(ds) {
  const parts = String(ds || '').split('/');
  return parts[parts.length - 1] || ds;
}

const STATUS_SORT_RANK = {
  running: 0,
  pausing: 1,
  queued: 2,
  failed: 3,
  paused: 4,
  cancelled: 5,
  completed: 6,
};

function isActiveStatus(st) {
  return st === 'queued' || st === 'running' || st === 'pausing';
}

function isQueuedPlaceholder(run) {
  return Boolean(run && run.status === 'queued' && !run.execution_name && !run.pid);
}

function isExecutingRun(run) {
  if (!run) return false;
  return (
    run.status === 'running'
    || run.status === 'pausing'
    || (run.status === 'queued' && Boolean(run.execution_name || run.pid))
  );
}

function statusPillHtml(status) {
  const st = String(status || 'unknown').toLowerCase();
  const pulse = isActiveStatus(st) ? '<span class="pulse-dot"></span>' : '';
  return `<span class="status-pill status-${esc(st)}">${pulse}${esc(st)}</span>`;
}

function runStatusPillHtml(run) {
  if (isQueuedPlaceholder(run)) {
    return '<span class="status-pill status-scheduled">queued</span>';
  }
  return statusPillHtml(run?.status);
}

function datasetKeyFor(spec) {
  return [...(spec?.datasets || [])].sort().join(',');
}

function fallbackRunSeconds(datasetKey) {
  if (datasetKey.includes('quotes_v1')) return 1140;
  if (datasetKey.includes('trades_v1')) return 900;
  if (datasetKey.includes('day_aggs_v1') || datasetKey.includes('minute_aggs_v1')) return 120;
  return 600;
}

function median(values) {
  if (!values.length) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[mid - 1] + sorted[mid]) / 2 : sorted[mid];
}

function fmtDurationShort(seconds) {
  const sec = Math.max(0, Math.round(Number(seconds || 0)));
  if (sec < 60) return '<1m';
  const totalMin = Math.round(sec / 60);
  if (totalMin < 60) return `${totalMin}m`;
  const hrs = Math.floor(totalMin / 60);
  const mins = totalMin % 60;
  return mins > 0 ? `${hrs}h ${mins}m` : `${hrs}h`;
}

function buildDurationModel(runs) {
  const samplesByKey = new Map();
  const completed = [...(runs || [])]
    .filter((r) => r.status === 'completed' && r.finished_at_utc && (r.started_at_utc || r.created_at_utc))
    .sort((a, b) => String(b.finished_at_utc).localeCompare(String(a.finished_at_utc)));

  for (const r of completed) {
    const key = datasetKeyFor(r.spec);
    if (!key) continue;
    const ing = Number(r.summary?.ingested || 0);
    if (ing < 5) continue;
    const startMs = Date.parse(r.started_at_utc || r.created_at_utc);
    const endMs = Date.parse(r.finished_at_utc);
    const durSec = (endMs - startMs) / 1000;
    if (!Number.isFinite(durSec) || durSec <= 5 || durSec > 86400) continue;
    let list = samplesByKey.get(key);
    if (!list) {
      list = [];
      samplesByKey.set(key, list);
    }
    if (list.length < 8) {
      list.push({ durSec, ing, secPerFile: durSec / ing });
    }
  }

  const model = new Map();
  for (const [key, list] of samplesByKey.entries()) {
    model.set(key, {
      runSec: median(list.map((s) => s.durSec)),
      secPerFile: median(list.map((s) => s.secPerFile)),
    });
  }
  return model;
}

function estimateRunRemainingSec(run, model) {
  const key = datasetKeyFor(run?.spec);
  const stats = model.get(key);
  const baseRunSec = stats?.runSec || fallbackRunSeconds(key);
  if (isQueuedPlaceholder(run)) {
    return baseRunSec;
  }
  const startRaw = run?.started_at_utc || run?.created_at_utc;
  const startMs = startRaw ? Date.parse(startRaw) : NaN;
  const elapsedSec = Number.isFinite(startMs) ? Math.max(0, (Date.now() - startMs) / 1000) : 0;
  const s = run?.summary || {};
  const planned = Number(s.planned || 0);
  const ingested = Number(s.ingested || 0);
  const estTotalSec = (planned > 0 && stats?.secPerFile) ? stats.secPerFile * planned : baseRunSec;
  const modelRemaining = Math.max(60, estTotalSec - elapsedSec);
  if (ingested >= 10 && planned > ingested && elapsedSec > 0) {
    const paceRemaining = (elapsedSec / ingested) * (planned - ingested);
    return Math.max(60, (paceRemaining * 0.5) + (modelRemaining * 0.5));
  }
  return modelRemaining;
}

function renderBatchEtaPill(model) {
  if (!els.batchEtaPill) return;
  if (state.view !== 'runs') {
    els.batchEtaPill.classList.add('hidden');
    return;
  }
  const executing = state.runs.filter((r) => isExecutingRun(r));
  const queued = state.runs.filter((r) => isQueuedPlaceholder(r));
  if (executing.length === 0 && queued.length === 0) {
    els.batchEtaPill.classList.add('hidden');
    return;
  }
  let maxExecutingRemainingSec = 0;
  for (const r of executing) {
    maxExecutingRemainingSec = Math.max(maxExecutingRemainingSec, estimateRunRemainingSec(r, model));
  }
  let queuedRemainingSec = 0;
  for (const r of queued) {
    queuedRemainingSec += estimateRunRemainingSec(r, model);
  }
  const totalRemainingSec = maxExecutingRemainingSec + queuedRemainingSec;
  const parts = [];
  if (executing.length > 0) parts.push(`${executing.length} running`);
  if (queued.length > 0) parts.push(`${queued.length} queued`);
  parts.push(`~${fmtDurationShort(totalRemainingSec)} left`);
  els.batchEtaPill.textContent = parts.join(' · ');
  els.batchEtaPill.classList.remove('hidden');
}

let activeBannerSource = null;

function showBanner(msg, onRetry, source = 'general') {
  if (!msg) {
    if (source === 'general' || activeBannerSource === source) {
      activeBannerSource = null;
      alertStrip.clear();
    }
    return;
  }
  activeBannerSource = source;
  const classified = window.ForupAlertStrip.classifyError(msg, 'GCP');
  alertStrip.show({
    source: classified.source,
    severity: classified.severity,
    message: classified.message,
    onRetry: typeof onRetry === 'function' ? onRetry : undefined,
  });
}

function showFormError(msg) {
  if (!msg) {
    els.formError.classList.add('hidden');
    els.formError.textContent = '';
    return;
  }
  els.formError.textContent = msg;
  els.formError.classList.remove('hidden');
}

async function apiJson(url, options = {}) {
  const resp = await fetch(url, {
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
    ...options,
  });
  let data = {};
  try {
    data = await resp.json();
  } catch {
    data = {};
  }
  if (!resp.ok) {
    throw new Error(data.error || `HTTP ${resp.status}`);
  }
  return data;
}

/* -------------------------------------------------------------------------- */
/* Runs View                                                                  */
/* -------------------------------------------------------------------------- */

function filteredRuns() {
  const q = (state.searchByView.runs || '').trim().toLowerCase();
  const filtered = state.runs.filter((r) => {
    if (!q) return true;
    const hay = [
      r.run_id,
      r.name,
      r.status,
      ...(r.spec?.datasets || []),
      ...(r.spec?.dates || []),
      r.spec?.start_date,
      r.spec?.end_date,
    ]
      .join(' ')
      .toLowerCase();
    return hay.includes(q);
  });

  const dir = state.sortDir === 'asc' ? 1 : -1;
  filtered.sort((a, b) => {
    let va;
    let vb;
    switch (state.sortKey) {
      case 'name':
        va = (a.name || a.run_id).toLowerCase();
        vb = (b.name || b.run_id).toLowerCase();
        break;
      case 'status': {
        const ra = STATUS_SORT_RANK[a.status] ?? 99;
        const rb = STATUS_SORT_RANK[b.status] ?? 99;
        if (ra !== rb) return (ra - rb) * dir;
        if (isQueuedPlaceholder(a) && isQueuedPlaceholder(b)) {
          return ((a.queue_position ?? 9999) - (b.queue_position ?? 9999)) * dir;
        }
        va = a.updated_at_utc || '';
        vb = b.updated_at_utc || '';
        break;
      }
      case 'dates':
        va = a.spec?.start_date || a.spec?.dates?.[0] || '';
        vb = b.spec?.start_date || b.spec?.dates?.[0] || '';
        break;
      case 'progress': {
        const pa = a.summary?.discovered
          ? ((a.summary.ingested || 0) + (a.summary.skipped || 0)) / a.summary.discovered
          : 0;
        const pb = b.summary?.discovered
          ? ((b.summary.ingested || 0) + (b.summary.skipped || 0)) / b.summary.discovered
          : 0;
        va = pa;
        vb = pb;
        break;
      }
      case 'silver_bytes':
        va = a.summary?.silver_bytes || 0;
        vb = b.summary?.silver_bytes || 0;
        break;
      default:
        va = a.updated_at_utc || '';
        vb = b.updated_at_utc || '';
    }
    if (va < vb) return -1 * dir;
    if (va > vb) return 1 * dir;
    return 0;
  });
  return filtered;
}

function renderDatesCell(spec) {
  if (spec?.dates && spec.dates.length > 0) {
    const first = spec.dates[0];
    const last = spec.dates[spec.dates.length - 1];
    const label = spec.dates.length === 1 ? first : `${first} .. ${last}`;
    return `<span class="cell-mono">${esc(label)}</span><span class="cell-sub">${spec.dates.length} explicit day(s)</span>`;
  }
  return `<span class="cell-mono">${esc(spec?.start_date || '—')} .. ${esc(spec?.end_date || '—')}</span><span class="cell-sub">${spec?.tasks || 1} task(s) &middot; ${spec?.workers || 1} wkr</span>`;
}

function renderActionButtons(run) {
  const buttons = [];
  const placeholder = isQueuedPlaceholder(run);
  if (run.status === 'running' || (run.status === 'queued' && !placeholder)) {
    buttons.push(
      `<button type="button" class="btn btn-amber btn-xs" data-action="pause" data-run-id="${esc(run.run_id)}" title="Signal shards to pause cleanly after current file">Pause</button>`
    );
  }
  if (run.status === 'paused' || run.status === 'failed' || run.status === 'cancelled') {
    buttons.push(
      `<button type="button" class="btn btn-green btn-xs" data-action="resume" data-run-id="${esc(run.run_id)}" title="Launch a new generation skipping verified files">Resume</button>`
    );
  }
  const delTitle = placeholder
    ? 'Remove this queued slice before it launches'
    : 'Cancel active execution and delete run metadata (keeps ingested Parquet files)';
  buttons.push(
    `<button type="button" class="btn btn-danger btn-xs" data-action="delete" data-run-id="${esc(run.run_id)}" title="${delTitle}">Delete</button>`
  );
  return `<div class="btn-row">${buttons.join('')}</div>`;
}

function renderRunsTable() {
  const durationModel = buildDurationModel(state.runs);
  renderBatchEtaPill(durationModel);

  const rows = filteredRuns();
  if (state.view === 'runs') {
    els.searchCount.textContent = `${rows.length} / ${state.runs.length}`;
  }
  const finishedCount = state.runs.filter((r) => !isActiveStatus(r.status)).length;
  els.btnClearHistory.disabled = finishedCount === 0;
  els.btnClearHistory.title = finishedCount === 0
    ? 'No finished runs to clear (active runs are never cancelled by Clear History)'
    : `Clear ${finishedCount} finished run(s) from metadata under _meta/_runs/ (keeps all ingested Parquet data)`;

  document.querySelectorAll('th.sortable .sort-indicator').forEach((el) => {
    const th = el.closest('th');
    if (th && th.dataset.sort === state.sortKey) {
      el.textContent = state.sortDir === 'asc' ? '▲' : '▼';
    } else {
      el.textContent = '';
    }
  });

  if (rows.length === 0) {
    els.runsTbody.innerHTML = '';
    els.tableEmpty.textContent =
      state.runs.length === 0
        ? 'No ingestion runs yet. Click "+ New Run" to kick off full-market raw trades, quotes, or bar ingestion.'
        : 'No runs match your search.';
    els.tableEmpty.classList.remove('hidden');
    return;
  }

  els.tableEmpty.classList.add('hidden');
  els.runsTbody.innerHTML = rows
    .map((r) => {
      const s = r.summary || {};
      const placeholder = isQueuedPlaceholder(r);
      const executing = isExecutingRun(r);
      const estSec = (placeholder || executing) ? estimateRunRemainingSec(r, durationModel) : 0;
      const total = Math.max(s.discovered || 0, (s.ingested || 0) + (s.skipped || 0) + (s.failed || 0));
      const pctOk = total > 0 ? Math.min(100, ((s.ingested || 0) / total) * 100) : 0;
      const pctSkip = total > 0 ? Math.min(100 - pctOk, ((s.skipped || 0) / total) * 100) : 0;
      const pctFail = total > 0 ? Math.min(100 - pctOk - pctSkip, ((s.failed || 0) / total) * 100) : 0;
      const dsTags = (r.spec?.datasets || [])
        .map((d) => `<span class="scope-tag ds">${esc(shortDataset(d))}</span>`)
        .join('');

      let progText;
      if (placeholder) {
        progText = r.queue_position && r.queue_total
          ? `Queued (#${r.queue_position}/${r.queue_total}) · ~${fmtDurationShort(estSec)} est.`
          : `Queued · ~${fmtDurationShort(estSec)} est.`;
      } else if (total > 0) {
        progText = `${s.ingested || 0} ok · ${s.skipped || 0} skip${s.failed ? ` · ${s.failed} fail` : ''} / ${total}`;
        if (executing) progText += ` · ~${fmtDurationShort(estSec)} left`;
      } else {
        progText = `${s.shards_reported || 0}/${s.shards_expected || 1} shards`;
        if (executing) progText += ` · ~${fmtDurationShort(estSec)} left`;
      }

      const updatedHtml = placeholder
        ? `<span class="cell-mono">Queued</span><span class="cell-sub">~${fmtDurationShort(estSec)} est.</span>`
        : `<span class="cell-mono">${esc(fmtRelativeTime(r.updated_at_utc))}</span><span class="cell-sub">gen ${r.generation || 1}</span>`;

      return `
        <tr data-run-id="${esc(r.run_id)}">
          <td>
            <span class="cell-run-name">${esc(r.name || r.run_id)}</span>
            <span class="cell-run-id">${esc(r.run_id)}</span>
          </td>
          <td>${runStatusPillHtml(r)}</td>
          <td>${renderDatesCell(r.spec)}</td>
          <td>${dsTags}</td>
          <td class="progress-wrap">
            <div class="progress-track">
              <div class="progress-fill-ok ${r.status === 'completed' ? 'done' : ''}" style="width:${pctOk}%"></div>
              <div class="progress-fill-skip" style="width:${pctSkip}%"></div>
              <div class="progress-fill-fail" style="width:${pctFail}%"></div>
            </div>
            <span class="progress-label">${esc(progText)}</span>
          </td>
          <td>
            <span class="cell-mono">${fmtInt(s.rows || 0)}</span>
            <span class="cell-sub">${fmtBytes(s.silver_bytes || 0)}</span>
          </td>
          <td>${updatedHtml}</td>
          <td class="cell-actions">${renderActionButtons(r)}</td>
        </tr>
      `;
    })
    .join('');
}

/* -------------------------------------------------------------------------- */
/* Ingested Data Browser View                                                 */
/* -------------------------------------------------------------------------- */

function seedInitialTreeExpansion(node, depth = 0) {
  if (!node) return;
  if (depth < 2) {
    state.expandedFolders.add(node.path);
    for (const child of node.children || []) {
      seedInitialTreeExpansion(child, depth + 1);
    }
  }
}

function renderStorageTreeNode(node, depth = 0) {
  const hasChildren = (node.children || []).length > 0;
  const isExpanded = state.expandedFolders.has(node.path);
  const isRootDefault = node.path === '' || (node.path === 'silver/' && depth === 0);
  const isActive = state.ingestedPrefix === node.path || (isRootDefault && !state.ingestedPrefix);
  const padLeft = 6 + depth * 12;
  const chevron = hasChildren ? (isExpanded ? '▾' : '▸') : '·';
  let html = `
    <button type="button" class="tree-node-row ${isActive ? 'active' : ''}" data-tree-path="${esc(node.path)}" style="padding-left:${padLeft}px">
      <span class="tree-label">
        <span class="tree-chevron" data-tree-toggle="${esc(node.path)}">${chevron}</span>
        <span>${esc(node.name)}/</span>
      </span>
      <span class="tree-meta">${node.file_count} · ${fmtBytes(node.total_bytes)}</span>
    </button>
  `;
  if (hasChildren && isExpanded) {
    for (const child of node.children) {
      html += renderStorageTreeNode(child, depth + 1);
    }
  }
  return html;
}

function renderBreadcrumb() {
  const rootName = state.ingested?.tree?.name || 'silver';
  const prefix = state.ingestedPrefix || '';
  if (!prefix && rootName === 'massive') {
    els.ingestedBreadcrumb.innerHTML = '<button type="button" class="crumb-btn" data-crumb-path="">massive</button>';
    return;
  }
  const effective = prefix || `${rootName}/`;
  const parts = effective.replace(/\/$/, '').split('/').filter(Boolean);
  const crumbs = [];
  if (rootName === 'massive') {
    crumbs.push('<button type="button" class="crumb-btn" data-crumb-path="">massive</button>');
  }
  let acc = '';
  parts.forEach((part, idx) => {
    acc += `${part}/`;
    if (idx > 0 || rootName === 'massive') crumbs.push('<span class="crumb-sep">/</span>');
    crumbs.push(`<button type="button" class="crumb-btn" data-crumb-path="${esc(acc)}">${esc(part)}</button>`);
  });
  els.ingestedBreadcrumb.innerHTML = crumbs.join('');
}

function renderIngestedTable() {
  const data = state.ingested;
  if (!data) return;

  els.ingestedStorageUri.textContent = data.storage_uri || '';
  renderBreadcrumb();

  if (data.tree) {
    if (!state.treeSeeded) {
      seedInitialTreeExpansion(data.tree, 0);
      state.treeSeeded = true;
    }
    els.storageTree.innerHTML = renderStorageTreeNode(data.tree, 0);
  }

  const q = (state.searchByView.ingested || '').trim().toLowerCase();
  let files = [...(data.files || [])];
  if (state.view === 'ingested' && q) {
    files = files.filter((f) => {
      const hay = [
        f.storage_path,
        f.dataset,
        f.trading_date,
        f.ingested_at_utc,
        f.full_market ? 'full market' : 'legacy filtered',
      ]
        .join(' ')
        .toLowerCase();
      return hay.includes(q);
    });
  }

  const dir = state.ingestedSortDir === 'asc' ? 1 : -1;
  files.sort((a, b) => {
    const va = a[state.ingestedSortKey] ?? '';
    const vb = b[state.ingestedSortKey] ?? '';
    if (va < vb) return -1 * dir;
    if (va > vb) return 1 * dir;
    return 0;
  });

  if (state.view === 'ingested') {
    els.searchCount.textContent = `${files.length} / ${data.total_files}`;
  }

  document.querySelectorAll('th.ing-sortable .sort-indicator').forEach((el) => {
    const th = el.closest('th');
    if (th && th.dataset.ingSort === state.ingestedSortKey) {
      el.textContent = state.ingestedSortDir === 'asc' ? '▲' : '▼';
    } else {
      el.textContent = '';
    }
  });

  if (files.length === 0) {
    els.ingestedTbody.innerHTML = '';
    els.ingestedEmpty.textContent = 'No ingested files match this path.';
    els.ingestedEmpty.classList.remove('hidden');
  } else {
    els.ingestedEmpty.classList.add('hidden');
    els.ingestedTbody.innerHTML = files
      .map((f) => {
        const badges = [];
        if (f.full_market === false) {
          badges.push('<span class="scope-tag warn" title="Legacy symbol/universe-filtered file; will upgrade automatically on next run">LEGACY</span>');
        }
        if (!f.verified) {
          badges.push('<span class="scope-tag warn">UNVERIFIED</span>');
        }
        const tickersLabel = f.distinct_tickers !== null && f.distinct_tickers !== undefined
          ? fmtInt(f.distinct_tickers)
          : '—';
        const isRef = String(f.dataset || '').startsWith('reference/');
        const ratio = !isRef && f.source_size_bytes > 0 && f.silver_size_bytes > 0
          ? `${(f.source_size_bytes / f.silver_size_bytes).toFixed(1)}× smaller`
          : '';
        return `
          <tr data-file-dataset="${esc(f.dataset)}" data-file-date="${esc(f.trading_date)}">
            <td class="cell-path" title="${esc(f.silver_uri)}">${esc(f.storage_path)}</td>
            <td><span class="scope-tag ds">${esc(shortDataset(f.dataset))}</span></td>
            <td class="cell-mono">${esc(f.trading_date)}</td>
            <td class="cell-mono">${esc(fmtUtcTimestamp(f.ingested_at_utc))}</td>
            <td class="cell-mono">${esc(tickersLabel)} ${badges.join('')}</td>
            <td class="cell-mono">${fmtInt(f.row_count)}</td>
            <td>
              <span class="cell-mono">${fmtBytes(f.silver_size_bytes)}</span>
              ${ratio ? `<span class="cell-sub">${esc(ratio)}</span>` : ''}
            </td>
          </tr>
        `;
      })
      .join('');
  }

  els.ingestedFooterStatus.textContent =
    `${data.total_files} file(s) · ${fmtInt(data.total_rows)} rows/records · ${fmtBytes(data.total_silver_bytes)}`;
}

async function refreshIngested(force = false) {
  if (state.ingestedAbort) state.ingestedAbort.abort();
  const controller = new AbortController();
  const seq = ++state.ingestedSeq;
  state.ingestedAbort = controller;
  const params = new URLSearchParams();
  if (force) params.set('refresh', '1');
  if (state.ingestedPrefix) {
    params.set('prefix', state.ingestedPrefix);
  }
  try {
    showBanner('', null, 'ingested');
    const data = await apiJson(`/api/ingested?${params.toString()}`, { signal: controller.signal });
    if (seq !== state.ingestedSeq) return;
    state.ingested = data;
    renderIngestedTable();
  } catch (err) {
    if (err?.name === 'AbortError' || seq !== state.ingestedSeq) return;
    showBanner(`Failed loading ingested files: ${err.message}`, () => refreshIngested(force), 'ingested');
  } finally {
    if (state.ingestedAbort === controller) state.ingestedAbort = null;
  }
}

function openFileInspector(dataset, tradingDate) {
  const f = (state.ingested?.files || []).find(
    (rec) => rec.dataset === dataset && rec.trading_date === tradingDate
  );
  if (!f) return;

  const isRef = String(dataset || '').startsWith('reference/');
  els.fileModalTitle.textContent = `${shortDataset(dataset)} · ${tradingDate}`;
  els.fileModalBadge.textContent = isRef
    ? 'BRONZE REFERENCE'
    : (f.full_market === false ? 'LEGACY FILTERED' : 'FULL US MARKET');
  const ratio = !isRef && f.source_size_bytes > 0 && f.silver_size_bytes > 0
    ? `${(f.source_size_bytes / f.silver_size_bytes).toFixed(2)}× smaller`
    : (isRef ? 'Raw JSON' : '—');
  const legacyNote = f.full_market === false
    ? '<div class="alert-banner inline-alert">This file was ingested under an older filtered configuration. Re-running this date upgrades it to the full US equities market automatically.</div>'
    : '';
  els.fileModalBody.innerHTML = `
    <div class="detail-grid">
      <div class="stat-card">
        <span class="stat-label">Ingested (UTC)</span>
        <span class="stat-value" style="font-size:11.5px">${esc(fmtUtcTimestamp(f.ingested_at_utc))}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">Distinct Tickers</span>
        <span class="stat-value">${f.distinct_tickers !== null && f.distinct_tickers !== undefined ? fmtInt(f.distinct_tickers) : '—'}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">${isRef ? 'Records' : 'Rows'}</span>
        <span class="stat-value">${fmtInt(f.row_count)}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">${isRef ? 'Bronze Size' : 'Silver / Source'}</span>
        <span class="stat-value" style="font-size:12px">${isRef ? fmtBytes(f.silver_size_bytes) : `${fmtBytes(f.silver_size_bytes)} / ${fmtBytes(f.source_size_bytes)}`}</span>
      </div>
    </div>
    <div class="detail-grid">
      <div class="stat-card">
        <span class="stat-label">Coverage</span>
        <span class="stat-value" style="font-size:12px">${isRef ? 'Massive REST' : (f.full_market === false ? 'Legacy Filtered' : 'Full US Market')}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">${isRef ? 'Format' : 'Compression'}</span>
        <span class="stat-value" style="font-size:12px">${esc(ratio)}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">Integrity</span>
        <span class="stat-value" style="font-size:12px">${f.verified ? 'Verified' : 'Unverified'}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">Dataset</span>
        <span class="stat-value" style="font-size:11.5px">${esc(shortDataset(f.dataset))}</span>
      </div>
    </div>
    ${legacyNote}
    <div class="cli-preview-box">
      <div class="cli-preview-head"><span>${isRef ? 'GCS URI &amp; SHA-256' : 'GCS URI &amp; ETAG'}</span></div>
      <code class="cli-preview-code">${esc(f.silver_uri)}\n${isRef ? 'SHA-256' : 'ETag'}: ${esc(f.source_etag || '—')}</code>
    </div>
  `;
  els.fileModal.classList.remove('hidden');
}

/* -------------------------------------------------------------------------- */
/* New Run Modal & Dynamic Skip-Fraction Estimator                            */
/* -------------------------------------------------------------------------- */

function selectedDatasets() {
  return Array.from(els.datasetChecks.querySelectorAll('input:checked')).map((el) => el.value);
}

function isOnlyReferenceSelected(datasets) {
  if (!datasets.length) return false;
  const refSet = new Set(
    (state.meta?.datasets || []).filter((d) => d.kind === 'reference').map((d) => d.id)
  );
  return datasets.every((id) => refSet.has(id));
}

function syncNewRunModeUI() {
  const datasets = selectedDatasets();
  const refOnly = isOnlyReferenceSelected(datasets);
  els.runDatesSection.classList.toggle('hidden', refOnly);
  els.refOnlyNote.classList.toggle('hidden', !refOnly);
  els.runTasksWrap.classList.toggle('hidden', refOnly);
  els.runWorkersWrap.classList.toggle('hidden', refOnly);
  els.runForceWrap.classList.toggle('hidden', refOnly);
  els.runStart.disabled = refOnly;
  els.runEnd.disabled = refOnly;
  els.runDates.disabled = refOnly;
  els.runTasks.disabled = refOnly;
  els.runWorkers.disabled = refOnly;
  els.runForce.disabled = refOnly;
  const hasRef = datasets.some((id) =>
    (state.meta?.datasets || []).some((d) => d.id === id && d.kind === 'reference')
  );
  if (refOnly) {
    els.runDatasetsLabel.textContent = 'Datasets (Massive REST reference snapshots, raw JSON)';
  } else if (hasRef) {
    els.runDatasetsLabel.textContent = 'Datasets (Parquet flat files + REST reference snapshots)';
  } else {
    els.runDatasetsLabel.textContent = 'Datasets (full US market, lossless ZSTD Parquet)';
  }
}

function shellQuote(value) {
  return `'${String(value).replace(/'/g, `'\\''`)}'`;
}

function renderNewRunOptions() {
  if (!state.meta) return;
  els.backendPill.textContent = state.meta.backend;

  if (els.datasetChecks.children.length === 0) {
    els.datasetChecks.innerHTML = (state.meta.datasets || [])
      .map(
        (ds) => `
          <label class="dataset-card">
            <input type="checkbox" name="dataset" value="${esc(ds.id)}" ${ds.default ? 'checked' : ''} />
            <div>
              <span class="ds-title">${esc(ds.label)}</span>
              <span class="ds-desc">${esc(ds.description)}</span>
            </div>
          </label>
        `
      )
      .join('');
    els.datasetChecks.querySelectorAll('input').forEach((inp) => {
      inp.addEventListener('change', () => {
        syncNewRunModeUI();
        updateCliPreview();
        scheduleEstimate();
      });
    });
  }

  syncNewRunModeUI();
  if (!els.runStart.value || !els.runEnd.value) {
    applyDatePreset('5d');
  } else {
    updateCliPreview();
    scheduleEstimate();
  }
}

function applyDatePreset(preset) {
  const endDate = new Date();
  endDate.setUTCHours(0, 0, 0, 0);
  // Default end date to yesterday UTC since Massive publishes T+1 morning ET.
  endDate.setUTCDate(endDate.getUTCDate() - 1);
  const endStr = endDate.toISOString().slice(0, 10);
  let startStr = endStr;
  if (preset === '5d') {
    const s = new Date(endDate);
    s.setUTCDate(s.getUTCDate() - 4);
    startStr = s.toISOString().slice(0, 10);
  } else if (preset === '30d') {
    const s = new Date(endDate);
    s.setUTCDate(s.getUTCDate() - 29);
    startStr = s.toISOString().slice(0, 10);
  } else if (preset === 'ytd') {
    startStr = `${endStr.slice(0, 4)}-01-01`;
  } else if (preset === '1y') {
    const s = new Date(endDate);
    s.setUTCFullYear(s.getUTCFullYear() - 1);
    startStr = s.toISOString().slice(0, 10);
  } else if (preset === '10y') {
    const s = new Date(endDate);
    s.setUTCFullYear(s.getUTCFullYear() - 10);
    startStr = s.toISOString().slice(0, 10);
  }
  els.runStart.value = startStr;
  els.runEnd.value = endStr;
  updateCliPreview();
  scheduleEstimate();
}

function clampInt(raw, minVal, maxVal) {
  const n = Math.trunc(Number(raw));
  if (!Number.isFinite(n)) return minVal;
  return Math.max(minVal, Math.min(maxVal, n));
}

function collectNewRunPayload() {
  const datasets = selectedDatasets();
  const refOnly = isOnlyReferenceSelected(datasets);
  const tasksMax = Number(els.runTasks.max) || 64;
  const workersMax = Number(els.runWorkers.max) || 32;
  const payload = {
    name: els.runName.value.trim(),
    datasets,
    tasks: refOnly ? 1 : clampInt(els.runTasks.value || 1, 1, tasksMax),
    workers: refOnly ? 1 : clampInt(els.runWorkers.value || 1, 1, workersMax),
    force: refOnly ? false : els.runForce.checked,
    dry_run: els.runDryRun.checked,
  };
  if (!refOnly) {
    if (state.dateMode === 'list') {
      payload.dates = els.runDates.value.trim();
    } else {
      payload.start_date = els.runStart.value;
      payload.end_date = els.runEnd.value;
    }
  }
  return payload;
}

function updateCliPreview() {
  const p = collectNewRunPayload();
  const refOnly = isOnlyReferenceSelected(p.datasets || []);
  const parts = ['massive-ingest runs start'];
  if (p.name) parts.push(`--name ${shellQuote(p.name)}`);
  if (!refOnly) {
    if (p.dates) {
      const tokens = String(p.dates).split(/[\s,]+/).filter(Boolean).map(shellQuote);
      if (tokens.length) parts.push(`--dates ${tokens.join(' ')}`);
    } else if (p.start_date && p.end_date) {
      parts.push(`--start ${shellQuote(p.start_date)} --end ${shellQuote(p.end_date)}`);
    }
  }
  if (p.datasets?.length) parts.push(`--datasets ${p.datasets.join(' ')}`);
  if (p.tasks > 1) parts.push(`--tasks ${p.tasks}`);
  if (p.workers > 1) parts.push(`--workers ${p.workers}`);
  if (p.force) parts.push('--force');
  if (p.dry_run) parts.push('--dry-run');
  els.cliPreview.textContent = parts.join(' ');
}

function scheduleEstimate() {
  if (els.newRunModal.classList.contains('hidden')) return;
  if (state.estimateTimer) clearTimeout(state.estimateTimer);
  state.estimateTimer = setTimeout(fetchEstimate, 250);
}

async function fetchEstimate() {
  if (state.estimateAbort) state.estimateAbort.abort();
  const payload = collectNewRunPayload();
  if (!payload.datasets.length) {
    els.estimateHeadline.className = 'estimate-headline error';
    els.estimateHeadline.textContent = 'Select at least one dataset to estimate skips.';
    els.estimateSource.textContent = '';
    els.estimateBarSkip.style.width = '0%';
    els.estimateBarExpand.style.width = '0%';
    els.estimateBarIngest.style.width = '0%';
    els.estimateBreakdown.innerHTML = '';
    return;
  }

  const controller = new AbortController();
  state.estimateAbort = controller;
  els.estimateHeadline.className = 'estimate-headline';
  els.estimateHeadline.textContent = 'Calculating already-ingested fraction…';

  try {
    const resp = await fetch('/api/runs/estimate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      signal: controller.signal,
    });
    if (state.estimateAbort !== controller) return;
    if (!resp.ok) {
      let errMsg = `HTTP ${resp.status}`;
      try {
        const errBody = await resp.json();
        if (errBody?.error) errMsg = String(errBody.error);
      } catch {
        // non-JSON error body
      }
      if (state.estimateAbort !== controller) return;
      throw new Error(errMsg);
    }
    const data = await resp.json();
    if (state.estimateAbort !== controller) return;
    const total = Number(data.total_files || 0);
    const skipped = Number(data.skipped_files || 0);
    const legacy = Number(data.legacy_upgrade_files || 0);
    const fresh = Math.max(0, Number(data.to_ingest_files || 0) - legacy);

    if (total === 0) {
      els.estimateHeadline.textContent = 'No published trading dates in selection (0 files).';
      els.estimateBarSkip.style.width = '0%';
      els.estimateBarExpand.style.width = '0%';
      els.estimateBarIngest.style.width = '0%';
      els.estimateBreakdown.innerHTML = '';
      els.estimateSource.textContent = data.calendar_source === 'massive_s3' ? 'Massive S3 exact' : 'NYSE estimate';
      return;
    }

    const pctSkip = (skipped / total) * 100;
    const pctLegacy = (legacy / total) * 100;
    const pctFresh = (fresh / total) * 100;
    els.estimateBarSkip.style.width = `${pctSkip}%`;
    els.estimateBarExpand.style.width = `${pctLegacy}%`;
    els.estimateBarIngest.style.width = `${pctFresh}%`;

    if (data.force) {
      els.estimateHeadline.className = 'estimate-headline';
      els.estimateHeadline.textContent = `0.0% skipped (force re-ingest) — ${total} file(s) will download`;
    } else if (skipped === total) {
      els.estimateHeadline.className = 'estimate-headline all-skip';
      els.estimateHeadline.textContent = `100% skipped — all ${total} full-market file(s) already ingested`;
    } else {
      const legacyNote = legacy > 0 ? ` (${legacy} legacy upgrade)` : '';
      const skipPct = Number.isFinite(data.skip_percent) ? data.skip_percent : pctSkip;
      els.estimateHeadline.className = 'estimate-headline';
      els.estimateHeadline.textContent =
        `${skipPct.toFixed(1)}% skipped — ${skipped} / ${total} already ingested · ${data.to_ingest_files} to run${legacyNote}`;
    }

    if (data.calendar_source === 'reference_snapshot') {
      els.estimateSource.textContent = 'Massive REST snapshot';
    } else if (data.calendar_source === 'massive_s3') {
      els.estimateSource.textContent = `Massive S3 exact · ${data.date_count}d`;
    } else {
      els.estimateSource.textContent = `NYSE calendar est. · ${data.date_count}d`;
    }

    els.estimateBreakdown.innerHTML = (data.by_dataset || [])
      .map((ds) => {
        const cls = ds.legacy_upgrade > 0 ? 'warn' : (ds.skipped === ds.total && ds.total > 0 ? '' : 'ds');
        return `<span class="scope-tag ${cls}">${esc(shortDataset(ds.dataset))}: ${ds.skipped}/${ds.total} skip</span>`;
      })
      .join('');
  } catch (err) {
    if (err.name === 'AbortError' || state.estimateAbort !== controller) return;
    els.estimateHeadline.className = 'estimate-headline error';
    els.estimateHeadline.textContent = `Estimate unavailable: ${err.message}`;
    els.estimateSource.textContent = '';
    els.estimateBreakdown.innerHTML = '';
  }
}

/* -------------------------------------------------------------------------- */
/* Run Detail Modal                                                           */
/* -------------------------------------------------------------------------- */

function renderRunDetail(run) {
  els.detailTitle.textContent = run.name || run.run_id;
  const rawStatus = String(run.status || 'unknown').toLowerCase();
  const safeStatus = Object.hasOwn(STATUS_SORT_RANK, rawStatus) ? rawStatus : 'unknown';
  els.detailStatusBadge.className = `status-pill status-${safeStatus}`;
  els.detailStatusBadge.textContent = rawStatus;

  const s = run.summary || {};
  const shardRows = (run.shards || [])
    .map(
      (sh) => `
      <tr>
        <td class="cell-mono">#${sh.shard_index}/${sh.shard_count}</td>
        <td>${statusPillHtml(sh.status)}</td>
        <td class="cell-mono">${esc(sh.current_phase || '—')}</td>
        <td class="cell-mono">${esc(sh.current_dataset ? `${shortDataset(sh.current_dataset)} ${sh.current_date || ''}` : '—')}</td>
        <td class="cell-mono">${sh.ingested} / ${sh.skipped} / ${sh.failed}</td>
        <td class="cell-mono">${fmtInt(sh.rows)} (${fmtBytes(sh.silver_bytes)})</td>
      </tr>
    `
    )
    .join('');

  const eventRows = (run.recent_events || [])
    .map(
      (ev) => `
      <tr>
        <td class="cell-mono">${esc(fmtRelativeTime(ev.ts))}</td>
        <td class="cell-mono">#${ev.shard}</td>
        <td class="cell-mono">${esc(ev.action)}</td>
        <td class="cell-mono">${esc(shortDataset(ev.dataset))}</td>
        <td class="cell-mono">${esc(ev.date)}</td>
        <td class="cell-mono">${esc(ev.detail || '')}${ev.rows ? ` · ${fmtInt(ev.rows)} rows` : ''}${ev.silver_bytes ? ` · ${fmtBytes(ev.silver_bytes)}` : ''}</td>
      </tr>
    `
    )
    .join('');

  els.detailBody.innerHTML = `
    ${run.error ? `<div class="alert-banner inline-alert">${esc(run.error)}</div>` : ''}
    <div class="detail-grid">
      <div class="stat-card">
        <span class="stat-label">Ingested / Skipped</span>
        <span class="stat-value">${s.ingested || 0} / ${s.skipped || 0}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">Failed / Discovered</span>
        <span class="stat-value">${s.failed || 0} / ${s.discovered || 0}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">Total Rows</span>
        <span class="stat-value">${fmtInt(s.rows || 0)}</span>
      </div>
      <div class="stat-card">
        <span class="stat-label">Silver Size</span>
        <span class="stat-value">${fmtBytes(s.silver_bytes || 0)}</span>
      </div>
    </div>

    <div class="cli-preview-box">
      <div class="cli-preview-head">
        <span>CLI COMMAND (${esc(run.backend)} &middot; gen ${run.generation})</span>
        <button type="button" class="btn btn-ghost btn-xs" id="btn-copy-detail-cli">Copy</button>
      </div>
      <code class="cli-preview-code">${esc(run.cli_command)}</code>
    </div>

    <div class="form-section">
      <span class="section-heading">Shards (${(run.shards || []).length} / ${s.shards_expected || 1})</span>
      <div class="sub-table-wrap">
        <table class="data-table">
          <thead>
            <tr>
              <th>SHARD</th><th>STATUS</th><th>PHASE</th><th>CURRENT</th><th>ING / SKIP / FAIL</th><th>ROWS (SIZE)</th>
            </tr>
          </thead>
          <tbody>
            ${shardRows || '<tr><td colspan="6" class="muted-mono" style="padding:12px">Waiting for shard heartbeat…</td></tr>'}
          </tbody>
        </table>
      </div>
    </div>

    <div class="form-section">
      <span class="section-heading">Recent File Events</span>
      <div class="sub-table-wrap">
        <table class="data-table">
          <thead>
            <tr>
              <th>TIME</th><th>SHARD</th><th>ACTION</th><th>DATASET</th><th>DATE</th><th>DETAIL</th>
            </tr>
          </thead>
          <tbody>
            ${eventRows || '<tr><td colspan="6" class="muted-mono" style="padding:12px">No file events yet.</td></tr>'}
          </tbody>
        </table>
      </div>
    </div>
  `;

  els.detailActionsLeft.innerHTML = renderActionButtons(run);
  const copyBtn = document.getElementById('btn-copy-detail-cli');
  if (copyBtn) {
    copyBtn.addEventListener('click', async () => {
      try {
        if (!navigator.clipboard?.writeText) throw new Error('Clipboard unavailable');
        await navigator.clipboard.writeText(run.cli_command || '');
        copyBtn.textContent = 'Copied!';
      } catch {
        copyBtn.textContent = 'Copy failed';
      }
      setTimeout(() => { copyBtn.textContent = 'Copy'; }, 1200);
    });
  }
}

async function openRunDetail(runId) {
  if (state.detailAbort) state.detailAbort.abort();
  const controller = new AbortController();
  const seq = ++state.detailSeq;
  state.detailAbort = controller;
  state.selectedRunId = runId;
  els.detailModal.classList.remove('hidden');
  try {
    const data = await apiJson(`/api/runs/${encodeURIComponent(runId)}`, {
      signal: controller.signal,
    });
    if (seq !== state.detailSeq) return;
    renderRunDetail(data);
  } catch (err) {
    if (err?.name === 'AbortError' || seq !== state.detailSeq) return;
    els.detailBody.innerHTML = `<div class="alert-banner inline-alert">${esc(err.message)}</div>`;
  } finally {
    if (state.detailAbort === controller) state.detailAbort = null;
  }
}

async function handleRunAction(action, runId) {
  if (action === 'delete') {
    const ok = window.confirm(`Delete run "${runId}"?\nActive executions will be cancelled and run metadata removed. Ingested Parquet data is NOT deleted.`);
    if (!ok) return;
  }
  try {
    showBanner('', null, 'runs');
    if (action === 'delete') {
      await apiJson(`/api/runs/${encodeURIComponent(runId)}`, { method: 'DELETE' });
      if (state.selectedRunId === runId) {
        state.selectedRunId = null;
        els.detailModal.classList.add('hidden');
      }
    } else {
      await apiJson(`/api/runs/${encodeURIComponent(runId)}/${action}`, { method: 'POST' });
    }
    await refreshRuns();
    if (state.selectedRunId === runId && !els.detailModal.classList.contains('hidden')) {
      await refreshSelectedRunDetail();
    }
  } catch (err) {
    showBanner(`${action.toUpperCase()} failed: ${err.message}`, null, 'runs');
  }
}

async function handleClearHistory() {
  const activeRuns = state.runs.filter((r) => isActiveStatus(r.status));
  const finishedRuns = state.runs.filter((r) => !isActiveStatus(r.status));
  if (finishedRuns.length === 0) return;

  const message = activeRuns.length === 0
    ? `Clear all ${finishedRuns.length} run(s) from run history?\n\nOnly run metadata under _meta/_runs/ is removed. Ingested Silver Parquet data is NOT deleted.`
    : `Clear ${finishedRuns.length} finished run(s) from history?\n\n${activeRuns.length} active run(s) will keep running. Ingested Silver Parquet data is NOT deleted.`;

  if (!window.confirm(message)) return;
  try {
    showBanner('', null, 'runs');
    const res = await apiJson('/api/runs', { method: 'DELETE' });
    const deletedIds = res.deleted_run_ids || [];
    if (state.selectedRunId && deletedIds.includes(state.selectedRunId)) {
      state.selectedRunId = null;
      els.detailModal.classList.add('hidden');
    }
    await refreshRuns();
  } catch (err) {
    showBanner(`CLEAR HISTORY failed: ${err.message}`, null, 'runs');
  }
}

/* -------------------------------------------------------------------------- */
/* Data Loading & Polling                                                     */
/* -------------------------------------------------------------------------- */

async function refreshMeta(force = false) {
  try {
    state.meta = await apiJson(`/api/meta${force ? '?refresh=1' : ''}`);
    renderNewRunOptions();
  } catch (err) {
    showBanner(`Failed loading metadata: ${err.message}`, () => refreshMeta(force), 'meta');
  }
}

function stopPollTimer() {
  if (state.pollTimer) {
    clearTimeout(state.pollTimer);
    state.pollTimer = null;
  }
}

async function refreshSelectedRunDetail() {
  const rid = state.selectedRunId;
  if (!rid || els.detailModal.classList.contains('hidden')) return;
  if (state.detailAbort) state.detailAbort.abort();
  const controller = new AbortController();
  state.detailAbort = controller;
  const seq = ++state.detailSeq;
  try {
    const data = await apiJson(`/api/runs/${encodeURIComponent(rid)}`, {
      signal: controller.signal,
    });
    if (
      seq === state.detailSeq &&
      state.selectedRunId === rid &&
      !els.detailModal.classList.contains('hidden')
    ) {
      renderRunDetail(data);
    }
  } catch (err) {
    if (err.name === 'AbortError') return;
    if (
      seq === state.detailSeq &&
      state.selectedRunId === rid &&
      !els.detailModal.classList.contains('hidden')
    ) {
      els.detailBody.innerHTML = `<div class="alert-banner inline-alert">${esc(err.message)}</div>`;
    }
  } finally {
    if (state.detailAbort === controller) {
      state.detailAbort = null;
    }
  }
}

async function refreshRuns() {
  if (state.pollInFlight) {
    state.pollPending = true;
    return;
  }
  state.pollInFlight = true;
  state.pollPending = false;
  try {
    const data = await apiJson('/api/runs');
    state.runs = data.runs || [];
    showBanner('', null, 'runs');
    renderRunsTable();
    if (state.selectedRunId && !els.detailModal.classList.contains('hidden')) {
      refreshSelectedRunDetail();
    }
  } catch (err) {
    showBanner(`Failed fetching runs: ${err.message}`, () => refreshRuns(), 'runs');
  } finally {
    state.pollInFlight = false;
  }
  if (state.pollPending) {
    state.pollPending = false;
    await refreshRuns();
    return;
  }
  scheduleQuietPoll();
}

function scheduleQuietPoll() {
  stopPollTimer();
  if (document.hidden || state.view !== 'runs') return;
  const hasActive = state.runs.some((r) => isExecutingRun(r));
  if (!hasActive && Date.now() - state.lastInteractionMs >= IDLE_SLEEP_AFTER_MS) {
    state.pollingPausedForIdle = true;
    return;
  }
  state.pollingPausedForIdle = false;
  const delayMs = hasActive ? POLL_ACTIVE_MS : POLL_IDLE_MS;
  state.pollTimer = setTimeout(() => {
    if (document.hidden || state.view !== 'runs') return;
    refreshRuns();
  }, delayMs);
}

function syncSearchUI() {
  const val = state.searchByView[state.view] || '';
  els.searchInput.value = val;
  els.searchInput.placeholder = state.view === 'runs' ? 'Search runs…' : 'Filter table rows…';
  if (els.searchClear) {
    els.searchClear.classList.toggle('hidden', !val);
  }
}

function closeModalById(id) {
  document.getElementById(id)?.classList.add('hidden');
  if (id === 'detail-modal') {
    state.selectedRunId = null;
    if (state.detailAbort) state.detailAbort.abort();
  }
  if (id === 'new-run-modal') {
    if (state.estimateTimer) {
      clearTimeout(state.estimateTimer);
      state.estimateTimer = null;
    }
    if (state.estimateAbort) {
      state.estimateAbort.abort();
      state.estimateAbort = null;
    }
  }
}

function switchView(view, { updateUrl = true } = {}) {
  state.view = view;
  state.lastInteractionMs = Date.now();
  state.pollingPausedForIdle = false;
  document.querySelectorAll('.view-tab-btn').forEach((btn) => {
    const active = btn.dataset.view === view;
    btn.classList.toggle('active', active);
    btn.setAttribute('aria-selected', String(active));
  });
  els.runsView.classList.toggle('hidden', view !== 'runs');
  els.ingestedView.classList.toggle('hidden', view !== 'ingested');
  els.btnClearHistory.classList.toggle('hidden', view !== 'runs');
  if (els.batchEtaPill && view !== 'runs') {
    els.batchEtaPill.classList.add('hidden');
  }
  syncSearchUI();
  if (updateUrl) syncStateToUrl();
  if (view === 'ingested') {
    refreshIngested(true);
    scheduleQuietPoll();
  } else {
    renderRunsTable();
    refreshRuns();
  }
}

/* -------------------------------------------------------------------------- */
/* Event Wiring                                                               */
/* -------------------------------------------------------------------------- */

function wireEvents() {
  document.querySelectorAll('.view-tab-btn').forEach((btn) => {
    btn.addEventListener('click', () => switchView(btn.dataset.view));
  });

  els.searchInput.addEventListener('input', () => {
    state.searchByView[state.view] = els.searchInput.value;
    if (els.searchClear) {
      els.searchClear.classList.toggle('hidden', !els.searchInput.value);
    }
    if (state.view === 'runs') {
      renderRunsTable();
    } else {
      renderIngestedTable();
    }
  });

  if (els.searchClear) {
    els.searchClear.addEventListener('click', () => {
      state.searchByView[state.view] = '';
      syncSearchUI();
      if (state.view === 'runs') {
        renderRunsTable();
      } else {
        renderIngestedTable();
      }
      els.searchInput.focus();
    });
  }

  document.querySelectorAll('th.sortable').forEach((th) => {
    th.addEventListener('click', () => {
      const key = th.dataset.sort;
      if (state.sortKey === key) {
        state.sortDir = state.sortDir === 'asc' ? 'desc' : 'asc';
      } else {
        state.sortKey = key;
        state.sortDir = key === 'name' || key === 'status' ? 'asc' : 'desc';
      }
      syncStateToUrl();
      renderRunsTable();
    });
  });

  document.querySelectorAll('th.ing-sortable').forEach((th) => {
    th.addEventListener('click', () => {
      const key = th.dataset.ingSort;
      if (state.ingestedSortKey === key) {
        state.ingestedSortDir = state.ingestedSortDir === 'asc' ? 'desc' : 'asc';
      } else {
        state.ingestedSortKey = key;
        state.ingestedSortDir = key === 'trading_date' || key === 'ingested_at_utc' ? 'desc' : 'asc';
      }
      syncStateToUrl();
      renderIngestedTable();
    });
  });

  els.btnClearHistory.addEventListener('click', handleClearHistory);

  els.btnNewRun.addEventListener('click', () => {
    showFormError('');
    els.newRunModal.classList.remove('hidden');
    renderNewRunOptions();
  });

  els.btnHelp.addEventListener('click', () => {
    els.helpModal.classList.remove('hidden');
  });

  document.querySelectorAll('[data-close]').forEach((btn) => {
    btn.addEventListener('click', () => closeModalById(btn.dataset.close));
  });

  document.querySelectorAll('.modal-backdrop').forEach((backdrop) => {
    backdrop.addEventListener('click', (ev) => {
      if (ev.target === backdrop) closeModalById(backdrop.id);
    });
  });

  document.addEventListener('keydown', (ev) => {
    if (ev.key !== 'Escape') return;
    const openIds = ['help-modal', 'file-modal', 'detail-modal', 'new-run-modal'];
    for (const id of openIds) {
      const el = document.getElementById(id);
      if (el && !el.classList.contains('hidden')) {
        ev.preventDefault();
        closeModalById(id);
        return;
      }
    }
  });

  // Runs table actions
  els.runsTbody.addEventListener('click', (ev) => {
    const actionBtn = ev.target.closest('button[data-action]');
    if (actionBtn) {
      ev.stopPropagation();
      handleRunAction(actionBtn.dataset.action, actionBtn.dataset.runId);
      return;
    }
    const row = ev.target.closest('tr[data-run-id]');
    if (row) openRunDetail(row.dataset.runId);
  });

  els.detailActionsLeft.addEventListener('click', (ev) => {
    const actionBtn = ev.target.closest('button[data-action]');
    if (actionBtn) handleRunAction(actionBtn.dataset.action, actionBtn.dataset.runId);
  });

  // Storage tree interactions (chevron toggles expand/collapse; row selects folder prefix)
  els.storageTree.addEventListener('click', (ev) => {
    const toggle = ev.target.closest('[data-tree-toggle]');
    if (toggle) {
      ev.stopPropagation();
      const tp = toggle.dataset.treeToggle;
      if (state.expandedFolders.has(tp)) {
        state.expandedFolders.delete(tp);
      } else {
        state.expandedFolders.add(tp);
      }
      renderIngestedTable();
      return;
    }
    const nodeBtn = ev.target.closest('[data-tree-path]');
    if (!nodeBtn) return;
    const p = nodeBtn.dataset.treePath;
    state.expandedFolders.add(p);
    state.ingestedPrefix = p === 'silver/' ? '' : p;
    refreshIngested(false);
  });

  els.ingestedBreadcrumb.addEventListener('click', (ev) => {
    const btn = ev.target.closest('[data-crumb-path]');
    if (!btn) return;
    const p = btn.dataset.crumbPath;
    state.ingestedPrefix = p === 'silver/' ? '' : p;
    refreshIngested(false);
  });

  els.ingestedTbody.addEventListener('click', (ev) => {
    const row = ev.target.closest('tr[data-file-dataset]');
    if (!row) return;
    openFileInspector(row.dataset.fileDataset, row.dataset.fileDate);
  });

  // New run modal interactions
  document.querySelectorAll('.seg-btn').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.seg-btn').forEach((b) => {
        b.classList.remove('active');
      });
      btn.classList.add('active');
      state.dateMode = btn.dataset.dateMode;
      els.dateRangeFields.classList.toggle('hidden', state.dateMode !== 'range');
      els.dateListFields.classList.toggle('hidden', state.dateMode !== 'list');
      updateCliPreview();
      scheduleEstimate();
    });
  });

  document.querySelectorAll('[data-preset]').forEach((btn) => {
    btn.addEventListener('click', () => applyDatePreset(btn.dataset.preset));
  });

  [els.runStart, els.runEnd, els.runDates, els.runForce].forEach((el) => {
    el.addEventListener('input', () => {
      updateCliPreview();
      scheduleEstimate();
    });
    el.addEventListener('change', () => {
      updateCliPreview();
      scheduleEstimate();
    });
  });

  [els.runName, els.runTasks, els.runWorkers, els.runDryRun].forEach((el) => {
    el.addEventListener('input', updateCliPreview);
    el.addEventListener('change', updateCliPreview);
  });

  els.btnCopyPreview.addEventListener('click', async () => {
    try {
      if (!navigator.clipboard?.writeText) throw new Error('Clipboard unavailable');
      await navigator.clipboard.writeText(els.cliPreview.textContent || '');
      els.btnCopyPreview.textContent = 'Copied!';
    } catch {
      els.btnCopyPreview.textContent = 'Copy failed';
    }
    setTimeout(() => { els.btnCopyPreview.textContent = 'Copy'; }, 1200);
  });

  els.newRunForm.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    showFormError('');
    const payload = collectNewRunPayload();
    if (!payload.datasets.length) {
      showFormError('Select at least one dataset.');
      return;
    }
    els.btnSubmitRun.disabled = true;
    els.btnSubmitRun.textContent = 'Launching…';
    try {
      const created = await apiJson('/api/runs', {
        method: 'POST',
        body: JSON.stringify(payload),
      });
      closeModalById('new-run-modal');
      switchView('runs');
      await refreshRuns();
      openRunDetail(created.run_id);
    } catch (err) {
      showFormError(err.message);
    } finally {
      els.btnSubmitRun.disabled = false;
      els.btnSubmitRun.textContent = 'Launch Run';
    }
  });
}

(async function init() {
  readStateFromUrl();
  wireEvents();

  let lastActivityTrackMs = 0;
  const onUserActivity = () => {
    const now = Date.now();
    if (now - lastActivityTrackMs < 5000 && !state.pollingPausedForIdle) return;
    lastActivityTrackMs = now;
    state.lastInteractionMs = now;
    if (state.pollingPausedForIdle) {
      state.pollingPausedForIdle = false;
      if (!document.hidden && state.view === 'runs') {
        refreshRuns();
      } else {
        scheduleQuietPoll();
      }
    }
  };
  ['pointerdown', 'keydown', 'focus'].forEach((evName) => {
    window.addEventListener(evName, onUserActivity, { passive: true });
  });

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
      stopPollTimer();
      return;
    }
    state.lastInteractionMs = Date.now();
    state.pollingPausedForIdle = false;
    if (state.view === 'runs') {
      refreshRuns();
    } else {
      refreshIngested(false);
      scheduleQuietPoll();
    }
  });

  if (state.view === 'ingested') {
    await Promise.all([
      refreshMeta(false),
      refreshRuns(),
      switchView('ingested', { updateUrl: false }),
    ]);
  } else {
    await Promise.all([refreshMeta(false), refreshRuns()]);
  }
})();
