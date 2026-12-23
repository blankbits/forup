const state = {
  view: 'runs', // 'runs' | 'ingested'
  meta: null,
  runs: [],
  filterTab: 'all',
  search: '',
  sortKey: 'updated_at_utc',
  sortDir: 'desc',
  selectedRunId: null,
  dateMode: 'range',
  selectedUniverses: new Set(['SP500']),
  allMarket: false,
  pollTimer: null,
  // Ingested browser state
  ingested: null,
  ingestedPrefix: '',
  ingestedSymbol: '',
  ingestedSortKey: 'trading_date',
  ingestedSortDir: 'desc',
  expandedFolders: new Set(['silver/', 'silver/us_stocks_sip/']),
  // Estimator state
  estimateTimer: null,
  estimateAbort: null,
  symbolFilterTimer: null,
  lakeDirty: false,
  lastIngestedTotal: null,
};

const els = {
  runsView: document.getElementById('runs-view'),
  ingestedView: document.getElementById('ingested-view'),
  runsSubbarMeta: document.getElementById('runs-subbar-meta'),
  errorBanner: document.getElementById('error-banner'),
  runsTbody: document.getElementById('runs-tbody'),
  tableEmpty: document.getElementById('table-empty'),
  searchInput: document.getElementById('search-input'),
  searchCount: document.getElementById('search-count'),
  footerStatus: document.getElementById('footer-status'),
  btnClearHistory: document.getElementById('btn-clear-history'),
  btnNewRun: document.getElementById('btn-new-run'),
  btnHelp: document.getElementById('btn-help'),
  // Ingested browser
  storageTree: document.getElementById('storage-tree'),
  btnTreeRoot: document.getElementById('btn-tree-root'),
  ingestedBreadcrumb: document.getElementById('ingested-breadcrumb'),
  ingestedSymbolInput: document.getElementById('ingested-symbol-input'),
  btnClearSymbolFilter: document.getElementById('btn-clear-symbol-filter'),
  ingestedErrorBanner: document.getElementById('ingested-error-banner'),
  symbolSummaryBar: document.getElementById('symbol-summary-bar'),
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
  universeChips: document.getElementById('universe-chips'),
  btnToggleAllMarket: document.getElementById('btn-toggle-all-market'),
  runSymbols: document.getElementById('run-symbols'),
  dateRangeFields: document.getElementById('date-range-fields'),
  dateListFields: document.getElementById('date-list-fields'),
  runStart: document.getElementById('run-start'),
  runEnd: document.getElementById('run-end'),
  runDates: document.getElementById('run-dates'),
  datasetChecks: document.getElementById('dataset-checks'),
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

function isActiveStatus(st) {
  return st === 'queued' || st === 'running' || st === 'pausing';
}

function statusPillHtml(status) {
  const st = String(status || 'unknown').toLowerCase();
  const pulse = isActiveStatus(st) ? '<span class="pulse-dot"></span>' : '';
  return `<span class="status-pill status-${esc(st)}">${pulse}${esc(st)}</span>`;
}

function showBanner(msg, target = els.errorBanner) {
  if (!msg) {
    target.classList.add('hidden');
    target.textContent = '';
    return;
  }
  target.textContent = msg;
  target.classList.remove('hidden');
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
  const q = state.search.trim().toLowerCase();
  const filtered = state.runs.filter((r) => {
    if (state.filterTab === 'active' && !isActiveStatus(r.status)) return false;
    if (state.filterTab === 'paused' && r.status !== 'paused' && r.status !== 'pausing') return false;
    if (state.filterTab === 'completed' && r.status !== 'completed') return false;
    if (state.filterTab === 'failed' && r.status !== 'failed' && r.status !== 'cancelled') return false;
    if (!q) return true;
    const hay = [
      r.run_id,
      r.name,
      r.status,
      ...(r.spec?.universes || []),
      ...(r.spec?.symbols || []),
      ...(r.spec?.datasets || []),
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
      case 'status':
        va = a.status;
        vb = b.status;
        break;
      case 'dates':
        va = a.spec?.start_date || '';
        vb = b.spec?.start_date || '';
        break;
      case 'progress': {
        const pa = a.summary?.discovered ? (a.summary.ingested + a.summary.skipped) / a.summary.discovered : 0;
        const pb = b.summary?.discovered ? (b.summary.ingested + b.summary.skipped) / b.summary.discovered : 0;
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

function renderScopeTags(spec) {
  const tags = [];
  for (const u of spec?.universes || []) {
    tags.push(`<span class="scope-tag">${esc(u)}</span>`);
  }
  const syms = spec?.symbols || [];
  if (syms.length > 0) {
    const label = syms.length <= 4 ? syms.join(', ') : `${syms.slice(0, 3).join(', ')} +${syms.length - 3}`;
    tags.push(`<span class="scope-tag">${esc(label)}</span>`);
  }
  if (tags.length === 0) {
    tags.push('<span class="scope-tag">ALL</span>');
  }
  return tags.join('');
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
  if (run.status === 'running' || run.status === 'queued') {
    buttons.push(
      `<button type="button" class="btn btn-amber btn-xs" data-action="pause" data-run-id="${esc(run.run_id)}" title="Signal shards to pause cleanly after current file">Pause</button>`
    );
  }
  if (run.status === 'paused' || run.status === 'failed' || run.status === 'cancelled') {
    buttons.push(
      `<button type="button" class="btn btn-green btn-xs" data-action="resume" data-run-id="${esc(run.run_id)}" title="Launch a new generation skipping verified files">Resume</button>`
    );
  }
  buttons.push(
    `<button type="button" class="btn btn-danger btn-xs" data-action="delete" data-run-id="${esc(run.run_id)}" title="Cancel active execution and delete run metadata (keeps ingested Parquet files)">Delete</button>`
  );
  return `<div class="btn-row">${buttons.join('')}</div>`;
}

function renderRunsTable() {
  const rows = filteredRuns();
  if (state.view === 'runs') {
    els.searchCount.textContent = `${rows.length} / ${state.runs.length}`;
  }
  const activeCount = state.runs.filter((r) => isActiveStatus(r.status)).length;
  els.runsSubbarMeta.textContent = `${activeCount} active · ${state.runs.length} total`;
  els.btnClearHistory.disabled = state.runs.length === 0;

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
        ? 'No ingestion runs yet. Click "+ New Run" to kick off raw trades, quotes, or bar ingestion.'
        : 'No runs match the active filter.';
    els.tableEmpty.classList.remove('hidden');
    return;
  }

  els.tableEmpty.classList.add('hidden');
  els.runsTbody.innerHTML = rows
    .map((r) => {
      const s = r.summary || {};
      const total = Math.max(s.discovered || 0, (s.ingested || 0) + (s.skipped || 0) + (s.failed || 0));
      const pctOk = total > 0 ? Math.min(100, ((s.ingested || 0) / total) * 100) : 0;
      const pctSkip = total > 0 ? Math.min(100 - pctOk, ((s.skipped || 0) / total) * 100) : 0;
      const pctFail = total > 0 ? Math.min(100 - pctOk - pctSkip, ((s.failed || 0) / total) * 100) : 0;
      const dsTags = (r.spec?.datasets || [])
        .map((d) => `<span class="scope-tag ds">${esc(shortDataset(d))}</span>`)
        .join('');
      const progText = total > 0
        ? `${s.ingested || 0} ok · ${s.skipped || 0} skip${s.failed ? ` · ${s.failed} fail` : ''} / ${total}`
        : `${s.shards_reported || 0}/${s.shards_expected || 1} shards`;

      return `
        <tr data-run-id="${esc(r.run_id)}">
          <td>
            <span class="cell-run-name">${esc(r.name || r.run_id)}</span>
            <span class="cell-run-id">${esc(r.run_id)}</span>
          </td>
          <td>${statusPillHtml(r.status)}</td>
          <td>${renderScopeTags(r.spec)}</td>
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
          <td>
            <span class="cell-mono">${esc(fmtRelativeTime(r.updated_at_utc))}</span>
            <span class="cell-sub">gen ${r.generation || 1}</span>
          </td>
          <td class="cell-actions">${renderActionButtons(r)}</td>
        </tr>
      `;
    })
    .join('');
}

/* -------------------------------------------------------------------------- */
/* Ingested Data Browser View                                                 */
/* -------------------------------------------------------------------------- */

function renderStorageTreeNode(node, depth = 0) {
  const hasChildren = (node.children || []).length > 0;
  const isExpanded = state.expandedFolders.has(node.path) || depth < 2;
  const isActive = state.ingestedPrefix === node.path || (node.path === 'silver/' && !state.ingestedPrefix);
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
  const prefix = state.ingestedPrefix || 'silver/';
  const parts = prefix.replace(/\/$/, '').split('/').filter(Boolean);
  const crumbs = [];
  let acc = '';
  parts.forEach((part, idx) => {
    acc += `${part}/`;
    if (idx > 0) crumbs.push('<span class="crumb-sep">/</span>');
    crumbs.push(`<button type="button" class="crumb-btn" data-crumb-path="${esc(acc)}">${esc(part)}</button>`);
  });
  els.ingestedBreadcrumb.innerHTML = crumbs.join('');
}

function renderSymbolSummary() {
  const data = state.ingested;
  if (!data || !(data.symbol_filter || []).length) {
    els.symbolSummaryBar.classList.add('hidden');
    els.symbolSummaryBar.innerHTML = '';
    return;
  }

  const rows = (data.symbol_summary || []).map((item) => {
    const entries = Object.entries(item.datasets || {});
    if (entries.length === 0) {
      return `
        <div class="symbol-summary-row">
          <span class="symbol-summary-sym">${esc(item.symbol)}</span>
          <span class="symbol-ds-group empty">No ingested files cover this symbol</span>
        </div>
      `;
    }
    const groups = entries.map(([ds, dates]) => {
      const shown = dates.slice(0, 8).join(', ');
      const extra = dates.length > 8 ? ` (+${dates.length - 8} more)` : '';
      return `<span class="symbol-ds-group"><strong>${esc(shortDataset(ds))} (${dates.length}d):</strong> ${esc(shown)}${esc(extra)}</span>`;
    });
    return `
      <div class="symbol-summary-row">
        <span class="symbol-summary-sym">${esc(item.symbol)}</span>
        ${groups.join('')}
      </div>
    `;
  });
  els.symbolSummaryBar.innerHTML = rows.join('');
  els.symbolSummaryBar.classList.remove('hidden');
}

function renderIngestedTable() {
  const data = state.ingested;
  if (!data) return;

  els.ingestedStorageUri.textContent = data.storage_uri || '';
  renderBreadcrumb();
  renderSymbolSummary();

  if (data.tree) {
    els.storageTree.innerHTML = renderStorageTreeNode(data.tree, 0);
  }

  const q = state.search.trim().toLowerCase();
  let files = [...(data.files || [])];
  if (state.view === 'ingested' && q) {
    files = files.filter((f) => {
      const hay = [
        f.storage_path,
        f.dataset,
        f.trading_date,
        f.ingested_at_utc,
        ...(f.universes || []),
        ...(f.explicit_symbols || []),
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
    els.ingestedEmpty.textContent = state.ingestedSymbol
      ? `No ingested files found covering ${state.ingestedSymbol}.`
      : 'No ingested Parquet files match this path.';
    els.ingestedEmpty.classList.remove('hidden');
  } else {
    els.ingestedEmpty.classList.add('hidden');
    els.ingestedTbody.innerHTML = files
      .map((f) => {
        const scopeTags = [];
        if (f.is_full_market) {
          scopeTags.push('<span class="scope-tag">ALL</span>');
        } else {
          for (const u of f.universes || []) {
            scopeTags.push(`<span class="scope-tag">${esc(u)}</span>`);
          }
          if ((f.symbol_preview || []).length > 0 && !(f.universes || []).length) {
            const label = f.symbol_count <= 4
              ? f.symbol_preview.join(', ')
              : `${f.symbol_preview.slice(0, 3).join(', ')} +${f.symbol_count - 3}`;
            scopeTags.push(`<span class="scope-tag">${esc(label)}</span>`);
          }
          if (f.symbol_count !== null && f.symbol_count !== undefined) {
            scopeTags.push(`<span class="muted-mono">${f.symbol_count} sym</span>`);
          }
        }
        if (!f.verified) {
          scopeTags.push('<span class="scope-tag warn">UNVERIFIED</span>');
        }
        const ratio = f.source_size_bytes > 0 && f.silver_size_bytes > 0
          ? `${(f.source_size_bytes / f.silver_size_bytes).toFixed(1)}× smaller`
          : '';
        return `
          <tr data-file-dataset="${esc(f.dataset)}" data-file-date="${esc(f.trading_date)}">
            <td class="cell-path" title="${esc(f.silver_uri)}">${esc(f.storage_path)}</td>
            <td><span class="scope-tag ds">${esc(shortDataset(f.dataset))}</span></td>
            <td class="cell-mono">${esc(f.trading_date)}</td>
            <td class="cell-mono">${esc(fmtUtcTimestamp(f.ingested_at_utc))}</td>
            <td>${scopeTags.join('')}</td>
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
    `${data.total_files} file(s) · ${fmtInt(data.total_rows)} rows · ${fmtBytes(data.total_silver_bytes)} Silver Parquet`;
}

async function refreshIngested(force = false) {
  const params = new URLSearchParams();
  if (force) params.set('refresh', '1');
  if (state.ingestedPrefix && state.ingestedPrefix !== 'silver/') {
    params.set('prefix', state.ingestedPrefix);
  }
  if (state.ingestedSymbol.trim()) {
    params.set('symbol', state.ingestedSymbol.trim());
  }
  try {
    showBanner('', els.ingestedErrorBanner);
    state.ingested = await apiJson(`/api/ingested?${params.toString()}`);
    renderIngestedTable();
  } catch (err) {
    showBanner(`Failed loading ingested files: ${err.message}`, els.ingestedErrorBanner);
  }
}

async function openFileInspector(dataset, tradingDate) {
  els.fileModalTitle.textContent = `${shortDataset(dataset)} · ${tradingDate}`;
  els.fileModalBadge.textContent = 'Loading…';
  els.fileModalBody.innerHTML = '<div class="muted-mono">Loading receipt and symbols…</div>';
  els.fileModal.classList.remove('hidden');

  try {
    const data = await apiJson(
      `/api/ingested/symbols?dataset=${encodeURIComponent(dataset)}&date=${encodeURIComponent(tradingDate)}`
    );
    const f = data.file;
    const syms = data.symbols || [];
    els.fileModalBadge.textContent = data.is_full_market ? 'FULL MARKET' : `${syms.length} symbols`;
    const missingHtml = (f.missing_tickers || []).length > 0
      ? `<div class="alert-banner inline-alert">Missing tickers: ${esc(f.missing_tickers.join(', '))}</div>`
      : '';
    const symGrid = data.is_full_market
      ? '<div class="muted-mono">Unfiltered full-market file (contains all published symbols).</div>'
      : `<div id="inspector-symbol-grid" class="symbol-grid">${syms.map((s) => `<span class="symbol-chip">${esc(s)}</span>`).join('')}</div>`;
    els.fileModalBody.innerHTML = `
      <div class="detail-grid">
        <div class="stat-card">
          <span class="stat-label">Ingested (UTC)</span>
          <span class="stat-value" style="font-size:11.5px">${esc(fmtUtcTimestamp(f.ingested_at_utc))}</span>
        </div>
        <div class="stat-card">
          <span class="stat-label">Rows</span>
          <span class="stat-value">${fmtInt(f.row_count)}</span>
        </div>
        <div class="stat-card">
          <span class="stat-label">Silver Size</span>
          <span class="stat-value">${fmtBytes(f.silver_size_bytes)}</span>
        </div>
        <div class="stat-card">
          <span class="stat-label">Source .csv.gz</span>
          <span class="stat-value">${fmtBytes(f.source_size_bytes)}</span>
        </div>
      </div>
      <div class="cli-preview-box">
        <div class="cli-preview-head"><span>GCS URI &amp; ETAG</span></div>
        <code class="cli-preview-code">${esc(f.silver_uri)}\nETag: ${esc(f.source_etag || '—')}</code>
      </div>
      ${missingHtml}
      <div class="form-section">
        <div class="form-label-row">
          <span class="section-heading">Covered Symbols (${data.is_full_market ? 'ALL' : syms.length})</span>
          ${data.is_full_market ? '' : '<input id="inspector-sym-filter" type="text" class="form-input mono" style="max-width:180px;padding:4px 7px" placeholder="Filter symbol…" />'}
        </div>
        ${symGrid}
      </div>
    `;
    const filterInp = document.getElementById('inspector-sym-filter');
    const gridEl = document.getElementById('inspector-symbol-grid');
    if (filterInp && gridEl) {
      filterInp.addEventListener('input', () => {
        const q = filterInp.value.trim().toUpperCase();
        const filtered = q ? syms.filter((s) => s.includes(q)) : syms;
        gridEl.innerHTML = filtered.map((s) => `<span class="symbol-chip">${esc(s)}</span>`).join('');
      });
    }
  } catch (err) {
    els.fileModalBadge.textContent = 'Error';
    els.fileModalBody.innerHTML = `<div class="alert-banner inline-alert">${esc(err.message)}</div>`;
  }
}

/* -------------------------------------------------------------------------- */
/* New Run Modal & Dynamic Skip-Fraction Estimator                            */
/* -------------------------------------------------------------------------- */

function renderNewRunOptions() {
  if (!state.meta) return;
  els.backendPill.textContent = state.meta.backend;

  const universes = state.meta.universes || [];
  els.universeChips.innerHTML = universes
    .map((u) => {
      const selected = !state.allMarket && state.selectedUniverses.has(u.universe_id);
      return `
        <button type="button" class="uni-chip ${selected ? 'selected' : ''}" data-universe="${esc(u.universe_id)}">
          <span>${esc(u.universe_id)}</span>
          <span class="chip-meta">${u.active_count || '?'} active</span>
        </button>
      `;
    })
    .join('');
  if (universes.length === 0) {
    els.universeChips.innerHTML = `<span class="muted-mono">${esc(state.meta.universe_error || 'No universes loaded')}</span>`;
  }

  els.btnToggleAllMarket.textContent = state.allMarket ? 'ALL Market Selected ✓' : 'Use Full Market (ALL)';
  els.btnToggleAllMarket.classList.toggle('btn-primary', state.allMarket);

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
        updateCliPreview();
        scheduleEstimate();
      });
    });
  }

  if (!els.runStart.value || !els.runEnd.value) {
    applyDatePreset('5d');
  } else {
    updateCliPreview();
    scheduleEstimate();
  }
}

function applyDatePreset(preset) {
  const sp500 = (state.meta?.universes || []).find((u) => u.universe_id === 'SP500');
  const endStr = sp500?.coverage_end || new Date().toISOString().slice(0, 10);
  const endDate = new Date(`${endStr}T00:00:00Z`);
  let startStr = endStr;
  if (preset === '5d') {
    const s = new Date(endDate);
    s.setUTCDate(s.getUTCDate() - 4);
    startStr = s.toISOString().slice(0, 10);
  } else if (preset === '30d') {
    const s = new Date(endDate);
    s.setUTCDate(s.getUTCDate() - 30);
    startStr = s.toISOString().slice(0, 10);
  } else if (preset === 'ytd') {
    startStr = `${endStr.slice(0, 4)}-01-01`;
  } else if (preset === 'sp500') {
    startStr = sp500?.coverage_start || '2015-12-29';
  }
  els.runStart.value = startStr;
  els.runEnd.value = endStr;
  updateCliPreview();
  scheduleEstimate();
}

function collectNewRunPayload() {
  const datasets = Array.from(els.datasetChecks.querySelectorAll('input:checked')).map((el) => el.value);
  const symbols = els.runSymbols.value.trim();
  const payload = {
    name: els.runName.value.trim(),
    datasets,
    tasks: Number(els.runTasks.value || 1),
    workers: Number(els.runWorkers.value || 1),
    force: els.runForce.checked,
    dry_run: els.runDryRun.checked,
  };
  if (state.allMarket) {
    payload.universes = ['all'];
  } else if (state.selectedUniverses.size > 0) {
    payload.universes = Array.from(state.selectedUniverses);
  }
  if (symbols) {
    payload.symbols = symbols;
  }
  if (state.dateMode === 'list') {
    payload.dates = els.runDates.value.trim();
  } else {
    payload.start_date = els.runStart.value;
    payload.end_date = els.runEnd.value;
  }
  return payload;
}

function updateCliPreview() {
  const p = collectNewRunPayload();
  const parts = ['massive-ingest runs start'];
  if (p.name) parts.push(`--name "${p.name}"`);
  if (p.universes?.length) parts.push(`--universes ${p.universes.join(' ')}`);
  if (p.symbols) parts.push(`--symbols ${p.symbols.replace(/,/g, ' ').replace(/\s+/g, ' ')}`);
  if (p.dates) {
    parts.push(`--dates ${p.dates.replace(/,/g, ' ').replace(/\s+/g, ' ')}`);
  } else if (p.start_date && p.end_date) {
    parts.push(`--start ${p.start_date} --end ${p.end_date}`);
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
    const data = await resp.json();
    if (!resp.ok) {
      throw new Error(data.error || `HTTP ${resp.status}`);
    }
    const total = Number(data.total_files || 0);
    const skipped = Number(data.skipped_files || 0);
    const expanding = Number(data.expanding_files || 0);
    const fresh = Math.max(0, Number(data.to_ingest_files || 0) - expanding);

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
    const pctExpand = (expanding / total) * 100;
    const pctFresh = (fresh / total) * 100;
    els.estimateBarSkip.style.width = `${pctSkip}%`;
    els.estimateBarExpand.style.width = `${pctExpand}%`;
    els.estimateBarIngest.style.width = `${pctFresh}%`;

    if (data.force) {
      els.estimateHeadline.className = 'estimate-headline';
      els.estimateHeadline.textContent = `0.0% skipped (force re-ingest) — ${total} file(s) will download`;
    } else if (skipped === total) {
      els.estimateHeadline.className = 'estimate-headline all-skip';
      els.estimateHeadline.textContent = `100% skipped — all ${total} file(s) already ingested`;
    } else {
      const expandNote = expanding > 0 ? ` (${expanding} union-expand)` : '';
      els.estimateHeadline.className = 'estimate-headline';
      els.estimateHeadline.textContent =
        `${data.skip_percent.toFixed(1)}% skipped — ${skipped} / ${total} already ingested · ${data.to_ingest_files} to run${expandNote}`;
    }

    els.estimateSource.textContent = data.calendar_source === 'massive_s3'
      ? `Massive S3 exact · ${data.date_count}d`
      : `NYSE calendar est. · ${data.date_count}d`;

    els.estimateBreakdown.innerHTML = (data.by_dataset || [])
      .map((ds) => {
        const cls = ds.expanding > 0 ? 'warn' : (ds.skipped === ds.total && ds.total > 0 ? '' : 'ds');
        return `<span class="scope-tag ${cls}">${esc(shortDataset(ds.dataset))}: ${ds.skipped}/${ds.total} skip</span>`;
      })
      .join('');
  } catch (err) {
    if (err.name === 'AbortError') return;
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
  els.detailStatusBadge.className = `status-pill status-${run.status}`;
  els.detailStatusBadge.textContent = run.status;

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
    copyBtn.addEventListener('click', () => {
      navigator.clipboard?.writeText(run.cli_command || '');
      copyBtn.textContent = 'Copied!';
      setTimeout(() => { copyBtn.textContent = 'Copy'; }, 1200);
    });
  }
}

async function openRunDetail(runId) {
  state.selectedRunId = runId;
  els.detailModal.classList.remove('hidden');
  try {
    const data = await apiJson(`/api/runs/${encodeURIComponent(runId)}`);
    renderRunDetail(data);
  } catch (err) {
    els.detailBody.innerHTML = `<div class="alert-banner inline-alert">${esc(err.message)}</div>`;
  }
}

async function handleRunAction(action, runId) {
  if (action === 'delete') {
    const ok = window.confirm(`Delete run "${runId}"?\nActive executions will be cancelled and run metadata removed. Ingested Parquet data is NOT deleted.`);
    if (!ok) return;
  }
  try {
    showBanner('');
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
    if (state.selectedRunId === runId) {
      await openRunDetail(runId);
    }
  } catch (err) {
    showBanner(`${action.toUpperCase()} failed: ${err.message}`);
  }
}

async function handleClearHistory() {
  if (state.runs.length === 0) return;
  const activeRuns = state.runs.filter((r) => isActiveStatus(r.status));
  const finishedRuns = state.runs.filter((r) => !isActiveStatus(r.status));

  let message;
  let url = '/api/runs';
  if (activeRuns.length === 0) {
    message = `Clear all ${finishedRuns.length} run(s) from run history?\n\nOnly run metadata under _meta/_runs/ is removed. Ingested Silver Parquet data is NOT deleted.`;
  } else if (finishedRuns.length > 0) {
    message = `Clear ${finishedRuns.length} finished run(s) from history?\n\n${activeRuns.length} active run(s) will keep running. Ingested Silver Parquet data is NOT deleted.`;
  } else {
    message = `All ${activeRuns.length} run(s) are currently active.\n\nCancel active executions and clear ALL ${activeRuns.length} run(s) from history? Ingested Silver Parquet data is NOT deleted.`;
    url = '/api/runs?include_active=1';
  }

  if (!window.confirm(message)) return;
  try {
    showBanner('');
    const res = await apiJson(url, { method: 'DELETE' });
    const deletedIds = res.deleted_run_ids || [];
    if (state.selectedRunId && deletedIds.includes(state.selectedRunId)) {
      state.selectedRunId = null;
      els.detailModal.classList.add('hidden');
    }
    await refreshRuns();
  } catch (err) {
    showBanner(`CLEAR HISTORY failed: ${err.message}`);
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
    showBanner(`Failed loading metadata: ${err.message}`);
  }
}

async function refreshRuns() {
  try {
    const data = await apiJson('/api/runs');
    state.runs = data.runs || [];
    const totalIngested = state.runs.reduce((acc, r) => acc + (r.summary?.ingested || 0), 0);
    if (state.lastIngestedTotal !== null && totalIngested !== state.lastIngestedTotal) {
      state.lakeDirty = true;
    }
    state.lastIngestedTotal = totalIngested;
    showBanner('');
    renderRunsTable();
    els.footerStatus.textContent = `Updated ${new Date().toLocaleTimeString()} · ${state.runs.length} run(s) · backend=${data.backend}`;
    if (state.selectedRunId && !els.detailModal.classList.contains('hidden')) {
      const match = state.runs.find((r) => r.run_id === state.selectedRunId);
      if (match) renderRunDetail(match);
    }
  } catch (err) {
    showBanner(`Failed fetching runs: ${err.message}`);
  }
  scheduleQuietPoll();
}

function scheduleQuietPoll() {
  if (state.pollTimer) clearTimeout(state.pollTimer);
  const hasActive = state.runs.some((r) => isActiveStatus(r.status));
  const delayMs = hasActive ? 3000 : 12000;
  state.pollTimer = setTimeout(() => {
    if (state.view === 'runs') {
      refreshRuns();
    } else {
      scheduleQuietPoll();
    }
  }, delayMs);
}

function switchView(view) {
  state.view = view;
  document.querySelectorAll('.view-tab-btn').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.view === view);
  });
  els.runsView.classList.toggle('hidden', view !== 'runs');
  els.ingestedView.classList.toggle('hidden', view !== 'ingested');
  els.searchInput.placeholder = view === 'runs' ? 'Search runs…' : 'Filter table rows…';
  if (view === 'ingested') {
    state.lakeDirty = false;
    refreshIngested(true);
  } else {
    renderRunsTable();
  }
}

/* -------------------------------------------------------------------------- */
/* Event Wiring                                                               */
/* -------------------------------------------------------------------------- */

function wireEvents() {
  document.querySelectorAll('.view-tab-btn').forEach((btn) => {
    btn.addEventListener('click', () => switchView(btn.dataset.view));
  });

  document.querySelectorAll('.tab-btn').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.tab-btn').forEach((b) => b.classList.remove('active'));
      btn.classList.add('active');
      state.filterTab = btn.dataset.filter;
      renderRunsTable();
    });
  });

  els.searchInput.addEventListener('input', () => {
    state.search = els.searchInput.value;
    if (state.view === 'runs') {
      renderRunsTable();
    } else {
      renderIngestedTable();
    }
  });

  document.querySelectorAll('th.sortable').forEach((th) => {
    th.addEventListener('click', () => {
      const key = th.dataset.sort;
      if (state.sortKey === key) {
        state.sortDir = state.sortDir === 'asc' ? 'desc' : 'asc';
      } else {
        state.sortKey = key;
        state.sortDir = key === 'name' || key === 'status' ? 'asc' : 'desc';
      }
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
      renderIngestedTable();
    });
  });

  els.btnClearHistory.addEventListener('click', handleClearHistory);

  els.btnNewRun.addEventListener('click', () => {
    showFormError('');
    els.newRunModal.classList.remove('hidden');
    if (state.lakeDirty) {
      state.lakeDirty = false;
      refreshMeta(true);
    }
    renderNewRunOptions();
  });

  els.btnHelp.addEventListener('click', () => {
    els.helpModal.classList.remove('hidden');
  });

  document.querySelectorAll('[data-close]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const id = btn.dataset.close;
      document.getElementById(id)?.classList.add('hidden');
      if (id === 'detail-modal') state.selectedRunId = null;
    });
  });

  document.querySelectorAll('.modal-backdrop').forEach((backdrop) => {
    backdrop.addEventListener('click', (ev) => {
      if (ev.target === backdrop) {
        backdrop.classList.add('hidden');
        if (backdrop.id === 'detail-modal') state.selectedRunId = null;
      }
    });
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

  // Storage tree interactions
  els.storageTree.addEventListener('click', (ev) => {
    const toggle = ev.target.closest('[data-tree-toggle]');
    const nodeBtn = ev.target.closest('[data-tree-path]');
    if (!nodeBtn) return;
    const p = nodeBtn.dataset.treePath;
    if (toggle && state.expandedFolders.has(p)) {
      state.expandedFolders.delete(p);
    } else {
      state.expandedFolders.add(p);
    }
    state.ingestedPrefix = p === 'silver/' ? '' : p;
    refreshIngested(false);
  });

  els.btnTreeRoot.addEventListener('click', () => {
    state.ingestedPrefix = '';
    refreshIngested(false);
  });

  els.ingestedBreadcrumb.addEventListener('click', (ev) => {
    const btn = ev.target.closest('[data-crumb-path]');
    if (!btn) return;
    const p = btn.dataset.crumbPath;
    state.ingestedPrefix = p === 'silver/' ? '' : p;
    refreshIngested(false);
  });

  els.ingestedSymbolInput.addEventListener('input', () => {
    const val = els.ingestedSymbolInput.value.trim();
    els.btnClearSymbolFilter.classList.toggle('hidden', !val);
    if (state.symbolFilterTimer) clearTimeout(state.symbolFilterTimer);
    state.symbolFilterTimer = setTimeout(() => {
      state.ingestedSymbol = val;
      refreshIngested(false);
    }, 220);
  });

  els.btnClearSymbolFilter.addEventListener('click', () => {
    els.ingestedSymbolInput.value = '';
    state.ingestedSymbol = '';
    els.btnClearSymbolFilter.classList.add('hidden');
    refreshIngested(false);
  });

  els.ingestedTbody.addEventListener('click', (ev) => {
    const row = ev.target.closest('tr[data-file-dataset]');
    if (!row) return;
    openFileInspector(row.dataset.fileDataset, row.dataset.fileDate);
  });

  // New run modal interactions
  els.universeChips.addEventListener('click', (ev) => {
    const chip = ev.target.closest('button[data-universe]');
    if (!chip) return;
    state.allMarket = false;
    const uid = chip.dataset.universe;
    if (state.selectedUniverses.has(uid)) {
      state.selectedUniverses.delete(uid);
    } else {
      state.selectedUniverses.add(uid);
    }
    renderNewRunOptions();
  });

  els.btnToggleAllMarket.addEventListener('click', () => {
    state.allMarket = !state.allMarket;
    if (state.allMarket) state.selectedUniverses.clear();
    renderNewRunOptions();
  });

  document.querySelectorAll('.seg-btn').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.seg-btn').forEach((b) => b.classList.remove('active'));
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

  [els.runName, els.runSymbols, els.runStart, els.runEnd, els.runDates, els.runTasks, els.runWorkers, els.runForce, els.runDryRun].forEach((el) => {
    el.addEventListener('input', () => {
      updateCliPreview();
      scheduleEstimate();
    });
    el.addEventListener('change', () => {
      updateCliPreview();
      scheduleEstimate();
    });
  });

  els.btnCopyPreview.addEventListener('click', () => {
    navigator.clipboard?.writeText(els.cliPreview.textContent || '');
    els.btnCopyPreview.textContent = 'Copied!';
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
      els.newRunModal.classList.add('hidden');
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
  wireEvents();
  await Promise.all([refreshMeta(true), refreshRuns()]);
})();
