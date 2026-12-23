const state = {
  meta: null,
  runs: [],
  filterTab: 'all',
  search: '',
  sortKey: 'updated_at_utc',
  sortDir: 'desc',
  autoRefresh: true,
  refreshTimer: null,
  selectedRunId: null,
  dateMode: 'range',
  selectedUniverses: new Set(['SP500']),
  allMarket: false,
};

const els = {
  liveDot: document.getElementById('live-dot'),
  telemetryStrip: document.getElementById('telemetry-strip'),
  errorBanner: document.getElementById('error-banner'),
  runsTbody: document.getElementById('runs-tbody'),
  tableEmpty: document.getElementById('table-empty'),
  searchInput: document.getElementById('search-input'),
  searchCount: document.getElementById('search-count'),
  footerStatus: document.getElementById('footer-status'),
  btnAutoRefresh: document.getElementById('btn-auto-refresh'),
  btnRefresh: document.getElementById('btn-refresh'),
  btnNewRun: document.getElementById('btn-new-run'),
  btnHelp: document.getElementById('btn-help'),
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
  // Detail modal
  detailModal: document.getElementById('detail-modal'),
  detailTitle: document.getElementById('detail-title'),
  detailStatusBadge: document.getElementById('detail-status-badge'),
  detailBody: document.getElementById('detail-body'),
  detailActionsLeft: document.getElementById('detail-actions-left'),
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

function showBanner(msg) {
  if (!msg) {
    els.errorBanner.classList.add('hidden');
    els.errorBanner.textContent = '';
    return;
  }
  els.errorBanner.textContent = msg;
  els.errorBanner.classList.remove('hidden');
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

function renderTelemetry() {
  const activeCount = state.runs.filter((r) => isActiveStatus(r.status)).length;
  const pills = [
    `<span class="telemetry-pill ${activeCount > 0 ? 'green' : ''}">ACTIVE <strong>${activeCount}</strong></span>`,
    `<span class="telemetry-pill">RUNS <strong>${state.runs.length}</strong></span>`,
  ];
  if (state.meta) {
    pills.push(
      `<span class="telemetry-pill accent">BACKEND <strong>${esc(state.meta.backend)}</strong></span>`
    );
    for (const item of state.meta.lake_summary || []) {
      pills.push(
        `<span class="telemetry-pill">${esc(shortDataset(item.dataset))} <strong>${item.days}d</strong> (${fmtBytes(item.silver_bytes)})</span>`
      );
    }
    pills.push(
      `<span class="telemetry-pill green">TOTAL <strong>${fmtInt(state.meta.totals?.rows || 0)}</strong> rows &middot; <strong>${fmtBytes(state.meta.totals?.silver_bytes || 0)}</strong></span>`
    );
  }
  els.telemetryStrip.innerHTML = pills.join('');
}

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
      `<button type="button" class="btn btn-amber btn-xs" data-action="pause" data-run-id="${esc(run.run_id)}">Pause</button>`
    );
  }
  if (run.status === 'paused' || run.status === 'failed' || run.status === 'cancelled') {
    buttons.push(
      `<button type="button" class="btn btn-green btn-xs" data-action="resume" data-run-id="${esc(run.run_id)}">Resume</button>`
    );
  }
  buttons.push(
    `<button type="button" class="btn btn-danger btn-xs" data-action="delete" data-run-id="${esc(run.run_id)}">Delete</button>`
  );
  return `<div class="btn-row">${buttons.join('')}</div>`;
}

function renderRunsTable() {
  const rows = filteredRuns();
  els.searchCount.textContent = `${rows.length} / ${state.runs.length}`;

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
      inp.addEventListener('change', updateCliPreview);
    });
  }

  if (!els.runStart.value || !els.runEnd.value) {
    applyDatePreset('5d');
  }
  updateCliPreview();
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
    const ok = window.confirm(`Delete run "${runId}"?\nActive executions will be cancelled. Ingested Parquet data is NOT deleted.`);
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

async function refreshMeta(force = false) {
  try {
    state.meta = await apiJson(`/api/meta${force ? '?refresh=1' : ''}`);
    renderTelemetry();
    renderNewRunOptions();
  } catch (err) {
    showBanner(`Failed loading metadata: ${err.message}`);
  }
}

async function refreshRuns() {
  try {
    const data = await apiJson('/api/runs');
    state.runs = data.runs || [];
    els.liveDot.className = 'brand-dot live';
    showBanner('');
    renderTelemetry();
    renderRunsTable();
    els.footerStatus.textContent = `Updated ${new Date().toLocaleTimeString()} · ${state.runs.length} run(s) · backend=${data.backend}`;
    if (state.selectedRunId && !els.detailModal.classList.contains('hidden')) {
      const match = state.runs.find((r) => r.run_id === state.selectedRunId);
      if (match) renderRunDetail(match);
    }
  } catch (err) {
    els.liveDot.className = 'brand-dot error';
    showBanner(`Failed fetching runs: ${err.message}`);
  }
}

function scheduleAutoRefresh() {
  if (state.refreshTimer) clearInterval(state.refreshTimer);
  if (state.autoRefresh) {
    state.refreshTimer = setInterval(refreshRuns, 2000);
  }
}

function wireEvents() {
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
    renderRunsTable();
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

  els.btnAutoRefresh.addEventListener('click', () => {
    state.autoRefresh = !state.autoRefresh;
    els.btnAutoRefresh.classList.toggle('active', state.autoRefresh);
    scheduleAutoRefresh();
  });

  els.btnRefresh.addEventListener('click', () => {
    refreshMeta(true);
    refreshRuns();
  });

  els.btnNewRun.addEventListener('click', () => {
    showFormError('');
    renderNewRunOptions();
    els.newRunModal.classList.remove('hidden');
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

  // Table row click + action buttons
  els.runsTbody.addEventListener('click', (ev) => {
    const actionBtn = ev.target.closest('button[data-action]');
    if (actionBtn) {
      ev.stopPropagation();
      handleRunAction(actionBtn.dataset.action, actionBtn.dataset.runId);
      return;
    }
    const row = ev.target.closest('tr[data-run-id]');
    if (row) {
      openRunDetail(row.dataset.runId);
    }
  });

  els.detailActionsLeft.addEventListener('click', (ev) => {
    const actionBtn = ev.target.closest('button[data-action]');
    if (actionBtn) {
      handleRunAction(actionBtn.dataset.action, actionBtn.dataset.runId);
    }
  });

  // Universe chip toggles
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
    });
  });

  document.querySelectorAll('[data-preset]').forEach((btn) => {
    btn.addEventListener('click', () => applyDatePreset(btn.dataset.preset));
  });

  [els.runName, els.runSymbols, els.runStart, els.runEnd, els.runDates, els.runTasks, els.runWorkers, els.runForce, els.runDryRun].forEach((el) => {
    el.addEventListener('input', updateCliPreview);
    el.addEventListener('change', updateCliPreview);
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
  await Promise.all([refreshMeta(), refreshRuns()]);
  scheduleAutoRefresh();
})();
