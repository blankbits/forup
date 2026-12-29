const SPLITS_PAGE_SIZE = 500;

const state = {
  view: 'universes', // 'universes' | 'splits' | 'changes'
  universes: [],
  universesLoadedOnce: false,
  activeUniverseId: null,
  asOfDate: '',
  rows: [],
  coverageStart: '',
  coverageEnd: '',
  universesFilterText: '',
  universesSortKey: 'symbol',
  universesSortDir: 'asc',

  splitsAvailable: false,
  splitsSummary: null,
  splitsScope: 'SP500',
  splitsStatus: '',
  splitsStart: '',
  splitsEnd: '',
  splitsFilterText: '',
  splitsSortKey: 'execution_date',
  splitsSortDir: 'desc',
  splitsRows: [],
  splitsTotal: 0,
  splitsTruncated: false,
  splitsLoadedOnce: false,
  splitsDebounceTimer: null,

  changesUniverseId: null,
  changesAction: 'ALL',
  changesStart: '',
  changesEnd: '',
  changesFilterText: '',
  changesSortKey: 'date',
  changesSortDir: 'desc',
  changesRows: [],
  changesLoadedOnce: false,

  membersAbort: null,
  splitsAbort: null,
  changesAbort: null,
  historyAbort: null,
};

const el = {
  tabUniverses: document.getElementById('tab-universes'),
  tabSplits: document.getElementById('tab-splits'),
  tabChanges: document.getElementById('tab-changes'),
  universesControls: document.getElementById('universes-controls'),
  splitsControls: document.getElementById('splits-controls'),
  changesControls: document.getElementById('changes-controls'),
  universeSelect: document.getElementById('universe-select'),
  dateInput: document.getElementById('date-input'),
  splitsScopeSelect: document.getElementById('splits-scope-select'),
  splitsStatusSelect: document.getElementById('splits-status-select'),
  splitsStartInput: document.getElementById('splits-start-input'),
  splitsEndInput: document.getElementById('splits-end-input'),
  changesUniverseSelect: document.getElementById('changes-universe-select'),
  changesActionSelect: document.getElementById('changes-action-select'),
  changesStartInput: document.getElementById('changes-start-input'),
  changesEndInput: document.getElementById('changes-end-input'),
  filterInput: document.getElementById('filter-input'),
  filterCount: document.getElementById('filter-count'),
  btnClearFilter: document.getElementById('btn-clear-filter'),
  btnCopyTsv: document.getElementById('btn-copy-tsv'),
  btnDownloadTsv: document.getElementById('btn-download-tsv'),
  universesView: document.getElementById('universes-view'),
  splitsView: document.getElementById('splits-view'),
  changesView: document.getElementById('changes-view'),
  tableHeadRow: document.getElementById('table-head-row'),
  tableBody: document.getElementById('table-body'),
  tableEmpty: document.getElementById('table-empty'),
  splitsHeadRow: document.getElementById('splits-head-row'),
  splitsTableBody: document.getElementById('splits-table-body'),
  splitsTableEmpty: document.getElementById('splits-table-empty'),
  changesHeadRow: document.getElementById('changes-head-row'),
  changesTableBody: document.getElementById('changes-table-body'),
  changesTableEmpty: document.getElementById('changes-table-empty'),
  historyModal: document.getElementById('history-modal'),
  historyTitle: document.getElementById('history-modal-title'),
  historySubtitle: document.getElementById('history-modal-subtitle'),
  historyBody: document.getElementById('history-modal-body'),
  btnCloseHistory: document.getElementById('btn-close-history'),
  btnCloseHistoryFooter: document.getElementById('btn-close-history-footer'),
  btnHelp: document.getElementById('btn-help'),
  helpModal: document.getElementById('help-modal'),
  helpSplitsValidation: document.getElementById('help-splits-validation'),
  btnCloseHelp: document.getElementById('btn-close-help'),
  btnCloseHelpFooter: document.getElementById('btn-close-help-footer'),
};

const alertStrip = window.ForupAlertStrip.mount('conn-alert-strip');

function createEl(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function formatRatioPart(num) {
  if (!Number.isFinite(num)) return '—';
  if (Math.abs(num - Math.round(num)) < 1e-6) return String(Math.round(num));
  return Number(num.toFixed(4)).toString();
}

function formatSplitRatio(splitFrom, splitTo) {
  return `${formatRatioPart(splitTo)}:${formatRatioPart(splitFrom)}`;
}

function formatFactor(num) {
  if (num === null || num === undefined || !Number.isFinite(Number(num))) return '—';
  const v = Number(num);
  if (v === 0) return '0';
  if (v >= 0.001 && v < 10000) return v.toFixed(4);
  return v.toExponential(3);
}

function statusBadgeInfo(status) {
  switch (status) {
    case 'verified':
      return { cls: 'badge-verified', label: 'VERIFIED' };
    case 'verified_small_ratio':
      return { cls: 'badge-small-ratio', label: 'SMALL RATIO' };
    case 'mismatch':
      return { cls: 'badge-mismatch', label: 'MISMATCH' };
    case 'unverified_no_bars':
      return { cls: 'badge-muted', label: 'UNVERIFIED' };
    case 'out_of_scope':
      return { cls: 'badge-muted', label: 'OUT OF SCOPE' };
    default:
      return { cls: 'badge-muted', label: String(status || 'UNKNOWN').toUpperCase() };
  }
}

function changeBadgeInfo(action) {
  switch (action) {
    case 'ADDED':
      return { cls: 'badge-added', label: 'ADDED' };
    case 'REMOVED':
      return { cls: 'badge-removed', label: 'REMOVED' };
    case 'RENAMED':
      return { cls: 'badge-renamed', label: 'RENAMED' };
    default:
      return { cls: 'badge-muted', label: String(action || 'UNKNOWN').toUpperCase() };
  }
}

function syncUrlParams() {
  const params = new URLSearchParams();
  params.set('view', state.view);

  if (state.view === 'universes') {
    if (state.activeUniverseId) params.set('universe', state.activeUniverseId);
    if (state.asOfDate) params.set('date', state.asOfDate);
    if (state.universesSortKey !== 'symbol' || state.universesSortDir !== 'asc') {
      params.set('sort', state.universesSortKey);
      params.set('dir', state.universesSortDir);
    }
  } else if (state.view === 'splits') {
    if (state.splitsScope) params.set('scope', state.splitsScope);
    if (state.splitsStatus) params.set('status', state.splitsStatus);
    if (state.splitsStart) params.set('start', state.splitsStart);
    if (state.splitsEnd) params.set('end', state.splitsEnd);
    if (state.splitsSortKey !== 'execution_date' || state.splitsSortDir !== 'desc') {
      params.set('sort', state.splitsSortKey);
      params.set('dir', state.splitsSortDir);
    }
  } else {
    if (state.changesUniverseId) params.set('universe', state.changesUniverseId);
    if (state.changesAction && state.changesAction !== 'ALL') {
      params.set('action', state.changesAction);
    }
    if (state.changesStart) params.set('start', state.changesStart);
    if (state.changesEnd) params.set('end', state.changesEnd);
    if (state.changesSortKey !== 'date' || state.changesSortDir !== 'desc') {
      params.set('sort', state.changesSortKey);
      params.set('dir', state.changesSortDir);
    }
  }

  const next = `${window.location.pathname}?${params.toString()}`;
  window.history.replaceState(null, '', next);
}

async function fetchJson(url, options) {
  const res = await fetch(url, options);
  if (!res.ok) {
    let message = `HTTP ${res.status}`;
    try {
      const errData = await res.json();
      if (errData && errData.error) message = String(errData.error);
    } catch {
      // non-JSON error body
    }
    return { ok: false, status: res.status, error: message, data: null };
  }
  const data = await res.json();
  return { ok: true, status: res.status, error: null, data };
}

function clampDate(isoDate, start, end) {
  if (start && isoDate < start) return start;
  if (end && isoDate > end) return end;
  return isoDate;
}

function showBanner(msg, onRetry) {
  if (!msg) {
    alertStrip.clear();
    return;
  }
  const classified = window.ForupAlertStrip.classifyError(msg, 'GCP');
  alertStrip.show({
    source: classified.source,
    severity: classified.severity,
    message: classified.message,
    onRetry: typeof onRetry === 'function' ? onRetry : undefined,
  });
}

function buildSplitsExportUrl() {
  const params = new URLSearchParams();
  params.set('scope', state.splitsScope || 'ALL');
  if (state.splitsStatus) params.set('status', state.splitsStatus);
  if (state.splitsStart) params.set('start', state.splitsStart);
  if (state.splitsEnd) params.set('end', state.splitsEnd);
  if (state.splitsFilterText.trim()) params.set('q', state.splitsFilterText.trim());
  return `/api/splits/export.tsv?${params.toString()}`;
}

function buildChangesExportUrl() {
  const params = new URLSearchParams();
  if (state.changesAction && state.changesAction !== 'ALL') {
    params.set('action', state.changesAction);
  }
  if (state.changesStart) params.set('start', state.changesStart);
  if (state.changesEnd) params.set('end', state.changesEnd);
  if (state.changesFilterText.trim()) params.set('q', state.changesFilterText.trim());
  const uid = encodeURIComponent(state.changesUniverseId || '');
  const qs = params.toString();
  return `/api/universes/${uid}/changes.tsv${qs ? `?${qs}` : ''}`;
}

function updateExportControls() {
  if (state.view === 'universes') {
    if (!state.activeUniverseId || !state.asOfDate) {
      el.btnDownloadTsv.setAttribute('href', '#');
      el.btnDownloadTsv.title = 'Download canonical TSV file';
      el.btnCopyTsv.title = 'Copy canonical TSV to clipboard';
      return;
    }
    const uid = encodeURIComponent(state.activeUniverseId);
    const params = new URLSearchParams({ date: state.asOfDate });
    const q = state.universesFilterText.trim();
    if (q) params.set('q', q);
    el.btnDownloadTsv.setAttribute('href', `/api/universes/${uid}/export.tsv?${params.toString()}`);
    el.btnDownloadTsv.setAttribute(
      'download',
      `${state.activeUniverseId.toLowerCase()}_${state.asOfDate}.tsv`
    );
    const qNote = q ? ' matching current search' : '';
    el.btnDownloadTsv.title =
      `Download${qNote} canonical TSV for ${state.activeUniverseId} on ${state.asOfDate}`;
    el.btnCopyTsv.title =
      `Copy${qNote} canonical TSV for ${state.activeUniverseId} on ${state.asOfDate}`;
  } else if (state.view === 'splits') {
    if (!state.splitsAvailable) {
      el.btnDownloadTsv.setAttribute('href', '#');
      el.btnDownloadTsv.title = 'No splits table available';
      return;
    }
    const url = buildSplitsExportUrl();
    el.btnDownloadTsv.setAttribute('href', url);
    el.btnDownloadTsv.setAttribute('download', `splits_${state.splitsScope.toLowerCase()}.tsv`);
    const qNote = state.splitsFilterText.trim() ? ' matching current search' : '';
    el.btnDownloadTsv.title =
      `Download all${qNote} splits for scope ${state.splitsScope} as canonical TSV`;
    el.btnCopyTsv.title =
      `Copy all${qNote} splits for scope ${state.splitsScope} as canonical TSV`;
  } else {
    if (!state.changesUniverseId) {
      el.btnDownloadTsv.setAttribute('href', '#');
      el.btnDownloadTsv.title = 'No universe selected';
      return;
    }
    const url = buildChangesExportUrl();
    el.btnDownloadTsv.setAttribute('href', url);
    el.btnDownloadTsv.setAttribute(
      'download',
      `${state.changesUniverseId.toLowerCase()}_changes.tsv`
    );
    const qNote = state.changesFilterText.trim() ? ' matching current search' : '';
    el.btnDownloadTsv.title =
      `Download all${qNote} changes for ${state.changesUniverseId} as canonical TSV`;
    el.btnCopyTsv.title =
      `Copy all${qNote} changes for ${state.changesUniverseId} as canonical TSV`;
  }
}

function populateUniverseSelects() {
  el.universeSelect.replaceChildren();
  el.splitsScopeSelect.replaceChildren();
  el.changesUniverseSelect.replaceChildren();

  for (const uni of state.universes) {
    const opt = createEl('option', '', uni.universe_id);
    opt.value = uni.universe_id;
    el.universeSelect.append(opt);

    const scopeOpt = createEl('option', '', uni.universe_id);
    scopeOpt.value = uni.universe_id;
    el.splitsScopeSelect.append(scopeOpt);

    const chgOpt = createEl('option', '', uni.universe_id);
    chgOpt.value = uni.universe_id;
    el.changesUniverseSelect.append(chgOpt);
  }

  const allOpt = createEl('option', '', 'ALL');
  allOpt.value = 'ALL';
  el.splitsScopeSelect.append(allOpt);

  if (state.activeUniverseId) el.universeSelect.value = state.activeUniverseId;
  if (state.splitsScope) el.splitsScopeSelect.value = state.splitsScope;
  if (state.changesUniverseId) el.changesUniverseSelect.value = state.changesUniverseId;
}

function updateSortIndicators(headRow, sortKey, sortDir) {
  headRow.querySelectorAll('th.sortable').forEach((th) => {
    const ind = th.querySelector('.sort-indicator');
    if (!ind) return;
    ind.textContent = th.dataset.sort === sortKey ? (sortDir === 'asc' ? '▲' : '▼') : '';
  });
}

function compareValues(av, bv, dir, tieKey) {
  const aEmpty = av === null || av === undefined || av === '';
  const bEmpty = bv === null || bv === undefined || bv === '';
  if (aEmpty && bEmpty) return String(tieKey(0)).localeCompare(String(tieKey(1)));
  if (aEmpty) return 1;
  if (bEmpty) return -1;
  let cmp;
  if (typeof av === 'number' && typeof bv === 'number') {
    cmp = av - bv;
  } else {
    cmp = String(av).localeCompare(String(bv));
  }
  return cmp !== 0 ? cmp * dir : String(tieKey(0)).localeCompare(String(tieKey(1)));
}

function getFilteredAndSortedUniverseRows() {
  const query = state.universesFilterText.trim().toLowerCase();
  const indexed = state.rows.map((row, idx) => ({ ...row, row_num: idx + 1 }));
  const filtered = !query
    ? indexed
    : indexed.filter((row) =>
        [row.symbol, row.name, row.composite_figi, row.share_class_figi, row.cik]
          .filter(Boolean)
          .some((val) => String(val).toLowerCase().includes(query))
      );

  const key = state.universesSortKey;
  const dir = state.universesSortDir === 'desc' ? -1 : 1;

  filtered.sort((a, b) => {
    if (key === 'row_num') return (a.row_num - b.row_num) * dir;
    return compareValues(a[key], b[key], dir, (i) => (i === 0 ? a.symbol : b.symbol));
  });

  return filtered;
}

function renderUniversesTable() {
  updateSortIndicators(el.tableHeadRow, state.universesSortKey, state.universesSortDir);
  const visible = getFilteredAndSortedUniverseRows();
  if (state.view === 'universes') {
    el.filterCount.textContent = `${visible.length} / ${state.rows.length}`;
    el.btnClearFilter.classList.toggle('hidden', state.universesFilterText.length === 0);
  }

  el.tableBody.replaceChildren();
  if (visible.length === 0) {
    el.tableEmpty.classList.remove('hidden');
    el.tableEmpty.textContent =
      state.rows.length === 0
        ? 'No constituents found for this date.'
        : `No rows match "${state.universesFilterText.trim()}".`;
    return;
  }

  el.tableEmpty.classList.add('hidden');
  const frag = document.createDocumentFragment();
  for (const row of visible) {
    const tr = createEl('tr');
    tr.title = `Click to inspect ${row.symbol} history and splits`;
    tr.addEventListener('click', () => openSymbolHistory(row.symbol));

    const tdIdx = createEl('td', 'cell-idx', row.row_num);
    const tdSym = createEl('td', 'cell-sym', row.symbol);
    const tdName = createEl('td', 'cell-name', row.name);
    tdName.title = row.name;
    const tdFigi = createEl(
      'td',
      row.composite_figi ? 'cell-mono' : 'cell-missing',
      row.composite_figi || '—'
    );
    const tdScFigi = createEl(
      'td',
      row.share_class_figi ? 'cell-mono' : 'cell-missing',
      row.share_class_figi || '—'
    );
    const tdCik = createEl('td', row.cik ? 'cell-mono' : 'cell-missing', row.cik || '—');
    const tdFrom = createEl('td', 'cell-mono', row.valid_from);

    const tdTo = createEl('td', 'cell-mono');
    if (row.valid_to) {
      tdTo.textContent = row.valid_to;
    } else {
      tdTo.append(createEl('span', 'badge-active', 'ACTIVE'));
    }

    tr.append(tdIdx, tdSym, tdName, tdFigi, tdScFigi, tdCik, tdFrom, tdTo);
    frag.append(tr);
  }
  el.tableBody.append(frag);
}

function getSortedSplitsRows() {
  const key = state.splitsSortKey;
  const dir = state.splitsSortDir === 'desc' ? -1 : 1;
  const copy = [...state.splitsRows];
  copy.sort((a, b) => compareValues(a[key], b[key], dir, (i) => (i === 0 ? a.ticker : b.ticker)));
  return copy;
}

function renderSplitsTable() {
  updateSortIndicators(el.splitsHeadRow, state.splitsSortKey, state.splitsSortDir);
  const visible = getSortedSplitsRows();
  if (state.view === 'splits') {
    el.filterCount.textContent = `${visible.length} / ${state.splitsTotal}`;
    el.btnClearFilter.classList.toggle('hidden', state.splitsFilterText.length === 0);
  }

  el.splitsTableBody.replaceChildren();
  if (!state.splitsAvailable) {
    el.splitsTableEmpty.classList.remove('hidden');
    el.splitsTableEmpty.textContent = 'No splits table is published for this storage URI.';
    return;
  }
  if (visible.length === 0) {
    el.splitsTableEmpty.classList.remove('hidden');
    el.splitsTableEmpty.textContent = state.splitsFilterText.trim()
      ? `No splits match "${state.splitsFilterText.trim()}".`
      : 'No corporate splits found for the selected filters.';
    return;
  }

  el.splitsTableEmpty.classList.add('hidden');
  const frag = document.createDocumentFragment();
  for (const row of visible) {
    const isMismatch = row.validation_status === 'mismatch';
    const tr = createEl('tr', isMismatch ? 'row-mismatch' : '');
    tr.title = `Click to inspect ${row.ticker} intervals and splits`;
    tr.addEventListener('click', () => openInstrumentFromSplit(row.composite_figi, row.ticker));

    const tdDate = createEl('td', 'cell-mono', row.execution_date);
    const tdTicker = createEl('td', 'cell-sym', row.ticker);
    const tdFigi = createEl(
      'td',
      row.composite_figi ? 'cell-mono' : 'cell-missing',
      row.composite_figi || '—'
    );
    const tdRatio = createEl('td', 'cell-num', formatSplitRatio(row.split_from, row.split_to));
    const tdType = createEl('td', 'cell-mono', row.adjustment_type);
    const tdPrice = createEl('td', 'cell-num', formatFactor(row.price_factor));
    const tdVol = createEl('td', 'cell-num', `${formatFactor(row.volume_factor)}×`);
    const tdJump = createEl(
      'td',
      row.observed_price_jump_ratio !== null ? 'cell-num' : 'cell-missing',
      row.observed_price_jump_ratio !== null ? Number(row.observed_price_jump_ratio).toFixed(4) : '—'
    );
    if (row.observed_price_jump_ratio === null) tdJump.style.textAlign = 'right';

    const badge = statusBadgeInfo(row.validation_status);
    const tdStatus = createEl('td', '');
    tdStatus.append(createEl('span', badge.cls, badge.label));

    tr.append(tdDate, tdTicker, tdFigi, tdRatio, tdType, tdPrice, tdVol, tdJump, tdStatus);
    frag.append(tr);
  }

  if (state.splitsTruncated) {
    const moreTr = createEl('tr', 'load-more-row');
    const moreTd = createEl(
      'td',
      '',
      `Load more (${state.splitsRows.length.toLocaleString()} of ${state.splitsTotal.toLocaleString()} shown)`
    );
    moreTd.colSpan = 9;
    moreTr.addEventListener('click', () => loadSplits({ append: true }));
    moreTr.append(moreTd);
    frag.append(moreTr);
  }

  el.splitsTableBody.append(frag);
}

function getFilteredAndSortedChangesRows() {
  const query = state.changesFilterText.trim().toLowerCase();
  const filtered = !query
    ? [...state.changesRows]
    : state.changesRows.filter((row) =>
        [
          row.symbol,
          row.prev_symbol,
          row.name,
          row.composite_figi,
          row.share_class_figi,
          row.cik,
          row.action,
        ]
          .filter(Boolean)
          .some((val) => String(val).toLowerCase().includes(query))
      );

  const key = state.changesSortKey;
  const dir = state.changesSortDir === 'desc' ? -1 : 1;
  filtered.sort((a, b) => compareValues(a[key], b[key], dir, (i) => (i === 0 ? a.symbol : b.symbol)));
  return filtered;
}

function renderChangesTable() {
  updateSortIndicators(el.changesHeadRow, state.changesSortKey, state.changesSortDir);
  const visible = getFilteredAndSortedChangesRows();
  if (state.view === 'changes') {
    el.filterCount.textContent = `${visible.length} / ${state.changesRows.length}`;
    el.btnClearFilter.classList.toggle('hidden', state.changesFilterText.length === 0);
  }

  el.changesTableBody.replaceChildren();
  if (visible.length === 0) {
    el.changesTableEmpty.classList.remove('hidden');
    el.changesTableEmpty.textContent = state.changesFilterText.trim()
      ? `No changes match "${state.changesFilterText.trim()}".`
      : 'No universe changes found for the selected filters.';
    return;
  }

  el.changesTableEmpty.classList.add('hidden');
  const frag = document.createDocumentFragment();
  for (const row of visible) {
    const tr = createEl('tr');
    tr.title = `Click to inspect ${row.symbol} intervals and splits`;
    tr.addEventListener('click', () => {
      if (row.composite_figi) {
        openInstrumentFromSplit(row.composite_figi, row.symbol);
      } else {
        openSymbolHistory(row.symbol, state.changesUniverseId);
      }
    });

    const tdDate = createEl('td', 'cell-mono', row.date);
    const badge = changeBadgeInfo(row.action);
    const tdAction = createEl('td', '');
    tdAction.append(createEl('span', badge.cls, badge.label));
    const tdSym = createEl('td', 'cell-sym', row.symbol);
    const tdPrev = createEl(
      'td',
      row.prev_symbol ? 'cell-mono' : 'cell-missing',
      row.prev_symbol || '—'
    );
    const tdName = createEl('td', 'cell-name', row.name);
    tdName.title = row.name;
    const tdFigi = createEl(
      'td',
      row.composite_figi ? 'cell-mono' : 'cell-missing',
      row.composite_figi || '—'
    );
    const tdCik = createEl('td', row.cik ? 'cell-mono' : 'cell-missing', row.cik || '—');

    tr.append(tdDate, tdAction, tdSym, tdPrev, tdName, tdFigi, tdCik);
    frag.append(tr);
  }
  el.changesTableBody.append(frag);
}

function renderHelpSplitsValidation() {
  const box = el.helpSplitsValidation;
  box.replaceChildren();
  const s = state.splitsSummary;
  if (!s || !s.available) {
    box.classList.add('hidden');
    return;
  }

  box.classList.remove('hidden');
  box.append(createEl('div', 'modal-section-title', 'LATEST SPLITS VALIDATION'));

  const grid = createEl('div', 'help-validation-grid');
  const val = s.validation;

  const addItem = (label, value, cls = '') => {
    const item = createEl('div', 'help-val-item');
    item.append(createEl('span', 'help-val-label', label));
    item.append(createEl('span', `help-val-num ${cls}`.trim(), String(value)));
    grid.append(item);
  };

  addItem('TOTAL ROWS', Number(s.row_count || 0).toLocaleString());
  addItem('IN-SCOPE', Number(s.in_scope_rows || 0).toLocaleString());
  addItem('FIGI RESOLVED', Number(s.figi_resolved_rows || 0).toLocaleString());

  if (val) {
    addItem('CHECKED', val.splits_checked);
    addItem('VERIFIED', val.verified_count, 'good');
    addItem('SMALL RATIO', val.verified_small_ratio_count);
    addItem('MISMATCHES', val.mismatch_count, val.mismatch_count > 0 ? 'bad' : 'good');
    addItem(
      'UNEXPLAINED',
      val.unexplained_jump_count,
      val.unexplained_jump_count > 0 ? 'warn' : 'good'
    );
  }

  box.append(grid);

  const metaParts = [];
  if (s.min_execution_date && s.max_execution_date) {
    metaParts.push(`Exec range: ${s.min_execution_date} .. ${s.max_execution_date}`);
  }
  if (val && val.bar_start_date && val.bar_end_date) {
    metaParts.push(`Bar check: ${val.bar_start_date} .. ${val.bar_end_date}`);
  }
  if (s.synced_at_utc) {
    metaParts.push(`Synced: ${String(s.synced_at_utc).replace('T', ' ').slice(0, 19)} UTC`);
  }
  if (metaParts.length > 0) {
    box.append(createEl('div', 'muted-mono', metaParts.join(' · ')));
  }
}

async function loadMembers(universeId, asOfDate) {
  if (state.membersAbort) state.membersAbort.abort();
  const controller = new AbortController();
  state.membersAbort = controller;

  showBanner('');
  if (state.view === 'universes') el.filterCount.textContent = 'Loading…';

  try {
    const url = `/api/universes/${encodeURIComponent(universeId)}/members?date=${encodeURIComponent(
      asOfDate
    )}`;
    const result = await fetchJson(url, { signal: controller.signal });
    if (state.membersAbort !== controller) return;
    if (!result.ok) {
      showBanner(
        result.error || `Failed to load ${universeId} constituents (${result.status})`,
        () => loadMembers(universeId, asOfDate)
      );
      state.rows = [];
      if (state.view === 'universes') renderUniversesTable();
      return;
    }
    const data = result.data;

    state.universesLoadedOnce = true;
    state.rows = data.rows || [];
    state.coverageStart = data.coverage_start;
    state.coverageEnd = data.coverage_end;
    state.asOfDate = data.as_of_date;

    el.dateInput.value = state.asOfDate;
    el.dateInput.min = state.coverageStart;
    el.dateInput.max = state.coverageEnd;

    updateExportControls();
    syncUrlParams();
    if (state.view === 'universes') renderUniversesTable();
  } catch (err) {
    if (err.name === 'AbortError' || state.membersAbort !== controller) return;
    if (state.view === 'universes') el.filterCount.textContent = '—';
    showBanner(`Network error loading constituents: ${err.message}`, () =>
      loadMembers(universeId, asOfDate)
    );
  }
}

async function loadSplits({ append = false } = {}) {
  if (!state.splitsAvailable) {
    if (state.view === 'splits') renderSplitsTable();
    return;
  }
  if (state.splitsAbort) state.splitsAbort.abort();
  const controller = new AbortController();
  state.splitsAbort = controller;

  showBanner('');
  if (!append && state.view === 'splits') el.filterCount.textContent = 'Loading…';
  const offset = append ? state.splitsRows.length : 0;
  const params = new URLSearchParams();
  params.set('scope', state.splitsScope || 'ALL');
  params.set('limit', String(SPLITS_PAGE_SIZE));
  params.set('offset', String(offset));
  params.set('sort', state.splitsSortKey || 'execution_date');
  params.set('dir', state.splitsSortDir || 'desc');
  if (state.splitsStatus) params.set('status', state.splitsStatus);
  if (state.splitsStart) params.set('start', state.splitsStart);
  if (state.splitsEnd) params.set('end', state.splitsEnd);
  if (state.splitsFilterText.trim()) params.set('q', state.splitsFilterText.trim());

  try {
    const result = await fetchJson(`/api/splits?${params.toString()}`, { signal: controller.signal });
    if (state.splitsAbort !== controller) return;
    if (!result.ok) {
      showBanner(
        result.error || `Failed to load splits (${result.status})`,
        () => loadSplits({ append })
      );
      if (!append) state.splitsRows = [];
      if (state.view === 'splits') renderSplitsTable();
      return;
    }
    const data = result.data;

    state.splitsAvailable = Boolean(data.available);
    if (data.summary) state.splitsSummary = data.summary;
    const incoming = data.rows || [];
    state.splitsRows = append ? [...state.splitsRows, ...incoming] : incoming;
    state.splitsTotal = Number(data.total_matched || 0);
    state.splitsTruncated = Boolean(data.truncated);
    state.splitsLoadedOnce = true;

    updateExportControls();
    syncUrlParams();
    if (state.view === 'splits') {
      renderSplitsTable();
      renderHelpSplitsValidation();
    }
  } catch (err) {
    if (err.name === 'AbortError' || state.splitsAbort !== controller) return;
    if (!append && state.view === 'splits') el.filterCount.textContent = '—';
    showBanner(`Network error loading splits: ${err.message}`, () => loadSplits({ append }));
  }
}

async function loadChanges() {
  if (!state.changesUniverseId) {
    if (state.view === 'changes') renderChangesTable();
    return;
  }
  if (state.changesAbort) state.changesAbort.abort();
  const controller = new AbortController();
  state.changesAbort = controller;

  showBanner('');
  if (state.view === 'changes') el.filterCount.textContent = 'Loading…';
  const params = new URLSearchParams();
  if (state.changesAction && state.changesAction !== 'ALL') {
    params.set('action', state.changesAction);
  }
  if (state.changesStart) params.set('start', state.changesStart);
  if (state.changesEnd) params.set('end', state.changesEnd);
  const qs = params.toString();
  const url = `/api/universes/${encodeURIComponent(state.changesUniverseId)}/changes${
    qs ? `?${qs}` : ''
  }`;

  try {
    const result = await fetchJson(url, { signal: controller.signal });
    if (state.changesAbort !== controller) return;
    if (!result.ok) {
      showBanner(
        result.error || `Failed to load changes (${result.status})`,
        () => loadChanges()
      );
      state.changesRows = [];
      if (state.view === 'changes') renderChangesTable();
      return;
    }
    const data = result.data;

    state.changesRows = data.rows || [];
    state.changesLoadedOnce = true;
    el.changesStartInput.min = data.coverage_start || '';
    el.changesStartInput.max = data.coverage_end || '';
    el.changesEndInput.min = data.coverage_start || '';
    el.changesEndInput.max = data.coverage_end || '';

    updateExportControls();
    syncUrlParams();
    if (state.view === 'changes') renderChangesTable();
  } catch (err) {
    if (err.name === 'AbortError' || state.changesAbort !== controller) return;
    if (state.view === 'changes') el.filterCount.textContent = '—';
    showBanner(`Network error loading changes: ${err.message}`, () => loadChanges());
  }
}

function selectUniverse(universeId, requestedDate, { load = true } = {}) {
  const uni = state.universes.find((u) => u.universe_id === universeId);
  if (!uni) return;

  state.activeUniverseId = uni.universe_id;
  state.coverageStart = uni.coverage_start;
  state.coverageEnd = uni.coverage_end;

  const targetDate = requestedDate
    ? clampDate(requestedDate, uni.coverage_start, uni.coverage_end)
    : uni.coverage_end;
  state.asOfDate = targetDate;

  el.universeSelect.value = uni.universe_id;
  el.dateInput.min = uni.coverage_start;
  el.dateInput.max = uni.coverage_end;
  el.dateInput.value = targetDate;

  updateExportControls();
  if (load) {
    loadMembers(uni.universe_id, targetDate);
  }
}

function setView(nextView) {
  if (nextView === 'splits' && !state.splitsAvailable) return;
  if (state.splitsDebounceTimer) {
    clearTimeout(state.splitsDebounceTimer);
    state.splitsDebounceTimer = null;
  }
  if (nextView === 'splits' || nextView === 'changes') {
    state.view = nextView;
  } else {
    state.view = 'universes';
  }

  const isUni = state.view === 'universes';
  const isSplits = state.view === 'splits';
  const isChanges = state.view === 'changes';

  el.tabUniverses.classList.toggle('active', isUni);
  el.tabSplits.classList.toggle('active', isSplits);
  el.tabChanges.classList.toggle('active', isChanges);
  el.tabUniverses.setAttribute('aria-selected', String(isUni));
  el.tabSplits.setAttribute('aria-selected', String(isSplits));
  el.tabChanges.setAttribute('aria-selected', String(isChanges));
  el.universesControls.classList.toggle('hidden', !isUni);
  el.splitsControls.classList.toggle('hidden', !isSplits);
  el.changesControls.classList.toggle('hidden', !isChanges);
  el.universesView.classList.toggle('hidden', !isUni);
  el.splitsView.classList.toggle('hidden', !isSplits);
  el.changesView.classList.toggle('hidden', !isChanges);

  if (isUni) {
    el.filterInput.value = state.universesFilterText;
    el.filterInput.placeholder = 'Filter symbol, name, FIGI, CIK…';
  } else if (isSplits) {
    el.filterInput.value = state.splitsFilterText;
    el.filterInput.placeholder = 'Filter ticker, FIGI, type, status…';
  } else {
    el.filterInput.value = state.changesFilterText;
    el.filterInput.placeholder = 'Filter symbol, prev, name, FIGI…';
  }

  updateExportControls();
  syncUrlParams();

  if (isUni) {
    if (!state.universesLoadedOnce && state.activeUniverseId && state.asOfDate) {
      loadMembers(state.activeUniverseId, state.asOfDate);
    } else {
      renderUniversesTable();
    }
  } else if (isSplits) {
    if (!state.splitsLoadedOnce) loadSplits();
    else renderSplitsTable();
  } else if (!state.changesLoadedOnce) {
    loadChanges();
  } else {
    renderChangesTable();
  }
}

function buildIntervalsSection(intervals) {
  const section = createEl('div', 'modal-section');
  section.append(
    createEl('div', 'modal-section-title', `MEMBERSHIP INTERVALS (${intervals.length})`)
  );
  if (intervals.length === 0) {
    section.append(createEl('div', 'muted-mono', 'No universe membership intervals found.'));
    return section;
  }
  const wrap = createEl('div', 'history-table-wrap');
  const table = createEl('table', 'data-table');
  const thead = createEl('thead');
  const hrow = createEl('tr');
  for (const label of [
    'UNIVERSE',
    'SYMBOL',
    'VALID FROM',
    'VALID TO',
    'NAME',
    'COMPOSITE FIGI',
    'CIK',
  ]) {
    hrow.append(createEl('th', '', label));
  }
  thead.append(hrow);

  const tbody = createEl('tbody');
  for (const iv of intervals) {
    const tr = createEl('tr');
    tr.style.cursor = 'default';
    tr.append(
      createEl('td', 'cell-mono', iv.universe_id),
      createEl('td', 'cell-sym', iv.symbol),
      createEl('td', 'cell-mono', iv.valid_from)
    );
    const tdTo = createEl('td', 'cell-mono');
    if (iv.valid_to) {
      tdTo.textContent = iv.valid_to;
    } else {
      tdTo.append(createEl('span', 'badge-active', 'ACTIVE'));
    }
    tr.append(
      tdTo,
      createEl('td', 'cell-name', iv.name),
      createEl('td', iv.composite_figi ? 'cell-mono' : 'cell-missing', iv.composite_figi || '—'),
      createEl('td', iv.cik ? 'cell-mono' : 'cell-missing', iv.cik || '—')
    );
    tbody.append(tr);
  }
  table.append(thead, tbody);
  wrap.append(table);
  section.append(wrap);
  return section;
}

function buildSplitsSection(splits, pitSummary) {
  const section = createEl('div', 'modal-section');
  section.append(createEl('div', 'modal-section-title', `CORPORATE SPLITS (${splits.length})`));

  if (!state.splitsAvailable) {
    section.append(createEl('div', 'muted-mono', 'No splits table available.'));
    return section;
  }

  if (splits.length === 0) {
    section.append(createEl('div', 'muted-mono', 'No recorded corporate splits for this instrument.'));
    return section;
  }

  if (pitSummary) {
    const futureNote =
      pitSummary.future_count > 0
        ? ` · ${pitSummary.future_count} post-${pitSummary.as_of_date} split${pitSummary.future_count === 1 ? '' : 's'} excluded`
        : '';
    section.append(
      createEl(
        'div',
        'pit-summary-bar',
        `PIT factors (pre-split → ${pitSummary.as_of_date}): ` +
          `Price ×${formatFactor(pitSummary.cumulative_price_factor)} · ` +
          `Volume ×${formatFactor(pitSummary.cumulative_volume_factor)}${futureNote}`
      )
    );
  }

  const wrap = createEl('div', 'history-table-wrap');
  const table = createEl('table', 'data-table');
  const thead = createEl('thead');
  const hrow = createEl('tr');
  for (const label of ['EXEC DATE', 'TICKER', 'RATIO', 'TYPE', 'PRICE FACTOR', 'VOL FACTOR', 'STATUS']) {
    hrow.append(createEl('th', label === 'RATIO' || label.includes('FACTOR') ? 'col-num' : '', label));
  }
  thead.append(hrow);

  const tbody = createEl('tbody');
  for (const s of splits) {
    const tr = createEl('tr', s.validation_status === 'mismatch' ? 'row-mismatch' : '');
    tr.style.cursor = 'default';
    const badge = statusBadgeInfo(s.validation_status);
    const tdStatus = createEl('td', '');
    tdStatus.append(createEl('span', badge.cls, badge.label));
    tr.append(
      createEl('td', 'cell-mono', s.execution_date),
      createEl('td', 'cell-sym', s.ticker),
      createEl('td', 'cell-num', formatSplitRatio(s.split_from, s.split_to)),
      createEl('td', 'cell-mono', s.adjustment_type),
      createEl('td', 'cell-num', formatFactor(s.price_factor)),
      createEl('td', 'cell-num', `${formatFactor(s.volume_factor)}×`),
      tdStatus
    );
    tbody.append(tr);
  }
  table.append(thead, tbody);
  wrap.append(table);
  section.append(wrap);
  return section;
}

async function openSymbolHistory(symbol, explicitUniverseId) {
  const uid = explicitUniverseId || state.activeUniverseId;
  if (!uid) return;
  if (state.historyAbort) state.historyAbort.abort();
  const controller = new AbortController();
  state.historyAbort = controller;

  el.historyTitle.textContent = symbol;
  el.historySubtitle.textContent = uid;
  el.historyBody.replaceChildren(createEl('div', 'empty-state', 'Loading instrument history…'));
  el.historyModal.classList.remove('hidden');

  try {
    const params = new URLSearchParams({ ticker: symbol });
    if (state.asOfDate && state.view === 'universes') params.set('as_of', state.asOfDate);
    const url = `/api/universes/${encodeURIComponent(uid)}/history?${params.toString()}`;
    const result = await fetchJson(url, { signal: controller.signal });
    if (state.historyAbort !== controller) return;
    if (!result.ok) {
      el.historyBody.replaceChildren(
        createEl('div', 'alert-banner', result.error || 'Failed to load history')
      );
      return;
    }
    const data = result.data;

    el.historyBody.replaceChildren(
      buildIntervalsSection(data.intervals || []),
      buildSplitsSection(data.splits || [], data.pit_summary || null)
    );
  } catch (err) {
    if (err.name === 'AbortError' || state.historyAbort !== controller) return;
    el.historyBody.replaceChildren(
      createEl('div', 'alert-banner', `Failed to fetch history: ${err.message}`)
    );
  }
}

async function openInstrumentFromSplit(compositeFigi, ticker) {
  if (state.historyAbort) state.historyAbort.abort();
  const controller = new AbortController();
  state.historyAbort = controller;

  el.historyTitle.textContent = ticker || compositeFigi || 'Instrument';
  el.historySubtitle.textContent = compositeFigi || 'UNMAPPED';
  el.historyBody.replaceChildren(createEl('div', 'empty-state', 'Loading instrument history…'));
  el.historyModal.classList.remove('hidden');

  try {
    const params = new URLSearchParams();
    if (compositeFigi) params.set('composite_figi', compositeFigi);
    if (ticker) params.set('ticker', ticker);
    const result = await fetchJson(`/api/splits/instrument?${params.toString()}`, {
      signal: controller.signal,
    });
    if (state.historyAbort !== controller) return;
    if (!result.ok) {
      el.historyBody.replaceChildren(
        createEl('div', 'alert-banner', result.error || 'Failed to load instrument details')
      );
      return;
    }
    const data = result.data;

    const first = state.view === 'changes'
      ? buildIntervalsSection(data.intervals || [])
      : buildSplitsSection(data.splits || [], null);
    const second = state.view === 'changes'
      ? buildSplitsSection(data.splits || [], null)
      : buildIntervalsSection(data.intervals || []);
    el.historyBody.replaceChildren(first, second);
  } catch (err) {
    if (err.name === 'AbortError' || state.historyAbort !== controller) return;
    el.historyBody.replaceChildren(
      createEl('div', 'alert-banner', `Failed to fetch instrument: ${err.message}`)
    );
  }
}

function closeHistoryModal() {
  if (state.historyAbort) state.historyAbort.abort();
  el.historyModal.classList.add('hidden');
}

let copyTsvResetTimer = null;

async function copyTsvToClipboard() {
  const url = el.btnDownloadTsv.getAttribute('href');
  if (!url || url === '#') return;
  if (copyTsvResetTimer) {
    clearTimeout(copyTsvResetTimer);
    copyTsvResetTimer = null;
  }
  el.btnCopyTsv.disabled = true;
  try {
    const res = await fetch(url);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const tsv = await res.text();
    await navigator.clipboard.writeText(tsv);
    el.btnCopyTsv.textContent = 'Copied!';
    copyTsvResetTimer = setTimeout(() => {
      copyTsvResetTimer = null;
      el.btnCopyTsv.textContent = 'Copy TSV';
    }, 1500);
  } catch (err) {
    showBanner(`Could not copy TSV: ${err.message}`);
    el.btnCopyTsv.textContent = 'Copy TSV';
  } finally {
    el.btnCopyTsv.disabled = false;
  }
}

let eventsBound = false;

function bindEvents() {
  if (eventsBound) return;
  eventsBound = true;
  el.tabUniverses.addEventListener('click', () => setView('universes'));
  el.tabSplits.addEventListener('click', () => setView('splits'));
  el.tabChanges.addEventListener('click', () => setView('changes'));

  el.universeSelect.addEventListener('change', () => {
    if (!el.universeSelect.value) return;
    selectUniverse(el.universeSelect.value);
  });

  el.dateInput.addEventListener('change', () => {
    if (!state.activeUniverseId || !el.dateInput.value) return;
    loadMembers(state.activeUniverseId, el.dateInput.value);
  });

  el.splitsScopeSelect.addEventListener('change', () => {
    state.splitsScope = el.splitsScopeSelect.value || 'ALL';
    loadSplits();
  });

  el.splitsStartInput.addEventListener('change', () => {
    state.splitsStart = el.splitsStartInput.value || '';
    loadSplits();
  });

  el.splitsEndInput.addEventListener('change', () => {
    state.splitsEnd = el.splitsEndInput.value || '';
    loadSplits();
  });

  el.changesUniverseSelect.addEventListener('change', () => {
    state.changesUniverseId = el.changesUniverseSelect.value;
    loadChanges();
  });

  el.changesActionSelect.addEventListener('change', () => {
    state.changesAction = el.changesActionSelect.value || 'ALL';
    loadChanges();
  });

  el.changesStartInput.addEventListener('change', () => {
    state.changesStart = el.changesStartInput.value || '';
    loadChanges();
  });

  el.changesEndInput.addEventListener('change', () => {
    state.changesEnd = el.changesEndInput.value || '';
    loadChanges();
  });

  el.filterInput.addEventListener('input', () => {
    if (state.view === 'universes') {
      state.universesFilterText = el.filterInput.value;
      updateExportControls();
      renderUniversesTable();
    } else if (state.view === 'splits') {
      state.splitsFilterText = el.filterInput.value;
      updateExportControls();
      clearTimeout(state.splitsDebounceTimer);
      state.splitsDebounceTimer = setTimeout(() => loadSplits(), 200);
    } else {
      state.changesFilterText = el.filterInput.value;
      updateExportControls();
      renderChangesTable();
    }
  });

  el.btnClearFilter.addEventListener('click', () => {
    el.filterInput.value = '';
    if (state.view === 'universes') {
      state.universesFilterText = '';
      updateExportControls();
      renderUniversesTable();
    } else if (state.view === 'splits') {
      clearTimeout(state.splitsDebounceTimer);
      state.splitsFilterText = '';
      updateExportControls();
      loadSplits();
    } else {
      state.changesFilterText = '';
      updateExportControls();
      renderChangesTable();
    }
    el.filterInput.focus();
  });

  el.tableHeadRow.addEventListener('click', (event) => {
    const th = event.target.closest('th.sortable');
    if (!th || !th.dataset.sort) return;
    const key = th.dataset.sort;
    if (state.universesSortKey === key) {
      state.universesSortDir = state.universesSortDir === 'asc' ? 'desc' : 'asc';
    } else {
      state.universesSortKey = key;
      state.universesSortDir = 'asc';
    }
    syncUrlParams();
    renderUniversesTable();
  });

  el.splitsHeadRow.addEventListener('click', (event) => {
    const th = event.target.closest('th.sortable');
    if (!th || !th.dataset.sort) return;
    const key = th.dataset.sort;
    if (state.splitsSortKey === key) {
      state.splitsSortDir = state.splitsSortDir === 'asc' ? 'desc' : 'asc';
    } else {
      state.splitsSortKey = key;
      state.splitsSortDir = key === 'execution_date' ? 'desc' : 'asc';
    }
    syncUrlParams();
    if (state.splitsTruncated) {
      loadSplits();
    } else {
      renderSplitsTable();
    }
  });

  if (el.splitsStatusSelect) {
    el.splitsStatusSelect.addEventListener('change', () => {
      state.splitsStatus = el.splitsStatusSelect.value || '';
      updateExportControls();
      loadSplits();
    });
  }

  el.changesHeadRow.addEventListener('click', (event) => {
    const th = event.target.closest('th.sortable');
    if (!th || !th.dataset.sort) return;
    const key = th.dataset.sort;
    if (state.changesSortKey === key) {
      state.changesSortDir = state.changesSortDir === 'asc' ? 'desc' : 'asc';
    } else {
      state.changesSortKey = key;
      state.changesSortDir = key === 'date' ? 'desc' : 'asc';
    }
    syncUrlParams();
    renderChangesTable();
  });

  el.btnCopyTsv.addEventListener('click', copyTsvToClipboard);

  el.btnCloseHistory.addEventListener('click', closeHistoryModal);
  el.btnCloseHistoryFooter.addEventListener('click', closeHistoryModal);
  el.historyModal.addEventListener('click', (e) => {
    if (e.target === el.historyModal) closeHistoryModal();
  });

  el.btnHelp.addEventListener('click', () => el.helpModal.classList.remove('hidden'));
  el.btnCloseHelp.addEventListener('click', () => el.helpModal.classList.add('hidden'));
  el.btnCloseHelpFooter.addEventListener('click', () => el.helpModal.classList.add('hidden'));
  el.helpModal.addEventListener('click', (e) => {
    if (e.target === el.helpModal) el.helpModal.classList.add('hidden');
  });

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      if (!el.helpModal.classList.contains('hidden')) {
        el.helpModal.classList.add('hidden');
      } else if (!el.historyModal.classList.contains('hidden')) {
        closeHistoryModal();
      }
    }
  });
}

async function init() {
  bindEvents();
  const UNIVERSES_SORT_KEYS = new Set([
    'row_num',
    'symbol',
    'name',
    'composite_figi',
    'share_class_figi',
    'cik',
    'valid_from',
    'valid_to',
  ]);
  const SPLITS_SORT_KEYS = new Set([
    'execution_date',
    'ticker',
    'composite_figi',
    'split_ratio',
    'adjustment_type',
    'price_factor',
    'volume_factor',
    'observed_price_jump_ratio',
    'validation_status',
  ]);
  const CHANGES_SORT_KEYS = new Set([
    'date',
    'action',
    'symbol',
    'prev_symbol',
    'name',
    'composite_figi',
    'cik',
  ]);

  try {
    const result = await fetchJson('/api/universes');
    if (!result.ok) throw new Error(result.error || `HTTP ${result.status}`);
    const data = result.data;

    state.universes = data.universes || [];
    state.splitsSummary = data.splits || null;
    state.splitsAvailable = Boolean(state.splitsSummary && state.splitsSummary.available);

    el.tabSplits.disabled = !state.splitsAvailable;
    el.tabSplits.title = state.splitsAvailable
      ? 'Browse corporate stock splits and adjustment factors'
      : 'No splits table available';

    renderHelpSplitsValidation();

    if (state.universes.length === 0) {
      showBanner('No universes are defined in _meta/manifest.json.', () => init());
      return;
    }

    const params = new URLSearchParams(window.location.search);
    const reqView = (params.get('view') || 'universes').toLowerCase();
    const reqSort = params.get('sort') || '';
    const reqDir = params.get('dir') === 'desc' ? 'desc' : 'asc';
    const reqUid = (params.get('universe') || '').toUpperCase();
    const reqDate = params.get('date') || '';
    const reqScope = (params.get('scope') || '').toUpperCase();
    const reqStatus = params.get('status') || '';
    const reqAction = (params.get('action') || 'ALL').toUpperCase();
    const reqStart = params.get('start') || '';
    const reqEnd = params.get('end') || '';

    const initialUni =
      state.universes.find((u) => u.universe_id === reqUid) || state.universes[0];

    state.splitsScope =
      reqScope === 'ALL' || state.universes.some((u) => u.universe_id === reqScope)
        ? reqScope
        : initialUni.universe_id;
    const validStatuses = new Set(
      el.splitsStatusSelect
        ? Array.from(el.splitsStatusSelect.options, (opt) => opt.value)
        : ['']
    );
    const cleanStatus = validStatuses.has(reqStatus) ? reqStatus : '';
    state.splitsStatus = cleanStatus;
    if (el.splitsStatusSelect) {
      el.splitsStatusSelect.value = cleanStatus;
    }
    state.changesUniverseId = initialUni.universe_id;
    state.changesAction = ['ALL', 'ADDED', 'REMOVED', 'RENAMED'].includes(reqAction)
      ? reqAction
      : 'ALL';
    el.changesActionSelect.value = state.changesAction;

    if (reqView === 'splits' && state.splitsAvailable) {
      state.splitsStart = reqStart;
      state.splitsEnd = reqEnd;
      el.splitsStartInput.value = reqStart;
      el.splitsEndInput.value = reqEnd;
      if (reqSort && SPLITS_SORT_KEYS.has(reqSort)) {
        state.splitsSortKey = reqSort;
        state.splitsSortDir = params.get('dir') === 'asc' ? 'asc' : 'desc';
      }
      populateUniverseSelects();
      selectUniverse(initialUni.universe_id, reqDate || initialUni.coverage_end, { load: false });
      setView('splits');
    } else if (reqView === 'changes') {
      state.changesStart = reqStart;
      state.changesEnd = reqEnd;
      el.changesStartInput.value = reqStart;
      el.changesEndInput.value = reqEnd;
      if (reqSort && CHANGES_SORT_KEYS.has(reqSort)) {
        state.changesSortKey = reqSort;
        state.changesSortDir = params.get('dir') === 'asc' ? 'asc' : 'desc';
      }
      populateUniverseSelects();
      selectUniverse(initialUni.universe_id, reqDate || initialUni.coverage_end, { load: false });
      setView('changes');
    } else {
      if (reqSort && UNIVERSES_SORT_KEYS.has(reqSort)) {
        state.universesSortKey = reqSort;
        state.universesSortDir = reqDir;
      }
      populateUniverseSelects();
      selectUniverse(initialUni.universe_id, reqDate || initialUni.coverage_end, { load: false });
      setView('universes');
    }
  } catch (err) {
    showBanner(`Failed to load universes: ${err.message}`, () => init());
  }
}

init();
