const state = {
  universes: [],
  activeUniverseId: null,
  asOfDate: '',
  rows: [],
  coverageStart: '',
  coverageEnd: '',
  filterText: '',
  sortKey: 'symbol',
  sortDir: 'asc',
  membersAbort: null,
  historyAbort: null,
};

const el = {
  universeSelect: document.getElementById('universe-select'),
  dateInput: document.getElementById('date-input'),
  filterInput: document.getElementById('filter-input'),
  filterCount: document.getElementById('filter-count'),
  btnClearFilter: document.getElementById('btn-clear-filter'),
  btnCopyTsv: document.getElementById('btn-copy-tsv'),
  btnDownloadTsv: document.getElementById('btn-download-tsv'),
  errorBanner: document.getElementById('error-banner'),
  tableHeadRow: document.getElementById('table-head-row'),
  tableBody: document.getElementById('table-body'),
  tableEmpty: document.getElementById('table-empty'),
  footerStatus: document.getElementById('footer-status'),
  historyModal: document.getElementById('history-modal'),
  historyTitle: document.getElementById('history-modal-title'),
  historySubtitle: document.getElementById('history-modal-subtitle'),
  historyBody: document.getElementById('history-modal-body'),
  btnCloseHistory: document.getElementById('btn-close-history'),
  btnCloseHistoryFooter: document.getElementById('btn-close-history-footer'),
  btnHelp: document.getElementById('btn-help'),
  helpModal: document.getElementById('help-modal'),
  btnCloseHelp: document.getElementById('btn-close-help'),
  btnCloseHelpFooter: document.getElementById('btn-close-help-footer'),
};

function createEl(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function syncUrlParams() {
  if (!state.activeUniverseId) return;
  const params = new URLSearchParams(window.location.search);
  params.set('universe', state.activeUniverseId);
  if (state.asOfDate) {
    params.set('date', state.asOfDate);
  } else {
    params.delete('date');
  }
  const next = `${window.location.pathname}?${params.toString()}`;
  window.history.replaceState(null, '', next);
}

function clampDate(isoDate, start, end) {
  if (start && isoDate < start) return start;
  if (end && isoDate > end) return end;
  return isoDate;
}

function showError(msg) {
  if (!msg) {
    el.errorBanner.textContent = '';
    el.errorBanner.classList.add('hidden');
    return;
  }
  el.errorBanner.textContent = msg;
  el.errorBanner.classList.remove('hidden');
}

function updateExportLink() {
  if (!state.activeUniverseId || !state.asOfDate) {
    el.btnDownloadTsv.setAttribute('href', '#');
    return;
  }
  const uid = encodeURIComponent(state.activeUniverseId);
  const dt = encodeURIComponent(state.asOfDate);
  el.btnDownloadTsv.setAttribute('href', `/api/universes/${uid}/export.tsv?date=${dt}`);
  el.btnDownloadTsv.setAttribute(
    'download',
    `${state.activeUniverseId.toLowerCase()}_${state.asOfDate}.tsv`
  );
}

function populateUniverseSelect() {
  el.universeSelect.replaceChildren();
  for (const uni of state.universes) {
    const label =
      uni.name && uni.name !== uni.universe_id
        ? `${uni.universe_id} — ${uni.name}`
        : uni.universe_id;
    const opt = createEl('option', '', label);
    opt.value = uni.universe_id;
    el.universeSelect.append(opt);
  }
  if (state.activeUniverseId) {
    el.universeSelect.value = state.activeUniverseId;
  }
}

function getFilteredAndSortedRows() {
  const query = state.filterText.trim().toLowerCase();
  const indexed = state.rows.map((row, idx) => ({ ...row, row_num: idx + 1 }));
  const filtered = !query
    ? indexed
    : indexed.filter((row) =>
        [row.symbol, row.name, row.instrument_id, row.share_class_figi, row.cik]
          .filter(Boolean)
          .some((val) => String(val).toLowerCase().includes(query))
      );

  const key = state.sortKey;
  const dir = state.sortDir === 'desc' ? -1 : 1;

  filtered.sort((a, b) => {
    if (key === 'row_num') {
      return (a.row_num - b.row_num) * dir;
    }
    const av = a[key];
    const bv = b[key];
    const aEmpty = av === null || av === undefined || av === '';
    const bEmpty = bv === null || bv === undefined || bv === '';
    if (aEmpty && bEmpty) return a.symbol.localeCompare(b.symbol);
    if (aEmpty) return 1;
    if (bEmpty) return -1;
    const cmp = String(av).localeCompare(String(bv));
    return cmp !== 0 ? cmp * dir : a.symbol.localeCompare(b.symbol);
  });

  return filtered;
}

function updateSortIndicators() {
  const headers = el.tableHeadRow.querySelectorAll('th.sortable');
  headers.forEach((th) => {
    const ind = th.querySelector('.sort-indicator');
    if (!ind) return;
    if (th.dataset.sort === state.sortKey) {
      ind.textContent = state.sortDir === 'asc' ? '▲' : '▼';
    } else {
      ind.textContent = '';
    }
  });
}

function renderTable() {
  updateSortIndicators();
  const visible = getFilteredAndSortedRows();
  el.filterCount.textContent = `${visible.length} / ${state.rows.length}`;
  el.btnClearFilter.classList.toggle('hidden', state.filterText.length === 0);

  el.tableBody.replaceChildren();
  if (visible.length === 0) {
    el.tableEmpty.classList.remove('hidden');
    el.tableEmpty.textContent =
      state.rows.length === 0
        ? 'No constituents found for this date.'
        : `No rows match "${state.filterText.trim()}".`;
    return;
  }

  el.tableEmpty.classList.add('hidden');
  const frag = document.createDocumentFragment();
  for (const row of visible) {
    const tr = createEl('tr');
    tr.title = `Click to inspect ${row.symbol} membership history`;
    tr.addEventListener('click', () => openSymbolHistory(row.symbol));

    const tdIdx = createEl('td', 'cell-idx', row.row_num);
    const tdSym = createEl('td', 'cell-sym', row.symbol);
    const tdName = createEl('td', 'cell-name', row.name);
    tdName.title = row.name;

    const tdFigi = createEl(
      'td',
      row.instrument_id ? 'cell-mono' : 'cell-missing',
      row.instrument_id || '—'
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

async function loadMembers(universeId, asOfDate) {
  if (state.membersAbort) state.membersAbort.abort();
  const controller = new AbortController();
  state.membersAbort = controller;

  showError('');
  el.footerStatus.textContent = `Loading ${universeId} as of ${asOfDate}…`;

  try {
    const url = `/api/universes/${encodeURIComponent(universeId)}/members?date=${encodeURIComponent(
      asOfDate
    )}`;
    const res = await fetch(url, { signal: controller.signal });
    const data = await res.json();
    if (!res.ok) {
      showError(data.error || `Failed to load ${universeId} constituents (${res.status})`);
      state.rows = [];
      renderTable();
      el.footerStatus.textContent = 'Query failed.';
      return;
    }

    state.rows = data.rows || [];
    state.coverageStart = data.coverage_start;
    state.coverageEnd = data.coverage_end;
    state.asOfDate = data.as_of_date;

    el.dateInput.value = state.asOfDate;
    el.dateInput.min = state.coverageStart;
    el.dateInput.max = state.coverageEnd;

    updateExportLink();
    syncUrlParams();
    renderTable();
    el.footerStatus.textContent =
      `${data.universe_id} · ${data.count} constituents as of ${data.as_of_date} · ` +
      `Coverage ${data.coverage_start} .. ${data.coverage_end} · Click any row for history`;
  } catch (err) {
    if (err.name === 'AbortError') return;
    showError(`Network error loading constituents: ${err.message}`);
    el.footerStatus.textContent = 'Network error.';
  }
}

function selectUniverse(universeId, requestedDate) {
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

  updateExportLink();
  loadMembers(uni.universe_id, targetDate);
}

async function openSymbolHistory(symbol) {
  if (!state.activeUniverseId) return;
  if (state.historyAbort) state.historyAbort.abort();
  const controller = new AbortController();
  state.historyAbort = controller;

  el.historyTitle.textContent = symbol;
  el.historySubtitle.textContent = state.activeUniverseId;
  el.historyBody.replaceChildren(createEl('div', 'empty-state', 'Loading membership history…'));
  el.historyModal.classList.remove('hidden');

  try {
    const url = `/api/universes/${encodeURIComponent(
      state.activeUniverseId
    )}/history?symbol=${encodeURIComponent(symbol)}`;
    const res = await fetch(url, { signal: controller.signal });
    const data = await res.json();
    if (!res.ok) {
      el.historyBody.replaceChildren(
        createEl('div', 'alert-banner', data.error || 'Failed to load history')
      );
      return;
    }

    const intervals = data.intervals || [];
    if (intervals.length === 0) {
      el.historyBody.replaceChildren(
        createEl('div', 'empty-state', `No intervals found for ${symbol}.`)
      );
      return;
    }

    const wrap = createEl('div', 'history-table-wrap');
    const table = createEl('table', 'data-table');
    const thead = createEl('thead');
    const hrow = createEl('tr');
    for (const label of [
      'VALID FROM',
      'VALID TO',
      'NAME',
      'COMPOSITE FIGI',
      'SHARE CLASS FIGI',
      'CIK',
    ]) {
      hrow.append(createEl('th', '', label));
    }
    thead.append(hrow);

    const tbody = createEl('tbody');
    for (const iv of intervals) {
      const tr = createEl('tr');
      const tdFrom = createEl('td', 'cell-mono', iv.valid_from);
      const tdTo = createEl('td', 'cell-mono');
      if (iv.valid_to) {
        tdTo.textContent = iv.valid_to;
      } else {
        tdTo.append(createEl('span', 'badge-active', 'ACTIVE'));
      }
      const tdName = createEl('td', 'cell-name', iv.name);
      const tdFigi = createEl(
        'td',
        iv.instrument_id ? 'cell-mono' : 'cell-missing',
        iv.instrument_id || '—'
      );
      const tdScFigi = createEl(
        'td',
        iv.share_class_figi ? 'cell-mono' : 'cell-missing',
        iv.share_class_figi || '—'
      );
      const tdCik = createEl('td', iv.cik ? 'cell-mono' : 'cell-missing', iv.cik || '—');
      tr.append(tdFrom, tdTo, tdName, tdFigi, tdScFigi, tdCik);
      tbody.append(tr);
    }

    table.append(thead, tbody);
    wrap.append(table);

    const summary = createEl(
      'div',
      'muted-mono',
      `${intervals.length} interval${intervals.length === 1 ? '' : 's'} in ${data.universe_id}`
    );
    el.historyBody.replaceChildren(summary, wrap);
  } catch (err) {
    if (err.name === 'AbortError') return;
    el.historyBody.replaceChildren(
      createEl('div', 'alert-banner', `Failed to fetch history: ${err.message}`)
    );
  }
}

function closeHistoryModal() {
  if (state.historyAbort) state.historyAbort.abort();
  el.historyModal.classList.add('hidden');
}

async function copyTsvToClipboard() {
  if (!state.activeUniverseId || !state.asOfDate) return;
  const original = el.btnCopyTsv.textContent;
  el.btnCopyTsv.disabled = true;
  try {
    const url = `/api/universes/${encodeURIComponent(
      state.activeUniverseId
    )}/export.tsv?date=${encodeURIComponent(state.asOfDate)}`;
    const res = await fetch(url);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const tsv = await res.text();
    await navigator.clipboard.writeText(tsv);
    el.btnCopyTsv.textContent = 'Copied!';
    setTimeout(() => {
      el.btnCopyTsv.textContent = original;
    }, 1500);
  } catch (err) {
    showError(`Could not copy TSV: ${err.message}`);
    el.btnCopyTsv.textContent = original;
  } finally {
    el.btnCopyTsv.disabled = false;
  }
}

function bindEvents() {
  el.universeSelect.addEventListener('change', () => {
    if (!el.universeSelect.value) return;
    selectUniverse(el.universeSelect.value);
  });

  el.dateInput.addEventListener('change', () => {
    if (!state.activeUniverseId || !el.dateInput.value) return;
    loadMembers(state.activeUniverseId, el.dateInput.value);
  });

  el.filterInput.addEventListener('input', () => {
    state.filterText = el.filterInput.value;
    renderTable();
  });

  el.btnClearFilter.addEventListener('click', () => {
    state.filterText = '';
    el.filterInput.value = '';
    renderTable();
    el.filterInput.focus();
  });

  el.tableHeadRow.addEventListener('click', (event) => {
    const th = event.target.closest('th.sortable');
    if (!th || !th.dataset.sort) return;
    const key = th.dataset.sort;
    if (state.sortKey === key) {
      state.sortDir = state.sortDir === 'asc' ? 'desc' : 'asc';
    } else {
      state.sortKey = key;
      state.sortDir = 'asc';
    }
    renderTable();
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
      closeHistoryModal();
      el.helpModal.classList.add('hidden');
    }
  });
}

async function init() {
  bindEvents();
  try {
    const res = await fetch('/api/universes');
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);

    state.universes = data.universes || [];
    if (state.universes.length === 0) {
      showError('No universes are defined in _meta/manifest.json.');
      el.footerStatus.textContent = 'No universes available.';
      return;
    }

    const params = new URLSearchParams(window.location.search);
    const reqUid = (params.get('universe') || '').toUpperCase();
    const reqDate = params.get('date') || '';
    const initial =
      state.universes.find((u) => u.universe_id === reqUid) || state.universes[0];

    populateUniverseSelect();
    selectUniverse(initial.universe_id, reqDate || initial.coverage_end);
  } catch (err) {
    showError(`Failed to load universes: ${err.message}`);
    el.footerStatus.textContent = 'Failed to load universes.';
  }
}

init();
