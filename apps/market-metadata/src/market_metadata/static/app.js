const state = {
  universes: [],
  builtAtUtc: null,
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
  metaPill: document.getElementById('meta-pill'),
  statRows: document.getElementById('stat-rows'),
  statFigi: document.getElementById('stat-figi'),
  statCik: document.getElementById('stat-cik'),
  statQuery: document.getElementById('stat-query'),
  universeCountBadge: document.getElementById('universe-count-badge'),
  universeList: document.getElementById('universe-list'),
  mobileTabs: document.getElementById('mobile-universe-tabs'),
  manifestBuiltAt: document.getElementById('manifest-built-at'),
  activeTitle: document.getElementById('active-universe-title'),
  activeCoveragePill: document.getElementById('active-coverage-pill'),
  activeDesc: document.getElementById('active-universe-desc'),
  dateInput: document.getElementById('date-input'),
  btnPrevDay: document.getElementById('btn-prev-day'),
  btnNextDay: document.getElementById('btn-next-day'),
  btnDateStart: document.getElementById('btn-date-start'),
  btnDate2020: document.getElementById('btn-date-2020'),
  btnDateLatest: document.getElementById('btn-date-latest'),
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

function getActiveUniverse() {
  return state.universes.find((u) => u.universe_id === state.activeUniverseId) || null;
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

function addDaysIso(isoDate, deltaDays) {
  const [y, m, d] = isoDate.split('-').map(Number);
  const utc = new Date(Date.UTC(y, m - 1, d + deltaDays));
  return utc.toISOString().slice(0, 10);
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

function updateQuickDateButtons() {
  const uni = getActiveUniverse();
  if (!uni) return;

  const has2020 = uni.coverage_start <= '2020-01-01' && '2020-01-01' <= uni.coverage_end;
  el.btnDate2020.classList.toggle('hidden', !has2020);
  el.btnDateStart.classList.toggle('btn-active-date', state.asOfDate === uni.coverage_start);
  el.btnDate2020.classList.toggle('btn-active-date', state.asOfDate === '2020-01-01');
  el.btnDateLatest.classList.toggle('btn-active-date', state.asOfDate === uni.coverage_end);
  el.btnPrevDay.disabled = !state.asOfDate || state.asOfDate <= uni.coverage_start;
  el.btnNextDay.disabled = !state.asOfDate || state.asOfDate >= uni.coverage_end;
}

function renderUniverseSelectors() {
  el.universeCountBadge.textContent = String(state.universes.length);
  el.universeList.replaceChildren();
  el.mobileTabs.replaceChildren();

  for (const uni of state.universes) {
    const isActive = uni.universe_id === state.activeUniverseId;
    const figiPct =
      uni.figi_total_rows > 0
        ? `${((100 * uni.figi_resolved_rows) / uni.figi_total_rows).toFixed(1)}%`
        : '—';

    const card = createEl('button', `universe-card${isActive ? ' active' : ''}`);
    card.type = 'button';
    card.addEventListener('click', () => selectUniverse(uni.universe_id));

    const top = createEl('div', 'universe-card-top');
    const idWrap = createEl('div', 'universe-card-id-wrap');
    idWrap.append(createEl('span', 'status-dot'), createEl('span', 'universe-card-id', uni.universe_id));
    top.append(idWrap, createEl('span', 'status-pill', `${uni.active_count} active`));
    card.append(top);

    if (uni.description) {
      card.append(createEl('div', 'universe-card-desc', uni.description));
    }

    const grid = createEl('div', 'universe-card-grid');

    const covMetric = createEl('div', 'card-metric span-2');
    covMetric.append(
      createEl('span', 'card-metric-label', 'COVERAGE'),
      createEl('span', 'card-metric-val', `${uni.coverage_start} .. ${uni.coverage_end}`)
    );

    const ivMetric = createEl('div', 'card-metric');
    ivMetric.append(
      createEl('span', 'card-metric-label', 'INTERVALS'),
      createEl('span', 'card-metric-val', uni.row_count.toLocaleString())
    );

    const symMetric = createEl('div', 'card-metric');
    symMetric.append(
      createEl('span', 'card-metric-label', 'SYMBOLS'),
      createEl('span', 'card-metric-val', uni.distinct_symbols.toLocaleString())
    );

    const figiMetric = createEl('div', 'card-metric span-2');
    figiMetric.append(
      createEl('span', 'card-metric-label', 'FIGI COVERAGE'),
      createEl(
        'span',
        'card-metric-val',
        `${uni.figi_resolved_rows.toLocaleString()} / ${uni.figi_total_rows.toLocaleString()} (${figiPct})`
      )
    );

    grid.append(covMetric, ivMetric, symMetric, figiMetric);
    card.append(grid);
    el.universeList.append(card);

    const pill = createEl('button', `mobile-tab-pill${isActive ? ' active' : ''}`, uni.universe_id);
    pill.type = 'button';
    pill.addEventListener('click', () => selectUniverse(uni.universe_id));
    el.mobileTabs.append(pill);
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
    el.metaPill.textContent = `${universeId} · ${state.asOfDate}`;

    const figiPct = data.count > 0 ? Math.round((100 * data.figi_count) / data.count) : 0;
    const cikPct = data.count > 0 ? Math.round((100 * data.cik_count) / data.count) : 0;
    el.statRows.textContent = String(data.count);
    el.statFigi.textContent = `${data.figi_count}/${data.count}`;
    el.statFigi.className = `telemetry-val telemetry-val-figi ${figiPct === 100 ? 'good' : 'warn'}`;
    el.statCik.textContent = `${data.cik_count}/${data.count}`;
    el.statCik.className = `telemetry-val telemetry-val-cik ${cikPct === 100 ? 'good' : ''}`;
    el.statQuery.textContent = `${Number(data.query_ms).toFixed(1)}ms`;
    el.statQuery.className = `telemetry-val telemetry-val-query ${data.query_ms < 100 ? 'good' : 'warn'}`;

    updateQuickDateButtons();
    updateExportLink();
    syncUrlParams();
    renderTable();
    el.footerStatus.textContent = `${data.count} constituents in ${universeId} on ${state.asOfDate}. Click any row for membership history.`;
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

  el.activeTitle.textContent = uni.universe_id;
  el.activeCoveragePill.textContent = `${uni.coverage_start} .. ${uni.coverage_end}`;
  el.activeDesc.textContent = uni.description || '';
  el.dateInput.min = uni.coverage_start;
  el.dateInput.max = uni.coverage_end;
  el.dateInput.value = targetDate;

  renderUniverseSelectors();
  updateQuickDateButtons();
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
  el.dateInput.addEventListener('change', () => {
    if (!state.activeUniverseId || !el.dateInput.value) return;
    loadMembers(state.activeUniverseId, el.dateInput.value);
  });

  el.btnPrevDay.addEventListener('click', () => {
    const uni = getActiveUniverse();
    if (!uni || !state.asOfDate) return;
    const prev = clampDate(addDaysIso(state.asOfDate, -1), uni.coverage_start, uni.coverage_end);
    if (prev !== state.asOfDate) loadMembers(uni.universe_id, prev);
  });

  el.btnNextDay.addEventListener('click', () => {
    const uni = getActiveUniverse();
    if (!uni || !state.asOfDate) return;
    const next = clampDate(addDaysIso(state.asOfDate, 1), uni.coverage_start, uni.coverage_end);
    if (next !== state.asOfDate) loadMembers(uni.universe_id, next);
  });

  el.btnDateStart.addEventListener('click', () => {
    const uni = getActiveUniverse();
    if (uni) loadMembers(uni.universe_id, uni.coverage_start);
  });

  el.btnDate2020.addEventListener('click', () => {
    const uni = getActiveUniverse();
    if (uni) loadMembers(uni.universe_id, '2020-01-01');
  });

  el.btnDateLatest.addEventListener('click', () => {
    const uni = getActiveUniverse();
    if (uni) loadMembers(uni.universe_id, uni.coverage_end);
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
    state.builtAtUtc = data.built_at_utc || null;

    if (state.builtAtUtc) {
      const compact = String(state.builtAtUtc).replace('T', ' ').slice(0, 19);
      el.manifestBuiltAt.textContent = `Built ${compact} UTC`;
    }

    if (state.universes.length === 0) {
      showError('No universes are defined in _meta/manifest.json.');
      el.metaPill.textContent = 'No universes';
      return;
    }

    const params = new URLSearchParams(window.location.search);
    const reqUid = (params.get('universe') || '').toUpperCase();
    const reqDate = params.get('date') || '';
    const initial =
      state.universes.find((u) => u.universe_id === reqUid) || state.universes[0];

    selectUniverse(initial.universe_id, reqDate || initial.coverage_end);
  } catch (err) {
    showError(`Failed to load universes: ${err.message}`);
    el.metaPill.textContent = 'Error';
  }
}

init();
