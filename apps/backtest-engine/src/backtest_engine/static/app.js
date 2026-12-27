// Read-only Backtest Engine Ledger client.
// Intentionally zero background polling / timers so Cloud Run scales cleanly to zero.
(function () {
  'use strict';

  const state = {
    runs: [],
    selectedRunId: null,
    selectedDetail: null,
    aggregation: 'trade_weighted',
  };

  const elTbody = document.getElementById('runs-tbody');
  const elCount = document.getElementById('runs-count');
  const elDetail = document.getElementById('detail-content');
  const elFamily = document.getElementById('filter-family');
  const elStrategy = document.getElementById('filter-strategy');
  const elRefresh = document.getElementById('btn-refresh');
  const elLockbox = document.getElementById('lockbox-status');
  const elAggTw = document.getElementById('agg-tw');
  const elAggEw = document.getElementById('agg-ew');

  function esc(val) {
    return String(val ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function fmtNum(val, digits) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return '—';
    return Number(val).toFixed(digits);
  }

  function fmtPct(val, digits) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return '—';
    return (Number(val) * 100).toFixed(digits) + '%';
  }

  function signClass(val) {
    if (val === null || val === undefined) return '';
    const n = Number(val);
    if (n > 0) return 'pos';
    if (n < 0) return 'neg';
    return '';
  }

  function renderLockbox(audits) {
    if (!audits || audits.length === 0) {
      elLockbox.className = 'pill pill-green';
      elLockbox.textContent = '2025 LOCKBOX: INTACT';
    } else {
      elLockbox.className = 'pill pill-amber';
      elLockbox.textContent = '2025 LOCKBOX: ' + audits.length + ' UNLOCK(S)';
    }
  }

  function renderRuns() {
    elCount.textContent = state.runs.length + (state.runs.length === 1 ? ' run' : ' runs');
    if (state.runs.length === 0) {
      elTbody.innerHTML = '<tr><td colspan="8" class="empty-cell">No experiment runs recorded in this ledger yet.</td></tr>';
      return;
    }
    elTbody.innerHTML = state.runs
      .map(function (r) {
        const tw = ((r.headline_metrics || {}).trade_weighted || {}).combined || {};
        const rawSr = (tw.raw || {}).sharpe_annualized;
        const resSr = (tw.market_residual || {}).sharpe_annualized;
        const cls = r.run_id === state.selectedRunId ? 'run-row selected' : 'run-row';
        const lockTag = r.is_lockbox_2025 ? ' <span class="pill pill-amber">2025</span>' : '';
        return (
          '<tr class="' + cls + '" data-run-id="' + esc(r.run_id) + '">' +
          '<td class="mono">' + esc(r.run_id) + lockTag + '</td>' +
          '<td class="mono">' + esc(r.family_id) + '</td>' +
          '<td class="mono">' + esc(r.strategy_id) + '</td>' +
          '<td class="mono muted">' + esc(r.run_mode) + '</td>' +
          '<td class="mono muted">' + esc(r.date_start) + '..' + esc(r.date_end) + '</td>' +
          '<td class="num">' + esc(r.trial_count_m) + '</td>' +
          '<td class="num ' + signClass(rawSr) + '">' + fmtNum(rawSr, 2) + '</td>' +
          '<td class="num ' + signClass(resSr) + '">' + fmtNum(resSr, 2) + '</td>' +
          '</tr>'
        );
      })
      .join('');

    elTbody.querySelectorAll('tr.run-row').forEach(function (tr) {
      tr.addEventListener('click', function () {
        selectRun(tr.getAttribute('data-run-id'));
      });
    });
  }

  function renderViewTable(title, breakdown) {
    if (!breakdown) return '';
    const rows = ['combined', 'long', 'short']
      .map(function (side) {
        const views = breakdown[side] || {};
        const raw = views.raw || {};
        const ebta = views.ebta_detrended || {};
        const res = views.market_residual || {};
        return (
          '<tr>' +
          '<td class="mono">' + esc(side.toUpperCase()) + '</td>' +
          '<td class="num">' + esc(raw.n_trades ?? 0) + '</td>' +
          '<td class="num ' + signClass(raw.sharpe_annualized) + '">' + fmtNum(raw.sharpe_annualized, 2) + '</td>' +
          '<td class="num ' + signClass(ebta.sharpe_annualized) + '">' + fmtNum(ebta.sharpe_annualized, 2) + '</td>' +
          '<td class="num ' + signClass(res.sharpe_annualized) + '">' + fmtNum(res.sharpe_annualized, 2) + '</td>' +
          '<td class="num ' + signClass(raw.mean_trade_bps) + '">' + fmtNum(raw.mean_trade_bps, 2) + '</td>' +
          '<td class="num ' + signClass(res.mean_trade_bps) + '">' + fmtNum(res.mean_trade_bps, 2) + '</td>' +
          '<td class="num">' + fmtPct(res.win_rate, 1) + '</td>' +
          '<td class="num neg">' + fmtPct(res.max_drawdown, 2) + '</td>' +
          '</tr>'
        );
      })
      .join('');

    return (
      '<div>' +
      '<div class="section-title">' + esc(title) + '</div>' +
      '<table class="data-table">' +
      '<thead><tr>' +
      '<th>SLICE</th><th class="num">N</th><th class="num">RAW SR</th><th class="num">EBTA SR</th>' +
      '<th class="num">RESID SR</th><th class="num">RAW BPS</th><th class="num">RESID BPS</th>' +
      '<th class="num">WIN%</th><th class="num">MAX DD</th>' +
      '</tr></thead>' +
      '<tbody>' + rows + '</tbody></table></div>'
    );
  }

  function renderDetail() {
    if (!state.selectedDetail) {
      elDetail.innerHTML = '<div class="empty-cell">Select a run from the ledger to inspect 3-view metrics, long/short slices, tape-correction sensitivity, and statistical tests.</div>';
      return;
    }
    const entry = state.selectedDetail.entry || {};
    const report = state.selectedDetail.report || {};
    const audit = report.audit || {};
    const allAgg = (audit.all_rows || {})[state.aggregation];
    const exclAgg = (audit.excl_corrected || {})[state.aggregation];
    const stats = report.stats_summary || entry.stats_summary || {};
    const dsr = stats.dsr_residual || {};
    const pbo = stats.pbo || {};
    const spa = stats.hansen_spa || {};

    const skipEntries = Object.entries(entry.skip_summary || {});
    const skipText = skipEntries.length
      ? skipEntries.map(function (kv) { return kv[0] + '=' + kv[1]; }).join(', ')
      : 'none';

    const anomEntries = Object.entries(entry.exit_anomaly_summary || {});
    const anomText = anomEntries.length
      ? anomEntries.map(function (kv) { return kv[0] + '=' + kv[1]; }).join(', ')
      : 'none';

    elDetail.innerHTML =
      '<div class="meta-grid">' +
      '<div class="meta-card"><div class="meta-label">Run ID</div><div class="meta-val">' + esc(entry.run_id) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">Git SHA</div><div class="meta-val">' + esc(entry.git_sha) + (entry.git_dirty ? ' (dirty)' : '') + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">Config Hash</div><div class="meta-val">' + esc(entry.config_hash) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">Trial Count M</div><div class="meta-val">' + esc(entry.trial_count_m) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">DSR (Residual)</div><div class="meta-val">' + fmtNum(dsr.dsr, 3) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">PBO</div><div class="meta-val">' + fmtNum(pbo.pbo, 3) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">Hansen SPA p(c)</div><div class="meta-val">' + fmtNum(spa.p_value_consistent, 4) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">Corrected Prints</div><div class="meta-val">' + esc(audit.corrected_trade_count ?? 0) + ' (' + fmtPct(audit.corrected_trade_frac, 2) + ')</div></div>' +
      '</div>' +
      renderViewTable('ALL ROWS (' + state.aggregation.toUpperCase() + ')', allAgg) +
      renderViewTable('EXCL. CORRECTED PRINTS (' + state.aggregation.toUpperCase() + ')', exclAgg) +
      '<div class="meta-grid">' +
      '<div class="meta-card"><div class="meta-label">Delta Sharpe (Raw / Resid)</div><div class="meta-val">' + fmtNum(audit.delta_sharpe_raw, 3) + ' / ' + fmtNum(audit.delta_sharpe_residual, 3) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">Entry Skips</div><div class="meta-val">' + esc(skipText) + '</div></div>' +
      '<div class="meta-card"><div class="meta-label">Exit Anomalies</div><div class="meta-val">' + esc(anomText) + '</div></div>' +
      '</div>';
  }

  async function selectRun(runId) {
    if (!runId) return;
    state.selectedRunId = runId;
    renderRuns();
    elDetail.innerHTML = '<div class="empty-cell">Loading run ' + esc(runId) + '…</div>';
    try {
      const resp = await fetch('/api/runs/' + encodeURIComponent(runId));
      if (!resp.ok) throw new Error('HTTP ' + resp.status);
      state.selectedDetail = await resp.json();
      renderDetail();
    } catch (err) {
      elDetail.innerHTML = '<div class="empty-cell neg">Failed to load run: ' + esc(err.message) + '</div>';
    }
  }

  async function loadAll() {
    const params = new URLSearchParams();
    const fam = elFamily.value.trim();
    const strat = elStrategy.value.trim();
    if (fam) params.set('family_id', fam);
    if (strat) params.set('strategy_id', strat);
    const qs = params.toString() ? '?' + params.toString() : '';

    try {
      const [runsResp, lbResp] = await Promise.all([
        fetch('/api/runs' + qs),
        fetch('/api/lockbox'),
      ]);
      if (!runsResp.ok) throw new Error('HTTP ' + runsResp.status);
      const runsData = await runsResp.json();
      state.runs = runsData.runs || [];
      renderRuns();
      if (lbResp.ok) {
        const lbData = await lbResp.json();
        renderLockbox(lbData.audits || []);
      }
    } catch (err) {
      elTbody.innerHTML = '<tr><td colspan="8" class="empty-cell neg">Failed to load ledger: ' + esc(err.message) + '</td></tr>';
    }
  }

  elRefresh.addEventListener('click', loadAll);
  elFamily.addEventListener('change', loadAll);
  elStrategy.addEventListener('change', loadAll);
  elAggTw.addEventListener('click', function () {
    state.aggregation = 'trade_weighted';
    elAggTw.classList.add('active');
    elAggEw.classList.remove('active');
    renderDetail();
  });
  elAggEw.addEventListener('click', function () {
    state.aggregation = 'equal_weight_by_day';
    elAggEw.classList.add('active');
    elAggTw.classList.remove('active');
    renderDetail();
  });

  loadAll();
})();
