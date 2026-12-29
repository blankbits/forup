// Minimal read-only Backtest Engine ledger client (zero background polling).
(function () {
  'use strict';

  const elTabRuns = document.getElementById('tab-runs');
  const elTabLockbox = document.getElementById('tab-lockbox');
  const elPanelRuns = document.getElementById('panel-runs');
  const elPanelLockbox = document.getElementById('panel-lockbox');
  const elRunsTbody = document.getElementById('runs-tbody');
  const elLockboxTbody = document.getElementById('lockbox-tbody');
  const elBackdrop = document.getElementById('detail-backdrop');
  const elDetailTitle = document.getElementById('detail-title');
  const elDetailBody = document.getElementById('detail-body');
  const elDetailClose = document.getElementById('detail-close');

  const alertStrip = window.ForupAlertStrip.mount('conn-alert-strip');
  let lockboxLoaded = false;

  function esc(val) {
    return String(val ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function fmtNum(val, digits) {
    if (val === null || val === undefined || val === '' || !Number.isFinite(Number(val))) {
      return '—';
    }
    return Number(val).toFixed(digits === undefined ? 2 : digits);
  }

  function signClass(val) {
    if (val === null || val === undefined) return '';
    const n = Number(val);
    return n > 0 ? 'pos' : n < 0 ? 'neg' : '';
  }

  function setTab(tab) {
    const isRuns = tab === 'runs';
    elTabRuns.classList.toggle('active', isRuns);
    elTabLockbox.classList.toggle('active', !isRuns);
    elTabRuns.setAttribute('aria-selected', String(isRuns));
    elTabLockbox.setAttribute('aria-selected', String(!isRuns));
    elPanelRuns.classList.toggle('hidden', !isRuns);
    elPanelLockbox.classList.toggle('hidden', isRuns);
    if (!isRuns && !lockboxLoaded) {
      loadLockbox();
    }
  }

  function renderErrorRow(tbody, cols, message, onRetryId) {
    tbody.innerHTML =
      '<tr><td colspan="' +
      cols +
      '" class="empty-cell">' +
      esc(message) +
      ' <button id="' +
      onRetryId +
      '" class="btn-link" type="button">Retry</button></td></tr>';
    const btn = document.getElementById(onRetryId);
    if (btn) {
      btn.addEventListener('click', onRetryId === 'retry-runs' ? loadRuns : loadLockbox);
    }
  }

  let runsController = null;
  let runsSeq = 0;
  let lockboxController = null;
  let lockboxSeq = 0;

  async function loadRuns() {
    if (runsController) {
      runsController.abort();
    }
    const seq = ++runsSeq;
    const controller = new AbortController();
    runsController = controller;
    elRunsTbody.innerHTML = '<tr><td colspan="7" class="empty-cell">Loading…</td></tr>';
    try {
      const resp = await fetch('/api/runs', { signal: controller.signal });
      if (!resp.ok) throw new Error('HTTP ' + resp.status);
      const data = await resp.json();
      if (seq !== runsSeq) return;
      alertStrip.clear();
      const runs = data.runs || [];
      if (runs.length === 0) {
        elRunsTbody.innerHTML = '<tr><td colspan="7" class="empty-cell">No runs recorded.</td></tr>';
        return;
      }
      elRunsTbody.innerHTML = runs
        .map(function (r) {
          const tw = ((r.headline_metrics || {}).trade_weighted || {}).combined || {};
          const raw = tw.raw || {};
          const rawSr = raw.sharpe_annualized;
          const resSr = (tw.market_residual || {}).sharpe_annualized;
          const nTrades = raw.n_trades ?? tw.n_trades ?? r.trade_count;
          return (
            '<tr class="clickable-row" tabindex="0" role="button" data-run-id="' +
            esc(r.run_id) +
            '">' +
            '<td class="mono">' + esc(r.run_id) + '</td>' +
            '<td class="mono">' + esc(r.strategy_id) + '</td>' +
            '<td class="mono muted">' + esc(r.run_mode) + '</td>' +
            '<td class="mono muted">' + esc(r.date_start) + '..' + esc(r.date_end) + '</td>' +
            '<td class="col-num muted">' + (nTrades === undefined || nTrades === null ? '—' : esc(nTrades)) + '</td>' +
            '<td class="col-num ' + signClass(rawSr) + '">' + fmtNum(rawSr) + '</td>' +
            '<td class="col-num ' + signClass(resSr) + '">' + fmtNum(resSr) + '</td>' +
            '</tr>'
          );
        })
        .join('');
    } catch (err) {
      if (err && err.name === 'AbortError') return;
      if (seq !== runsSeq) return;
      const classified = window.ForupAlertStrip.classifyError(
        err,
        'GCP',
        'Unable to reach GCP storage — ledger unavailable'
      );
      alertStrip.show({
        source: classified.source,
        severity: classified.severity,
        message: 'Ledger unavailable — ' + classified.message,
        onRetry: loadRuns,
      });
      renderErrorRow(elRunsTbody, 7, 'Unavailable (' + (err.message || 'error') + ').', 'retry-runs');
    } finally {
      if (runsController === controller) {
        runsController = null;
      }
    }
  }

  async function loadLockbox() {
    if (lockboxController) {
      lockboxController.abort();
    }
    const seq = ++lockboxSeq;
    const controller = new AbortController();
    lockboxController = controller;
    elLockboxTbody.innerHTML = '<tr><td colspan="6" class="empty-cell">Loading…</td></tr>';
    try {
      const resp = await fetch('/api/lockbox', { signal: controller.signal });
      if (!resp.ok) throw new Error('HTTP ' + resp.status);
      const data = await resp.json();
      if (seq !== lockboxSeq) return;
      alertStrip.clear();
      lockboxLoaded = true;
      const audits = data.audits || [];
      if (audits.length === 0) {
        elLockboxTbody.innerHTML =
          '<tr><td colspan="6" class="empty-cell">No 2025 lockbox unlocks recorded (lockbox intact).</td></tr>';
        return;
      }
      elLockboxTbody.innerHTML = audits
        .map(function (a) {
          return (
            '<tr>' +
            '<td class="mono muted">' + esc(a.created_at_utc) + '</td>' +
            '<td class="mono">' + esc(a.run_id) + '</td>' +
            '<td class="mono">' + esc(a.family_id) + '</td>' +
            '<td class="mono">' + esc(a.strategy_id) + '</td>' +
            '<td class="mono">' + esc(a.authorized_by) + '</td>' +
            '<td>' + esc(a.reason) + '</td>' +
            '</tr>'
          );
        })
        .join('');
    } catch (err) {
      if (err && err.name === 'AbortError') return;
      if (seq !== lockboxSeq) return;
      const classified = window.ForupAlertStrip.classifyError(
        err,
        'GCP',
        'Unable to reach GCP storage — lockbox audit unavailable'
      );
      alertStrip.show({
        source: classified.source,
        severity: classified.severity,
        message: 'Lockbox audit unavailable — ' + classified.message,
        onRetry: loadLockbox,
      });
      renderErrorRow(elLockboxTbody, 6, 'Unavailable (' + (err.message || 'error') + ').', 'retry-lockbox');
    } finally {
      if (lockboxController === controller) {
        lockboxController = null;
      }
    }
  }

  let detailController = null;
  let detailSeq = 0;
  let lastFocusedEl = null;

  function closeDetail() {
    if (detailController) {
      detailController.abort();
      detailController = null;
    }
    detailSeq += 1;
    elBackdrop.classList.add('hidden');
    if (lastFocusedEl && typeof lastFocusedEl.focus === 'function') {
      lastFocusedEl.focus();
      lastFocusedEl = null;
    }
  }

  async function readErrorMessage(resp) {
    try {
      const payload = await resp.json();
      if (payload && payload.error) return String(payload.error);
    } catch (_) {
      // ignore non-JSON error body
    }
    return 'HTTP ' + resp.status;
  }

  async function openRunDetail(runId) {
    if (detailController) {
      detailController.abort();
    }
    const seq = ++detailSeq;
    const controller = new AbortController();
    detailController = controller;
    if (elBackdrop.classList.contains('hidden')) {
      lastFocusedEl = document.activeElement;
    }
    elDetailTitle.textContent = runId;
    elDetailBody.innerHTML = '<div class="muted">Loading…</div>';
    elBackdrop.classList.remove('hidden');
    if (elDetailClose) elDetailClose.focus();
    try {
      const resp = await fetch('/api/runs/' + encodeURIComponent(runId), {
        signal: controller.signal,
      });
      if (!resp.ok) throw new Error(await readErrorMessage(resp));
      const data = await resp.json();
      if (seq !== detailSeq) return;
      alertStrip.clear();
      const entry = data.entry || {};
      const report = data.report || {};
      const metaRows = [
        ['Family', entry.family_id],
        ['Strategy', entry.strategy_id],
        ['Mode', entry.run_mode],
        ['Dates', (entry.date_start || '') + '..' + (entry.date_end || '')],
        ['Trials (M)', entry.trial_count_m],
        ['Created', entry.created_at_utc],
      ];
      const statsSummary = report.stats_summary || {};
      const cpcvSummary = statsSummary.cpcv_path_summary;
      if (cpcvSummary && cpcvSummary.n_paths) {
        const resSrDist =
          ((cpcvSummary.trade_weighted || {}).market_residual || {}).sharpe_annualized || {};
        const dsrDist = ((statsSummary.dsr_residual || {}).path_distribution || {}).dsr || {};
        metaRows.push(['CPCV Paths', cpcvSummary.n_paths]);
        metaRows.push([
          'Resid SR (Med / IQR / Min)',
          fmtNum(resSrDist.median) + ' / ' + fmtNum(resSrDist.iqr) + ' / ' + fmtNum(resSrDist.min),
        ]);
        metaRows.push([
          'DSR (Med / Min)',
          fmtNum(dsrDist.median) + ' / ' + fmtNum(dsrDist.min),
        ]);
      }
      const metaHtml =
        '<div class="detail-grid">' +
        metaRows
          .map(function (kv) {
            return (
              '<div class="detail-kv"><span class="detail-k">' +
              esc(kv[0]) +
              '</span><span class="mono">' +
              esc(kv[1] ?? '—') +
              '</span></div>'
            );
          })
          .join('') +
        '</div>';
      const jsonBlock =
        '<pre class="detail-json">' + esc(JSON.stringify(report, null, 2)) + '</pre>';
      elDetailBody.innerHTML = metaHtml + jsonBlock;
    } catch (err) {
      if (err && err.name === 'AbortError') return;
      if (seq !== detailSeq) return;
      const classified = window.ForupAlertStrip.classifyError(
        err,
        'GCP',
        'Unable to reach GCP storage — run detail unavailable'
      );
      alertStrip.show({
        source: classified.source,
        severity: classified.severity,
        message: 'Run detail unavailable — ' + classified.message,
        onRetry: function () { return openRunDetail(runId); },
      });
      elDetailBody.innerHTML =
        '<div class="neg">Failed to load run detail (' + esc(err.message || 'error') + ').</div>';
    } finally {
      if (detailController === controller) {
        detailController = null;
      }
    }
  }

  elTabRuns.addEventListener('click', function () { setTab('runs'); });
  elTabLockbox.addEventListener('click', function () { setTab('lockbox'); });
  elRunsTbody.addEventListener('click', function (ev) {
    const tr = ev.target.closest('tr[data-run-id]');
    if (tr) openRunDetail(tr.getAttribute('data-run-id'));
  });
  elRunsTbody.addEventListener('keydown', function (ev) {
    if (ev.key !== 'Enter' && ev.key !== ' ') return;
    const tr = ev.target.closest('tr[data-run-id]');
    if (!tr) return;
    ev.preventDefault();
    openRunDetail(tr.getAttribute('data-run-id'));
  });
  elDetailClose.addEventListener('click', closeDetail);
  elBackdrop.addEventListener('click', function (ev) {
    if (ev.target === elBackdrop) closeDetail();
  });
  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape' && !elBackdrop.classList.contains('hidden')) {
      closeDetail();
    }
  });

  loadRuns();
})();
