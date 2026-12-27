// Minimal read-only Backtest Engine placeholder client (zero background polling).
(function () {
  'use strict';

  const elTbody = document.getElementById('runs-tbody');

  function esc(val) {
    return String(val ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function fmtNum(val) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return '—';
    return Number(val).toFixed(2);
  }

  function signClass(val) {
    if (val === null || val === undefined) return '';
    const n = Number(val);
    return n > 0 ? 'pos' : n < 0 ? 'neg' : '';
  }

  async function loadRuns() {
    try {
      const resp = await fetch('/api/runs');
      if (!resp.ok) throw new Error('HTTP ' + resp.status);
      const data = await resp.json();
      const runs = data.runs || [];
      if (runs.length === 0) {
        elTbody.innerHTML = '<tr><td colspan="6" class="empty-cell">No runs.</td></tr>';
        return;
      }
      elTbody.innerHTML = runs
        .map(function (r) {
          const tw = ((r.headline_metrics || {}).trade_weighted || {}).combined || {};
          const rawSr = (tw.raw || {}).sharpe_annualized;
          const resSr = (tw.market_residual || {}).sharpe_annualized;
          return (
            '<tr>' +
            '<td class="mono">' + esc(r.run_id) + '</td>' +
            '<td class="mono">' + esc(r.strategy_id) + '</td>' +
            '<td class="mono muted">' + esc(r.run_mode) + '</td>' +
            '<td class="mono muted">' + esc(r.date_start) + '..' + esc(r.date_end) + '</td>' +
            '<td class="col-num ' + signClass(rawSr) + '">' + fmtNum(rawSr) + '</td>' +
            '<td class="col-num ' + signClass(resSr) + '">' + fmtNum(resSr) + '</td>' +
            '</tr>'
          );
        })
        .join('');
    } catch (_err) {
      elTbody.innerHTML = '<tr><td colspan="6" class="empty-cell">Unavailable.</td></tr>';
    }
  }

  loadRuns();
})();
