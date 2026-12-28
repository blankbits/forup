document.querySelector('.data-table tbody')?.addEventListener('click', (ev) => {
  if (ev.target.closest('a')) return;
  const row = ev.target.closest('tr[data-href]');
  if (!row) return;
  if (ev.metaKey || ev.ctrlKey || ev.shiftKey) {
    window.open(row.dataset.href, '_blank', 'noopener,noreferrer');
  } else {
    window.location.href = row.dataset.href;
  }
});
