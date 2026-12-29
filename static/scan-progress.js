// Read only the local worker snapshot. Never refresh the planner or repeat a POST.
(() => {
  const panel = document.querySelector('#scan-update[data-url]');
  if (!panel || !window.fetch) return;
  const badge = document.getElementById('scan-badge');
  const label = document.querySelector('.scan-label');
  const counts = document.getElementById('scan-counts');
  const bar = counts.querySelector('progress');
  const form = document.querySelector('[data-start-scan]');
  let active = panel.dataset.active === 'yes', busy = false, timer;
  let requested = 0, attempts = 0;

  function display(status) {
    active = Boolean(status.active);
    badge.textContent = status.badge;
    badge.parentElement.classList.toggle('scan-indicator-pending', !status.complete);
    label.textContent = status.label;
    label.classList.toggle('scan-label-ready', Boolean(status.complete));
    counts.hidden = !status.total;
    bar.max = status.total || 1;
    bar.value = status.done || 0;
    counts.querySelector('span').textContent = status.summary || '';
    panel.querySelector('.scan-explanation').textContent = status.message;
    document.getElementById('scan-pace').textContent = status.pace || '';
    const reload = document.getElementById('scan-reload');
    reload.hidden = active && !status.routes_changed;
    reload.textContent = status.routes_changed ? 'Load updated routes ↗' : 'Reload latest scan ↗';
    if (form) form.querySelector('button').disabled = active || Boolean(status.blocked);
    if (status.done || status.complete) {
      document.getElementById('find-routes').disabled = false;
      document.getElementById('search-availability').textContent =
        'Search saved flights now. Reload to see newly scanned airports.';
      document.querySelector('.home-notice')?.setAttribute('hidden', '');
    } else if (form?.closest('.home-notice')) {
      document.getElementById('scan-needed-title').textContent = status.badge;
    }
  }

  function schedule(delay) {
    clearTimeout(timer);
    if (!document.hidden && active) timer = setTimeout(() => update(), delay);
  }

  async function update(start = false) {
    if (busy) return;
    busy = true;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 10000);
    try {
      const options = {cache: 'no-store', signal: controller.signal, headers: {Accept: 'application/json'}};
      if (start) {
        options.method = 'POST';
        options.body = new FormData(form);
        display({active: true, badge: 'Starting scan', label: 'Starting', message: 'Waiting for the scanner…'});
      }
      const response = await fetch(start ? form.action : panel.dataset.url, options);
      if (!response.ok || response.redirected) throw new Error();
      const status = await response.json();
      if (start) {
        requested = status.requested;
        attempts = 0;
      } else {
        // The process may still be starting. Ignore the previous scan's receipt.
        if (requested && !status?.active && !status?.blocked && !(status?.updated >= requested)) {
          if (++attempts < 8) return;
          throw new Error();
        }
        if (!status) throw new Error();
        requested = 0;
        display(status);
      }
    } catch {
      display({badge: 'Check scan', label: 'Check status', message: 'Could not confirm progress. Reload to check the latest scan.'});
    } finally {
      clearTimeout(timeout);
      busy = false;
      schedule(requested ? 2000 : 15000);
    }
  }

  form?.addEventListener('submit', event => {
    event.preventDefault();
    if (!active) update(true);
  });
  document.addEventListener('visibilitychange', () => schedule(0));
  schedule(5000);
})();
