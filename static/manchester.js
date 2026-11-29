(() => {
  const panel = document.getElementById('ryanair-status');
  const initial = document.getElementById('ryanair-initial');
  let busy = false, navigating = false, stopped = false, timer;
  const signature = plan => JSON.stringify([plan.revision, plan.checked_at, plan.checked_count, plan.total_count, plan.pending_dates]);
  let lastPlan = initial ? JSON.parse(initial.textContent) : null;
  let lastSignature = lastPlan ? signature(lastPlan) : '';

  // Native forms remain usable without JavaScript. Delegation also covers cards
  // updated after a background check; do not auto-refresh during navigation.
  document.addEventListener('submit', event => {
    const form = event.target;
    if (!(form instanceof HTMLFormElement)) return;
    if (form.dataset.busy) { event.preventDefault(); return; }
    navigating = true;
    clearTimeout(timer);
    if (!form.matches('[data-fare-check]')) return;
    form.dataset.busy = 'true';
    const button = form.querySelector('button');
    button.disabled = true;
    button.textContent = 'Checking fares…';
    const status = document.createElement('p');
    status.setAttribute('role', 'status');
    status.textContent = 'Checking useful dates. Saved results stay available.';
    form.append(status);
  });
  window.addEventListener('pageshow', event => { if (event.persisted) location.reload(); });
  if (!panel || !initial || !window.fetch) return;

  const message = panel.querySelector('[data-auto-message]');
  const token = panel.querySelector('[name=csrf_token]').value;
  const endpoint = panel.dataset.endpoint;
  const when = value => new Intl.DateTimeFormat(undefined, {
    day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit'
  }).format(new Date(value));

  function renderPlan(plan) {
    lastPlan = plan;
    message.textContent = plan.message;
    const badge = panel.querySelector('[data-auto-badge]');
    badge.textContent = plan.enabled ? 'Automatic · free' : 'Automatic checks paused';
    badge.classList.toggle('success', plan.enabled);
    const toggle = panel.querySelector('[data-auto-toggle]');
    toggle.querySelector('[name=action]').value = plan.enabled ? 'free_pause' : 'free_resume';
    toggle.querySelector('button').textContent = plan.enabled ? 'Pause Ryanair checks' : 'Resume Ryanair checks';
    panel.querySelector('[data-free-check]').disabled = busy || !plan.due_dates.length;
    const timing = [];
    if (plan.checked_at) timing.push(`Last checked ${when(plan.checked_at)}.`);
    if (plan.enabled && plan.next_due && Date.parse(plan.next_due) > Date.now()) {
      timing.push(`Next eligible check ${when(plan.next_due)}.`);
    }
    panel.querySelector('[data-auto-timing]').textContent = timing.join(' ');
  }

  async function request(url, options = {}) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 70000);
    try {
      const response = await fetch(url, { credentials: 'same-origin', cache: 'no-store',
        signal: controller.signal, ...options });
      if (!response.ok || response.redirected) {
        if ([400, 401, 403].includes(response.status) || response.redirected) stopped = true;
        throw new Error('Request unavailable');
      }
      return response;
    } finally { clearTimeout(timeout); }
  }

  async function refreshResults() {
    const response = await request(location.href, { headers: { Accept: 'text/html' } });
    const next = new DOMParser().parseFromString(await response.text(), 'text/html');
    if (!next.getElementById('connections')) throw new Error('Results unavailable');
    // Preserve forms, keyboard focus and expanded evidence. No full-page reload.
    let complete = true;
    for (const id of ['connections', 'manchester-stats', 'missing-fares', 'free-source']) {
      const current = document.getElementById(id), replacement = next.getElementById(id);
      if (!current || !replacement) continue;
      if (current.contains(document.activeElement)) { complete = false; continue; }
      const details = [current, ...current.querySelectorAll('details')];
      const newDetails = [replacement, ...replacement.querySelectorAll('details')];
      details.forEach((item, index) => {
        if (item instanceof HTMLDetailsElement && newDetails[index] instanceof HTMLDetailsElement) {
          newDetails[index].open = item.open;
        }
      });
      current.replaceWith(replacement);
    }
    return complete;
  }

  function schedule(delay = 60000) {
    clearTimeout(timer);
    if (!stopped && !navigating && !document.hidden) timer = setTimeout(tick, delay);
  }

  async function tick() {
    if (busy || stopped || navigating || document.hidden) return;
    busy = true;
    panel.querySelector('[data-free-check]').disabled = true;
    let plan = lastPlan, changed = false, delay = 60000;
    try {
      const status = await request(endpoint, { headers: { Accept: 'application/json' } });
      ({ plan } = await status.json());
      renderPlan(plan);
      if (plan.enabled && plan.due_dates.length && !document.hidden && !navigating) {
        message.textContent = 'Checking Ryanair fares in the background. You can keep browsing.';
        const response = await request(endpoint, { method: 'POST',
          headers: { Accept: 'application/json' }, body: new URLSearchParams({ csrf_token: token }) });
        ({ plan, changed } = await response.json());
      }
      if (!navigating && (changed || signature(plan) !== lastSignature)) {
        if (await refreshResults()) lastSignature = signature(plan);
      }
      if (!navigating) renderPlan(plan);
      if (plan.enabled && plan.due_dates.length) delay = 1500;
    } catch (_) {
      message.textContent = stopped
        ? 'Refresh this page to reconnect automatic checks. Saved fares are still available.'
        : 'Could not update just now. We’ll retry automatically; saved fares are still available.';
    } finally {
      busy = false;
      if (plan) panel.querySelector('[data-free-check]').disabled = !plan.due_dates.length;
      // Catch up remaining dates in small batches; errors, quotas and concurrent
      // workers are controlled by the shared server-side cache and reservations.
      schedule(delay);
    }
  }

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) clearTimeout(timer);
    else schedule(350);
  });
  renderPlan(JSON.parse(initial.textContent));
  schedule(350);
})();
