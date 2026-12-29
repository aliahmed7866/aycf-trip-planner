(() => {
  const panel = document.getElementById('ryanair-status');
  const initial = document.getElementById('ryanair-initial');
  let busy = false, navigating = false, stopped = false, timer;
  const signature = plan => JSON.stringify([plan.revision, plan.enabled, plan.checked_at, plan.checked_count, plan.total_count, plan.pending_dates]);
  let lastPlan = initial ? JSON.parse(initial.textContent) : null;
  let lastSignature = lastPlan ? signature(lastPlan) : '';

  // Search the returned flights locally, including later departures at the same airport.
  let filterText = '';
  const expandedDays = new Set();
  function filterFares() {
    const list = document.getElementById('fare-results');
    const tools = list?.querySelector('.fare-tools');
    if (!tools) return;
    tools.hidden = false;
    const input = tools.querySelector('input');
    if (input.value !== filterText) input.value = filterText;
    const normalized = value => value.normalize('NFD').replace(/[\u0300-\u036f\s]/g, '').toLowerCase();
    const query = normalized(filterText);
    let total = 0;
    for (const day of list.querySelectorAll('.fare-day')) {
      const button = day.querySelector('[data-show-fares]');
      const expanded = expandedDays.has(day.dataset.date);
      let count = 0;
      for (const row of day.querySelectorAll('[data-flight]')) {
        const match = normalized(row.dataset.flight).includes(query);
        if (match) count++;
        row.hidden = !match || (!query && !expanded && count > 3);
      }
      day.hidden = Boolean(query && count === 0);
      total += count;
      if (button) {
        button.hidden = Boolean(query);
        button.textContent = expanded ? 'Show fewer' : `Show all ${count} flights`;
        button.setAttribute('aria-expanded', String(expanded));
      }
    }
    tools.querySelector('[data-filter-count]').textContent = !query ? '' :
      total ? `${total} matching flight${total === 1 ? '' : 's'}` : 'No matching flights in the returned fares.';
  }
  document.addEventListener('input', event => {
    if (event.target.id !== 'fare-filter') return;
    filterText = event.target.value;
    filterFares();
  });
  document.addEventListener('click', event => {
    const button = event.target.closest('[data-show-fares]');
    if (!button) return;
    const day = button.closest('.fare-day').dataset.date;
    if (expandedDays.has(day)) expandedDays.delete(day);
    else expandedDays.add(day);
    filterFares();
  });
  filterFares();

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
    status.textContent = 'Checking Manchester fares. Saved results stay available.';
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

  function reportStatus(text, hideAtTop = false) {
    message.textContent = text;
    const live = document.querySelector('[data-live-check]');
    if (live) {
      live.hidden = hideAtTop;
      live.textContent = text;
    }
  }

  function renderPlan(plan) {
    lastPlan = plan;
    reportStatus(plan.message, plan.state === 'ready');
    const badge = panel.querySelector('[data-auto-badge]');
    badge.textContent = plan.enabled ? 'Automatic · free' : 'Automatic checks paused';
    badge.classList.toggle('success', plan.enabled);
    const toggle = panel.querySelector('[data-auto-toggle]');
    toggle.querySelector('[name=action]').value = plan.enabled ? 'free_pause' : 'free_resume';
    toggle.querySelector('button').textContent = plan.enabled ? 'Pause free checks' : 'Resume free checks';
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
    for (const id of ['lookup-status', 'connections', 'manchester-stats', 'fare-results', 'missing-fares', 'fare-observations', 'free-source', 'google-source', 'serpapi-source']) {
      const current = document.getElementById(id), replacement = next.getElementById(id);
      if (!current || !replacement) continue;
      const active = document.activeElement;
      const keepFilter = id === 'fare-results' && active?.id === 'fare-filter';
      if (!keepFilter && current.contains(active)) { complete = false; continue; }
      const details = [current, ...current.querySelectorAll('details')];
      const newDetails = [replacement, ...replacement.querySelectorAll('details')];
      details.forEach((item, index) => {
        if (item instanceof HTMLDetailsElement && newDetails[index] instanceof HTMLDetailsElement) {
          newDetails[index].open = item.open;
        }
      });
      current.replaceWith(replacement);
      if (id === 'fare-results') {
        filterFares();
        if (keepFilter) {
          const field = document.getElementById('fare-filter');
          field?.focus({preventScroll:true});
          field?.setSelectionRange(active.selectionStart, active.selectionEnd);
        }
      }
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
      const step = plan.due_dates.length ? 'next' : plan.fallback_dates.length ? 'fallback' : '';
      if (plan.enabled && step && !document.hidden && !navigating) {
        reportStatus(step === 'fallback' ? 'Checking Google Flights for missing connections…' :
          'Checking Ryanair fares in the background. You can keep browsing.');
        const response = await request(endpoint, { method: 'POST',
          headers: { Accept: 'application/json' }, body: new URLSearchParams({ csrf_token: token, step }) });
        ({ plan, changed } = await response.json());
      }
      if (!navigating && (changed || signature(plan) !== lastSignature)) {
        if (await refreshResults()) lastSignature = signature(plan);
      }
      if (!navigating) renderPlan(plan);
      if (plan.enabled && (plan.due_dates.length || plan.fallback_dates.length)) delay = changed ? 250 : 3000;
      else if (plan.running.length) delay = 5000;
    } catch (_) {
      reportStatus(stopped
        ? 'Refresh this page to reconnect automatic checks. Saved fares are still available.'
        : 'Could not update just now. We’ll retry automatically; saved fares are still available.');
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

// Parsing stays on the phone. Only confirmed form fields are sent to AYCF.
(() => {
  const box = document.getElementById('fare-paste-box');
  if (!box) return;
  box.hidden = false;
  const field = name => document.getElementById('fare-' + name);
  const help = field('help');
  const boardCodes = JSON.parse(box.dataset.boardCodes);
  const airlines = Array.from(field('airline').options, option => ({
    name: option.value, codes: option.dataset.codes.split(' ')
  }));
  const prefix = new RegExp('\\b(' + [...Object.keys(boardCodes), ...airlines.flatMap(item => item.codes)].join('|') +
    ')\\s*([0-9]{1,4})\\b', 'gi');
  let day = '';
  document.addEventListener('click', event => {
    const link = event.target.closest('[data-enter-hub]');
    if (!link) return;
    const manual = document.getElementById('manual-fare');
    if (!manual) return;
    const form = manual.querySelector('form');
    if (field('number').value || field('price').value || field('text').value) {
      if (!window.confirm('Replace the current fare details with this airport and date?')) {
        event.preventDefault();
        return;
      }
    }
    form.reset();
    day = link.dataset.day;
    field('hub').value = link.dataset.enterHub;
    manual.open = true;
    help.textContent = 'MAN → ' + field('hub').value + ' · ' + day + '. Paste one result or fill in the times below.';
    field('text').focus({preventScroll:true});
  });

  function clock(match) {
    let hour = Number(match[1]);
    if (match[3]) {
      if (hour < 1 || hour > 12) return '';
      hour = hour % 12 + (match[3].toLowerCase() === 'pm' ? 12 : 0);
    }
    return String(hour).padStart(2, '0') + ':' + match[2];
  }

  field('read').addEventListener('click', () => {
    const text = field('text').value.replace(/\s+/g, ' ').trim();
    const hub = field('hub').value;
    const travelDay = day || field('departure').value.slice(0, 10);
    const route = text.match(/\b([A-Z]{3})\s*(?:→|->|–|—|-|to)\s*([A-Z]{3})\b/i);
    const times = [...text.matchAll(/\b([01]?\d|2[0-3]):([0-5]\d)\s*(am|pm)?\b/gi)];
    const prices = [...text.matchAll(/(?:£|GBP)\s*(\d+(?:\.\d{1,2})?)(?![\d.,])/gi)];
    const numbers = [...text.matchAll(prefix)];
    const fail = message => { help.textContent = message; };
    if (!travelDay) return fail('Choose Add a fare on the airport card to set your Manchester departure date.');
    const dates = text.match(/\b\d{4}-\d{2}-\d{2}\b/g) || [];
    if (dates.length && dates[0] !== travelDay) return fail('The pasted departure date does not match ' + travelDay + '.');
    if (route && (route[1].toUpperCase() !== 'MAN' || route[2].toUpperCase() !== hub)) {
      return fail('The pasted airports do not match MAN → ' + hub + '.');
    }
    if (/\b[1-9]\d*\s*stops?\b|layover|self.transfer|round.trip|\+\s*[2-9]\b/i.test(text)) {
      return fail('Use a single direct one-way flight.');
    }
    if (times.length !== 2 || !times.every(clock) || Boolean(times[0][3]) !== Boolean(times[1][3]) || prices.length !== 1 || numbers.length > 1) {
      return fail('Paste just one flight with two times and one £ price, or enter the details below.');
    }
    const amount = Number(prices[0][1]);
    if (amount <= 0 || amount > 10000) return fail('Check the GBP price.');
    if (amount > Number(field('price').max)) return fail('This fare is outside the under-£40 budget. Choose All prices to include it.');
    const number = numbers[0];
    const compact = value => value.toLowerCase().replace(/\s+/g, '');
    const named = airlines.filter(item => compact(text).includes(compact(item.name)));
    const rawCode = number?.[1].toUpperCase();
    const code = boardCodes[rawCode] || rawCode;
    const byNumber = number && airlines.find(item => item.codes.includes(code));
    if (named.length > 1 || (named.length && byNumber && named[0] !== byNumber)) {
      return fail('Check the airline and flight number.');
    }
    const airline = (byNumber || named[0])?.name;
    if (!airline) return fail('Check the airline and fill in the details below.');
    const arrival = new Date(travelDay + 'T12:00:00Z');
    if (/\+\s*1\b|next day/i.test(text)) arrival.setUTCDate(arrival.getUTCDate() + 1);
    field('departure').value = travelDay + 'T' + clock(times[0]);
    field('arrival').value = arrival.toISOString().slice(0,10) + 'T' + clock(times[1]);
    field('airline').value = airline;
    field('number').value = number ? code + number[2] : '';
    field('price').value = amount.toFixed(2);
    box.closest('form').querySelector('[name="checked_now"]').checked = false;
    help.textContent = (number ? '' : 'Enter the flight number. ') +
      'Check MAN → ' + hub + ', the local dates, times and price below before saving.';
  });
})();
