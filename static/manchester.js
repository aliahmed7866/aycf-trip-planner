(() => {
  const panel = document.getElementById('ryanair-status');
  const initial = document.getElementById('ryanair-initial');
  let busy = false, lookingUp = false, navigating = false, stopped = false, timer;
  const signature = plan => JSON.stringify([plan.revision, plan.enabled, plan.checked_at, plan.checked_count, plan.total_count, plan.pending_dates]);
  let lastPlan = initial ? JSON.parse(initial.textContent) : null;
  let lastSignature = lastPlan ? signature(lastPlan) : '';

  // Search the returned flights locally, including later departures at the same airport.
  const normalized = value => value.normalize('NFD').replace(/[\u0300-\u036f\s]/g, '').toLowerCase();
  const flightText = new WeakMap();
  let filterText = '';
  const expandedDays = new Set();
  function filterFares() {
    const list = document.getElementById('fare-results');
    const tools = list?.querySelector('.fare-tools');
    if (!tools) return;
    tools.hidden = false;
    const input = tools.querySelector('input');
    if (input.value !== filterText) input.value = filterText;
    const query = normalized(filterText);
    let total = 0;
    for (const day of list.querySelectorAll('.fare-day')) {
      const button = day.querySelector('[data-show-fares]');
      const expanded = expandedDays.has(day.dataset.date);
      let count = 0;
      for (const row of day.querySelectorAll('[data-flight]')) {
        if (query && !flightText.has(row)) flightText.set(row, normalized(row.dataset.flight));
        const match = !query || flightText.get(row).includes(query);
        if (match) count++;
        const hide = !match || (!query && !expanded && count > 3);
        if (row.hidden !== hide) row.hidden = hide;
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
    if (form.elements.namedItem('action')?.value === 'lookup' && window.fetch && window.AbortController) {
      event.preventDefault();
      if (!lookingUp && !navigating) lookup(form);
      return;
    }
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

  // Show the first saved price for each requested day while the single
  // user-initiated check runs. Never trigger a lookup on load, retry or back.
  async function lookup(form) {
    lookingUp = true;
    clearTimeout(timer);
    const data = new URLSearchParams(new FormData(form));
    data.set('inline', '1');
    const progress = document.getElementById('lookup-progress');
    const status = progress.querySelector('[role=status]');
    const prices = progress.querySelector('[data-saved-prices]');
    const query = data.get('hub').trim().toUpperCase();
    const airport = Array.from(document.getElementById('cash-airports').options)
      .find(item => item.value === query || item.label.toUpperCase() === query);
    const buttons = Array.from(document.querySelectorAll('form [name=action][value=lookup]'),
      input => input.form.querySelector('button'));
    for (const button of buttons) button.disabled = true;
    prices.replaceChildren();
    progress.hidden = false;
    status.textContent = airport ? `Checking MAN → ${airport.value}…` : 'Checking airport…';
    if (airport) {
      for (const day of document.querySelectorAll('#fare-results .fare-day')) {
        if (data.get('date') !== 'all' && data.get('date') !== day.dataset.date) continue;
        const row = day.querySelector(`[data-hub="${airport.value}"]`);
        if (!row) continue;
        const label = document.createElement('p');
        label.className = 'fare-caption';
        label.textContent = 'Saved · ' + day.dataset.date;
        const quote = row.cloneNode(true);
        quote.hidden = false;
        prices.append(label, quote);
      }
    }
    if (!form.closest('#cash-lookup')) progress.scrollIntoView({block:'start', behavior:'instant'});
    try {
      const response = await request(location.href, {method: 'POST', body: data,
        headers: {Accept: 'application/json'}}, true);
      const result = await response.json();
      if (navigating) return;
      if (!response.ok || !result.url) {
        status.textContent = result.message || 'Check the airport and date, then try again.';
        return;
      }
      const next = new URL(result.url, location.href);
      if (next.origin !== location.origin || next.pathname !== location.pathname) throw new Error();
      navigating = true;
      if (location.search === next.search) {
        history.replaceState(null, '', next);
        location.reload();
      } else location.assign(next);
    } catch (_) {
      status.textContent = 'Could not finish checking. Saved fares are available below. Refresh the page to check for updates.';
    } finally {
      if (!navigating) {
        lookingUp = false;
        for (const button of buttons) button.disabled = false;
        schedule();
      }
    }
  }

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
    reportStatus(plan.message, ['ready', 'paused', 'waiting'].includes(plan.state));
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

  async function request(url, options = {}, allowValidation = false) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 70000);
    try {
      const response = await fetch(url, { credentials: 'same-origin', cache: 'no-store',
        signal: controller.signal, ...options });
      if (allowValidation && response.status === 400 && !response.redirected) return response;
      if (!response.ok || response.redirected) {
        if ([400, 401, 403].includes(response.status) || response.redirected) stopped = true;
        throw new Error('Request unavailable');
      }
      return response;
    } finally { clearTimeout(timeout); }
  }

  async function refreshResults() {
    const response = await request(location.href, { headers: { Accept: 'text/html' } });
    const html = await response.text();
    if (navigating || lookingUp) return false;
    const next = new DOMParser().parseFromString(html, 'text/html');
    if (!next.getElementById('connections')) throw new Error('Results unavailable');
    // Preserve forms, keyboard focus and expanded evidence. No full-page reload.
    let complete = true;
    for (const id of ['lookup-status', 'connections', 'manchester-stats', 'fare-results', 'missing-fares', 'fare-observations', 'free-source', 'google-source', 'serpapi-source']) {
      const current = document.getElementById(id), replacement = next.getElementById(id);
      if (!current || !replacement) continue;
      const active = document.activeElement;
      const keepFilter = id === 'fare-results' && active?.id === 'fare-filter';
      const focusedTrip = id === 'connections' && active?.matches('.manchester-steps > summary')
        ? active.parentElement.dataset.journey : null;
      if (!focusedTrip && !keepFilter && current.contains(active)) { complete = false; continue; }
      let nextSummary;
      const details = [current, ...current.querySelectorAll('details')];
      // A cheaper quote can move a journey down the page. Keep its evidence
      // open on the same flights, never on whichever card takes its place.
      const key = (item, index) => item.dataset.journey || item.closest('.manchester-hub')?.id ||
        (item.classList.contains('more-connections') ? 'more' : index);
      const open = new Set();
      details.forEach((item, index) => {
        if (item instanceof HTMLDetailsElement && item.open) open.add(key(item, index));
      });
      [replacement, ...replacement.querySelectorAll('details')].forEach((item, index) => {
        if (!(item instanceof HTMLDetailsElement)) return;
        item.open = open.has(key(item, index));
        if (!item.dataset.journey) return;
        const focused = item.dataset.journey === focusedTrip;
        if (focused) nextSummary = item.querySelector('summary');
        if (item.open || focused) {
          const more = item.closest('.more-connections');
          if (more) more.open = true;
        }
      });
      // Keep the disclosure in place when new fares sort above the reader.
      const oldTop = nextSummary && active.getBoundingClientRect().top;
      current.replaceWith(replacement);
      if (nextSummary) {
        nextSummary.focus({preventScroll:true});
        if (oldTop >= 0 && oldTop < innerHeight) {
          window.scrollBy({top:nextSummary.getBoundingClientRect().top - oldTop, behavior:'instant'});
        }
      }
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

  function schedule(delay = 60000, current = null) {
    clearTimeout(timer);
    if (!stopped && !navigating && !lookingUp && !document.hidden) timer = setTimeout(() => tick(current), delay);
  }

  async function tick(current) {
    if (busy || stopped || navigating || lookingUp || document.hidden) return;
    busy = true;
    panel.querySelector('[data-free-check]').disabled = true;
    let plan = current || lastPlan, changed = false, delay = 60000, following = null;
    try {
      if (!current) {
        const status = await request(endpoint, { headers: { Accept: 'application/json' } });
        ({ plan } = await status.json());
        renderPlan(plan);
      }
      const step = plan.due_dates.length ? 'next' : plan.fallback_dates.length ? 'fallback' : '';
      if (plan.enabled && step && !document.hidden && !navigating && !lookingUp) {
        reportStatus(step === 'fallback' ? 'Checking Google Flights for missing connections…' :
          'Checking Ryanair fares in the background. You can keep browsing.');
        const response = await request(endpoint, { method: 'POST',
          headers: { Accept: 'application/json' }, body: new URLSearchParams({ csrf_token: token, step }) });
        ({ plan, changed } = await response.json());
      }
      if (!navigating && !lookingUp && (changed || signature(plan) !== lastSignature)) {
        if (await refreshResults()) lastSignature = signature(plan);
      }
      if (!navigating) renderPlan(plan);
      if (plan.enabled && (plan.due_dates.length || plan.fallback_dates.length)) {
        delay = changed ? 250 : 3000;
        if (changed) following = plan;
      }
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
      schedule(delay, following);
    }
  }

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) clearTimeout(timer);
    else schedule(350);
  });
  // The page and each POST already return a plan. The server revalidates
  // eligibility on every POST. Only poll when we need a new snapshot.
  renderPlan(lastPlan);
  if (lastPlan.enabled && (lastPlan.due_dates.length || lastPlan.fallback_dates.length)) schedule(350, lastPlan);
  else schedule(lastPlan.running.length ? 5000 : 60000);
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
