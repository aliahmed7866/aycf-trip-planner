(() => {
  const form = document.getElementById('exclusion-form');
  if (!form) return;
  const norm = value => value.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
  const terms = value => norm(value).trim().split(/\s+/).filter(Boolean);
  const matches = (row, query) => query.every(term => norm(row.dataset.search).includes(term));
  const placeSearch = document.getElementById('exclusion-search');
  const routeSearch = document.getElementById('route-exclusion-search');
  const onlyExcluded = document.getElementById('show-excluded-only');
  const preview = document.getElementById('exclusion-preview');
  const status = document.getElementById('exclusion-dirty');
  const saveError = document.getElementById('exclusion-save-error');
  const bar = document.getElementById('scan-changes');
  const save = document.getElementById('save-exclusions');
  const summary = document.getElementById('scan-changes-summary');
  const review = document.getElementById('scan-changes-review');
  const conflicts = document.getElementById('exclusion-conflicts');
  const settings = [...form.querySelectorAll('input[name]:not([type=hidden]), select[name]')];
  const initial = settings.map(input => input.type === 'checkbox' ? input.defaultChecked :
    input.tagName === 'SELECT' ? [...input.options].find(option => option.defaultSelected)?.value ?? input.value : input.defaultValue);
  const savedImpact = preview.cloneNode(true);
  const savedConflicts = conflicts.textContent;
  const connections = document.getElementById('connection-preview');
  const savedConnections = connections.textContent;
  function fitBar() {
    document.documentElement.style.setProperty('--action-bar-height', bar.offsetHeight + 'px');
  }
  if ('ResizeObserver' in window) new ResizeObserver(fitBar).observe(bar);
  const groups = [...form.querySelectorAll('[data-country-group]')];
  const airportRows = [...form.querySelectorAll('[data-airport-row]')];
  const routeRows = [...form.querySelectorAll('[data-route-row]')];
  let timer, generation = 0, controller, dirty = false, saving = false;
  let excludedAirports = new Set(), excludedCountries = new Set();

  function inheritedReason(key, country) {
    if (excludedCountries.has(norm(country))) return 'Excluded by country';
    if (excludedAirports.has(key)) return 'Excluded by airport or city';
    return '';
  }
  const quantity = (count, name) => count + ' ' + name + (count === 1 ? '' : 's');
  function updateLabels() {
    const checked = name => form.querySelectorAll('input[name="' + name + '"]:checked').length;
    const limited = form.elements.destination_mode.value === 'only';
    const destinations = checked('scope_destinations');
    const hubs = checked('connection_hubs');
    document.getElementById('coverage-summary').textContent =
      (limited ? destinations + ' selected' : 'All destinations') + ' · ' + quantity(hubs, 'hub');
    document.getElementById('coverage-help').textContent = limited
      ? 'Only the destinations selected below are included. Exclusions still apply.'
      : 'Selected destinations get priority. Exclusions still apply.';
    const budget = form.elements.connection_budget.value;
    document.getElementById('extra-summary').textContent = Number(budget) === 0 ? 'Off' :
      checked('connection_airports') + ' selected · ' + budget + ' checks max';
    const total = checked('excluded_countries') + checked('excluded_airports') + checked('excluded_routes');
    document.getElementById('clear-exclusions').hidden = !total;
    document.getElementById('exclusion-tally').textContent = total ? total + ' selected.' : '';
  }
  function syncInherited() {
    updateLabels();
    excludedCountries = new Set([...form.querySelectorAll('[name="excluded_countries"]:checked')].map(input => norm(input.value)));
    excludedAirports = new Set();
    airportRows.forEach(row => {
      if (row.querySelector('input').checked) {
        excludedAirports.add(row.dataset.key);
        (row.dataset.members || '').split(',').filter(Boolean).forEach(key => excludedAirports.add(key));
      }
    });
    form.querySelectorAll('[data-connection-row]').forEach(row => {
      const reason = inheritedReason(row.dataset.key, row.dataset.country);
      row.querySelector('[data-connection-note]').textContent = reason ? `${reason}; connection disabled until the exclusion is removed.` : '';
    });
    groups.forEach(group => {
      const rows = [...group.querySelectorAll('[data-airport-row]')];
      rows.forEach(row => {
        const countryBlocked = excludedCountries.has(norm(group.dataset.country));
        const cityBlocked = excludedAirports.has(row.dataset.key) && !row.querySelector('input').checked;
        row.dataset.inherited = String(countryBlocked || cityBlocked);
        row.querySelector('[data-inherited-note]').textContent = countryBlocked ? 'Excluded by country — clear the country choice to restore.' : cityBlocked ? 'Excluded by city — clear the city choice to restore.' : '';
      });
      const count = rows.filter(row => row.querySelector('input').checked || row.dataset.inherited === 'true').length;
      group.querySelector('[data-country-count]').textContent = `(${rows.length})${excludedCountries.has(norm(group.dataset.country)) ? ' · Country excluded' : count ? ` · ${count} excluded` : ''}`;
    });
    routeRows.forEach(row => {
      const reason = inheritedReason(row.dataset.origin, row.dataset.originCountry) || inheritedReason(row.dataset.destination, row.dataset.destinationCountry);
      row.dataset.inherited = String(Boolean(reason));
      row.querySelector('[data-inherited-note]').textContent = reason ? `${reason}; this route choice is retained separately.` : '';
    });
  }
  const places = document.getElementById('places-list');
  const routes = document.getElementById('routes-list');
  let beforeFilter;
  function filter() {
    const placeTerms = terms(placeSearch.value);
    const filtering = placeTerms.length > 0 || onlyExcluded.checked;
    if (filtering && !beforeFilter) {
      beforeFilter = {open: places.open, expanded: new Set(groups.filter(group => group.open))};
    } else if (!filtering && beforeFilter) {
      places.open = beforeFilter.open;
      groups.forEach(group => group.open = beforeFilter.expanded.has(group));
      beforeFilter = null;
    }
    if (filtering) places.open = true;
    let visible = 0;
    groups.forEach(group => {
      let count = 0;
      group.querySelectorAll('[data-airport-row]').forEach(row => {
        row.hidden = !matches(row, placeTerms) || (onlyExcluded.checked && !row.querySelector('input').checked && row.dataset.inherited !== 'true');
        if (!row.hidden) count++;
      });
      const countryMatch = placeTerms.every(term => norm(group.dataset.country).includes(term));
      group.hidden = !count && !(countryMatch && (!onlyExcluded.checked || excludedCountries.has(norm(group.dataset.country))));
      if (!group.hidden) { visible++; if (placeTerms.length || onlyExcluded.checked) group.open = true; }
    });
    document.getElementById('place-count').textContent = '(' + visible + ')';
    document.getElementById('exclusion-no-results').hidden = visible > 0;
    const routeTerms = terms(routeSearch.value);
    let visibleRoutes = 0;
    routeRows.forEach(row => {
      row.hidden = !matches(row, routeTerms) || (onlyExcluded.checked && !row.querySelector('input').checked && row.dataset.inherited !== 'true');
      if (!row.hidden) visibleRoutes++;
    });
    document.getElementById('route-exclusion-no-results').hidden = visibleRoutes > 0;
  }
  function changed() {
    const count = settings.reduce((total, input, i) =>
      total + ((input.type === 'checkbox' ? input.checked : input.value) !== initial[i] ? 1 : 0), 0);
    // Use the same submit control in both layouts, including without scripts.
    if (dirty !== (count > 0)) {
      dirty = count > 0;
      bar.hidden = !dirty;
      save.textContent = dirty ? 'Save' : 'Save scan settings';
      if (dirty) bar.append(save);
      else status.before(save);
    }
    const changes = count + (count === 1 ? ' change' : ' changes');
    status.textContent = dirty ? 'Unsaved changes.' : 'Showing saved settings.';
    saveError.textContent = '';
    syncInherited(); filter();
    const current = ++generation;
    clearTimeout(timer);
    if (controller) controller.abort();
    if (!dirty) {
      preview.replaceChildren(...savedImpact.cloneNode(true).childNodes);
      conflicts.textContent = savedConflicts;
      connections.textContent = savedConnections;
      fitBar();
      return;
    }
    summary.textContent = changes + ' · Estimating…';
    review.textContent = 'Review impact';
    conflicts.textContent = '';
    fitBar();
    preview.textContent = 'Updating estimate…';
    timer = setTimeout(async () => {
      controller = new AbortController();
      try {
        const response = await fetch(form.dataset.previewUrl, {method: 'POST', body: new FormData(form), headers: {'Accept': 'application/json'}, signal: controller.signal});
        if (!response.ok) throw new Error('Preview unavailable');
        const data = await response.json();
        if (current !== generation) return;
        const title = document.createElement('strong');
        title.textContent = `${quantity(data.route_count, 'route')} · ${quantity(data.request_units, 'airport/date request')} · ~${data.estimated_minutes} min`;
        const detail = document.createElement('div');
        detail.className = 'small muted';
        const avoided = data.saved_requests ? quantity(data.saved_requests, 'request') + ' avoided · ' : '';
        const windowText = data.window.estimated
          ? data.window.label.replace(/^./, letter => letter.toUpperCase())
          : quantity(data.window.days, 'day') + ' · ' + data.window.label;
        detail.textContent = avoided + windowText + '. Includes scheduled pauses. Retries, cooldowns and sign-in can add time.';
        if (connections && data.connection_coverage) {
          const deferred = data.connection_coverage.deferred_bundles;
          connections.textContent = 'Extra coverage · ' + quantity(data.connection_coverage.extra_checks, 'check') +
            (deferred ? ' · ' + deferred + ' deferred by the budget' : '');
        }
        preview.replaceChildren(title, detail);
        const messages = [];
        if (!data.route_count) messages.push('No routes remain. Review your airports and exclusions.');
        if (data.blocked_preferences.length) messages.push(`Paused destinations · ${data.blocked_preferences.join(', ')}.`);
        if (data.blocked_watches) messages.push(`${data.blocked_watches} ${data.blocked_watches === 1 ? 'watch' : 'watches'} paused.`);
        conflicts.textContent = messages.join(' ');
        summary.textContent = changes + ' · ' + data.request_units + ' requests';
        const countPaused = data.blocked_preferences.length + data.blocked_watches;
        review.textContent = !data.route_count ? 'Review · No routes left' :
          countPaused ? 'Review · ' + countPaused + (countPaused === 1 ? ' conflict' : ' conflicts') : 'Review impact';
      } catch (error) {
        if (current === generation && error.name !== 'AbortError') {
          summary.textContent = changes + ' · Estimate unavailable';
          preview.textContent = 'Could not update the estimate. Your choices are still here. Try saving or reload.';
        }
      }
    }, 250);
  }
  placeSearch.addEventListener('input', filter);
  routeSearch.addEventListener('input', filter);
  onlyExcluded.addEventListener('change', () => {
    filter();
    if (onlyExcluded.checked && form.querySelector('[name="excluded_routes"]:checked')) routes.open = true;
  });
  form.addEventListener('change', event => {
    // The number field already changed on input. Its blur must not move Save.
    if (event.target.name === 'connection_budget') return;
    if (event.target.name.startsWith('excluded_') || event.target.name.startsWith('connection_') || event.target.name.startsWith('scope_') || event.target.name === 'destination_mode') changed();
  });
  form.addEventListener('invalid', event => {
    for (let section = event.target.closest('details'); section; section = section.parentElement.closest('details')) section.open = true;
  }, true);
  form.addEventListener('input', event => {
    if (event.target.name === 'connection_budget') changed();
  });
  document.getElementById('clear-exclusions').addEventListener('click', () => {
    onlyExcluded.checked = false;
    form.querySelectorAll('input[name^="excluded_"]').forEach(input => { input.checked = false; });
    changed();
  });
  window.addEventListener('beforeunload', event => {
    if (dirty && !saving) { event.preventDefault(); event.returnValue = ''; }
  });
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (saving) return;
    const body = new FormData(form);
    saving = true; clearTimeout(timer); generation++;
    if (controller) controller.abort();
    const controls = [...form.querySelectorAll('input, select, button')];
    controls.forEach(control => { control.disabled = true; });
    summary.textContent = 'Saving…';
    status.textContent = 'Saving…'; saveError.textContent = '';
    try {
      const response = await fetch(form.action, {method: 'POST', body, headers: {'Accept': 'application/json'}});
      const data = await response.json().catch(() => ({}));
      if (!response.ok || !data.ok) throw new Error(data.error || 'Could not save. Reload if your form has expired.');
      dirty = false;
      window.location.assign(data.url);
    } catch (error) {
      saving = false; controls.forEach(control => { control.disabled = false; });
      status.textContent = 'Not saved — your choices are retained on this page.';
      saveError.textContent = error.message;
      summary.textContent = 'Not saved';
      review.textContent = 'Review the error';
    }
  });
  syncInherited(); filter();
})();
