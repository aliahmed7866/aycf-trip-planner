(() => {
  const form = document.getElementById('scan-form');
  if (!form) return;
  const input = form.querySelector('#destination-search');
  const chips = form.querySelector('#destination-selected');
  const anywhere = form.querySelector('#anywhere-btn');
  const returnTrip = form.querySelector('#return_trip');
  const returnDate = form.querySelector('#return-start');
  const startDate = form.querySelector('#start-date');
  const legacy = form.querySelector('#legacy-destination');
  const message = form.querySelector('#destination-mode-text');
  const originPicker = form.querySelector('#origin-picker');
  const originChoices = Array.from(form.querySelectorAll('.origin-choice'));
  const swap = form.querySelector('#swap-route');
  const originNames = new Set(originChoices.map(choice => choice.value));
  const groups = JSON.parse(input.list.dataset.groups || '{}');
  const fold = text => text.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/ł/g, 'l');
  const cities = new Map();
  const foldedCities = new Map();
  for (const option of input.list.options) {
    cities.set(option.value.toLowerCase(), option.value);
    if (option.dataset.code) cities.set(option.dataset.code.toLowerCase(), option.value);
    const key = fold(option.value);
    foldedCities.set(key, foldedCities.has(key) ? null : option.value);
  }
  const hint = form.querySelector('#suggest-airport');
  const today = startDate.min;
  const dateGuide = form.querySelector('#date-guide');
  const windowDays = form.querySelector('#search-days');
  const day = 86400000;
  const dayValue = value => Date.parse(value + 'T12:00:00Z');
  const dateValue = value => new Date(value).toISOString().slice(0, 10);
  const decision = form.querySelector('#one-way-choice');
  const context = form.querySelector('#return-context');
  const after = context.querySelector('input');
  const contextMessage = context.querySelector('span');
  const selected = new Set();
  const typedCity = () => cities.get(input.value.trim().toLowerCase()) || foldedCities.get(fold(input.value.trim()));
  function datesInScan() {
    if (!dateGuide) return;
    const last = dateGuide.dataset.last;
    const warnings = [];
    const check = (date, name) => {
      const days = Math.max(0, Math.round((dayValue(last) - dayValue(date)) / day) + 1);
      if (days < +windowDays.value) {
        warnings.push(days ? name + ' · ' + days + ' of ' + windowDays.value + ' days covered.'
          : name + ' outside this scan.');
      }
    };
    check(startDate.value, 'Outbound');
    if (returnTrip.checked) check(returnDate.value, 'Return');
    dateGuide.hidden = !warnings.length;
    if (!warnings.length) return;
    const latest = new Date(dayValue(last)).toLocaleDateString('en-GB', {day:'numeric', month:'short', timeZone:'UTC'});
    dateGuide.querySelector('span').textContent = warnings.join(' ') + ' Flights through ' + latest + '.';
    dateGuide.querySelector('button').hidden = last < startDate.min;
  }
  dateGuide?.querySelector('button').addEventListener('click', () => {
    const last = dateGuide.dataset.last;
    if (last < startDate.min) return;
    if (startDate.value > last) startDate.value = last;
    if (returnTrip.checked && returnDate.value > last) returnDate.value = last;
    const latest = returnTrip.checked ? returnDate.value : startDate.value;
    const room = Math.round((dayValue(last) - dayValue(latest)) / day) + 1;
    if (room >= 1 && room < +windowDays.value) windowDays.value = String(room);
    sync();
    startDate.focus();
  });
  let hasDestination = false;
  let swappedFrom = null;
  const selectedOrigins = () => originChoices.filter(choice => choice.checked).map(choice => choice.value);
  function destinations() {
    const ends = new Set(selected);
    const typed = typedCity();
    if (typed) ends.add(typed);
    return ends;
  }
  function updateSwap(starts, ends) {
    // An empty side means Anywhere. Unfinished text must never be discarded.
    if (input.value.trim() && !typedCity()) {
      swap.disabled = true;
      return;
    }
    starts ??= selectedOrigins();
    ends ??= destinations();
    swap.disabled = (starts.length === ends.size && starts.every(name => ends.has(name))) ||
      (returnTrip.checked && (!starts.length || !ends.size));
  }

  const discover = form.querySelector('#discover-return');
  function updateDiscovery() {
    if (!discover) return;
    const starts = originChoices.filter(choice => choice.checked);
    discover.hidden = !starts.length || hasDestination || returnTrip.checked ||
      Boolean(input.value.trim()) || !context.hidden ||
      starts.some(choice => !choice.dataset.country.startsWith('United Kingdom'));
  }

  function sync() {
    const origins = selectedOrigins();
    const ends = destinations();
    const from = origins.length > 0;
    hasDestination = ends.size > 0;
    updateSwap(origins, ends);
    updateDiscovery();
    legacy.value = selected.values().next().value || '';
    // An intermediate keystroke or removed chip must not change the trip type.
    returnTrip.disabled = !returnTrip.checked && (!from || !hasDestination);
    if (!returnTrip.checked) decision.hidden = true;
    returnDate.disabled = !returnTrip.checked;
    form.querySelector('#return-date-wrap').hidden = !returnTrip.checked;
    form.querySelector('#return-help').textContent = returnTrip.disabled
      ? 'Choose a starting airport and a destination to add a return.'
      : 'Choose an outbound in results to match a return.';
    returnDate.min = startDate.value || startDate.min;
    if (returnDate.value && returnDate.value < returnDate.min) returnDate.value = returnDate.min;
    datesInScan();
    form.querySelector('#origin-summary').textContent = origins.length
      ? (origins.length > 2 ? `${origins.slice(0, 2).join(', ')} +${origins.length - 2}` : origins.join(', '))
      : 'Any scanned airport';
    const stops = form.querySelector('#max-stops');
    // Preserve the previous transfer preference if connections are enabled again.
    form.querySelectorAll('[data-if-connecting]').forEach(item => item.hidden = stops.value === '0');
    form.querySelector('#options-summary').textContent = `${stops.selectedOptions[0].textContent} · ${returnTrip.checked ? 'with return search' : 'one way'}`;
    anywhere.setAttribute('aria-pressed', String(!hasDestination));
    message.textContent = returnTrip.checked && (!from || !hasDestination)
      ? 'A return needs both a starting airport and a destination. Choose both or switch to one way.'
      : hasDestination
      ? (from ? 'Add another destination to compare.' : 'Searching from any scanned origin.')
      : (from ? 'Leave blank to explore anywhere.' : 'Choose a start, destination or both.');
  }

  function addCity(name) {
    if (!selected.has(name)) {
      selected.add(name);
      const chip = document.createElement('button');
      chip.type = 'button';
      chip.className = 'btn btn-sm btn-outline-light';
      chip.textContent = name + ' ×';
      chip.setAttribute('aria-label', 'Remove ' + name);
      const value = document.createElement('input');
      value.type = 'hidden';
      value.name = 'destinations';
      value.value = name;
      chip.addEventListener('click', () => {
        selected.delete(name);
        chip.remove();
        value.remove();
        input.setCustomValidity('');
        input.focus();
        sync();
      });
      chips.append(chip, value);
    }
  }

  function nearName(query, name) {
    // Offer one explicit correction. Never guess an airport code.
    if (query.length < 4 || Math.abs(query.length - name.length) > 1) return false;
    if (query.length > name.length) [query, name] = [name, query];
    let i = 0;
    while (i < query.length && query[i] === name[i]) i++;
    if (query.length !== name.length) return query.slice(i) === name.slice(i + 1);
    return query.slice(i + 1) === name.slice(i + 1) ||
      (query[i] === name[i + 1] && query[i + 1] === name[i] && query.slice(i + 2) === name.slice(i + 2));
  }
  hint.addEventListener('click', () => {
    input.value = hint.dataset.name;
    hint.hidden = true;
    input.setCustomValidity('');
    sync();
    input.focus();
  });
  function addTyped() {
    const name = typedCity();
    if (!name) {
      const query = fold(input.value.trim());
      const matches = [...foldedCities].filter(([key, city]) => city && nearName(query, key));
      hint.hidden = matches.length !== 1;
      if (!hint.hidden) {
        hint.dataset.name = matches[0][1];
        hint.textContent = 'Use ' + hint.dataset.name + ' instead';
      }
      message.textContent = hint.hidden ? 'Choose a listed city, airport or code.' : 'Did you mean ' + hint.dataset.name + '?';
      input.setCustomValidity(message.textContent);
      input.reportValidity();
      return false;
    }
    hint.hidden = true;
    addCity(name);
    input.value = '';
    input.setCustomValidity('');
    sync();
    return true;
  }

  input.addEventListener('input', () => {
    const invalid = input.validity.customError;
    hint.hidden = true;
    input.setCustomValidity('');
    // Only an exact city match changes the options while typing.
    if (invalid || (!selected.size && hasDestination !== Boolean(typedCity()))) sync();
    else {
      updateSwap();
      if (!hasDestination) updateDiscovery();
    }
  });
  form.querySelector('#add-destination').addEventListener('click', () => {
    if (addTyped()) input.focus();
  });
  input.addEventListener('keydown', event => {
    if (event.key === 'Enter' && input.value.trim() && !event.isComposing) {
      event.preventDefault();
      addTyped();
    }
  });
  function setAirports(origins, ends) {
    clearArrival();
    resetFilter();
    originPicker.open = false;
    swappedFrom = null;
    originChoices.forEach(choice => { choice.checked = origins.has(choice.value); });
    decision.hidden = true;
    setDestinations(ends);
  }
  function setDestinations(ends) {
    hint.hidden = true;
    selected.clear();
    chips.replaceChildren();
    input.value = '';
    input.setCustomValidity('');
    for (const name of ends) addCity(cities.get(name.toLowerCase()));
  }
  swap.hidden = false;
  swap.addEventListener('click', () => {
    const ends = destinations();
    const nextStarts = new Set();
    // A city such as Warsaw can have several scanned departure airports.
    // Keep the original city for a second tap until the user edits the starts.
    const nextEnds = swappedFrom || selectedOrigins();
    // Partial scans can offer an airport in only one direction. Validate
    // the entire swap before changing any choices or the arrival limit.
    for (const name of ends) {
      const options = originNames.has(name) ? [name]
        : (groups[name.toLowerCase()] || []).filter(member => originNames.has(member));
      if (!options.length) {
        message.textContent = `Can’t swap. No departures from ${name} in this scan.`;
        return;
      }
      options.forEach(start => nextStarts.add(start));
    }
    const missingEnd = nextEnds.find(name => !cities.has(name.toLowerCase()));
    if (missingEnd) {
      message.textContent = `Can’t swap. No arrivals at ${missingEnd} in this scan.`;
      return;
    }
    setAirports(nextStarts, nextEnds);
    swappedFrom = [...ends];
    sync();
  });
  anywhere.addEventListener('click', () => {
    if (!returnTrip.checked) return clearDestinations();
    decision.hidden = false;
    form.querySelector('#keep-return').focus();
  });
  form.querySelector('#keep-return').addEventListener('click', () => {
    decision.hidden = true;
    input.focus();
  });
  form.querySelector('#switch-one-way').addEventListener('click', () => {
    returnTrip.checked = false;
    clearDestinations();
    anywhere.focus();
  });
  function clearDestinations() {
    setDestinations([]);
    sync();
  }
  const originFilter = form.querySelector('#origin-filter');
  const options = form.querySelector('.origin-options');
  const empty = form.querySelector('#origin-filter-empty');
  const airports = originChoices.map(choice => ({
    label: choice.closest('label'),
    text: fold([choice.value, choice.dataset.code, choice.dataset.country].join(' ')),
  }));
  const manchester = form.querySelector('#manchester-connect');
  const codes = new Set(['man', ...fold(originFilter?.dataset.codes || '').split(' '),
    ...originChoices.map(choice => fold(choice.dataset.code || ''))].filter(Boolean));
  let matches = originChoices;
  function filterOrigins(query) {
    const term = fold(query.trim());
    const words = term.split(/\s+/);
    const codeOnly = codes.has(term);
    if (manchester) manchester.hidden = !['man', 'manchester'].includes(term);
    // Reset scroll before changing row visibility to avoid forcing layout of the new list.
    options.scrollTop = 0;
    matches = originChoices.filter((choice, i) => {
      const {label, text} = airports[i];
      const hidden = codeOnly ? fold(choice.dataset.code || '') !== term
        : !words.every(word => text.includes(word));
      if (label.hidden !== hidden) label.hidden = hidden;
      return !hidden;
    });
    empty.hidden = Boolean(matches.length || (manchester && !manchester.hidden));
  }
  function resetFilter() {
    if (!originFilter) return;
    originFilter.value = '';
    filterOrigins('');
  }
  if (originFilter) {
    originFilter.addEventListener('input', () => filterOrigins(originFilter.value));
    originFilter.addEventListener('keydown', event => {
      if (event.key !== 'Enter' || event.isComposing) return;
      event.preventDefault();
      if (!matches.length && manchester && !manchester.hidden) manchester.focus();
      else if (matches.length === 1 && !matches[0].checked) matches[0].click();
    });
  }
  form.querySelector('#clear-origins').addEventListener('click', () => {
    originChoices.forEach(choice => { choice.checked = false; });
    resetFilter();
    input.setCustomValidity('');
    sync();
  });
  form.querySelector('#origin-done').addEventListener('click', () => {
    originPicker.open = false;
    resetFilter();
    originPicker.querySelector('summary').focus();
  });
  form.addEventListener('change', () => { input.setCustomValidity(''); sync(); });
  form.addEventListener('submit', event => {
    if (!context.hidden && after.disabled) {
      event.preventDefault();
      originPicker.open = true;
      originPicker.querySelector('summary').focus();
      return;
    }
    const endpoints = destinations();
    const starts = originChoices.filter(choice => choice.checked);
    if (starts.length === 1 && endpoints.size === 1 && endpoints.has(starts[0].value) &&
        (!input.value.trim() || typedCity())) {
      event.preventDefault();
      message.textContent = 'Choose a different destination from ' + starts[0].value + '.';
      input.setCustomValidity(message.textContent);
      input.reportValidity();
    } else if (input.value.trim() && !addTyped()) {
      event.preventDefault();
    } else if (returnTrip.checked && (!originChoices.some(choice => choice.checked &&
        [...selected].some(name => name !== choice.value)))) {
      event.preventDefault();
      message.textContent = 'Choose different starting and destination airports for a return, or switch to one way.';
      input.setCustomValidity(message.textContent);
      input.reportValidity();
    } else if (!selected.size && !originChoices.some(choice => choice.checked)) {
      event.preventDefault();
      input.setCustomValidity('Choose a starting airport or a destination.');
      input.reportValidity();
    }
  });
  function clearArrival() {
    after.disabled = true;
    after.value = '';
    context.hidden = true;
    startDate.min = today;
    datesInScan();
  }
  context.querySelector('button').addEventListener('click', clearArrival);
  for (const control of [...originChoices, form.querySelector('#clear-origins')]) {
    control.addEventListener('click', () => {
      swappedFrom = null;
      clearArrival();
    });
  }
  // Keep small, explicit search preferences in this browser, never credentials.
  const savedPanel = document.getElementById('saved-searches');
  if (savedPanel) {
    const key = 'aycf.saved-searches.v1';
    const status = document.getElementById('saved-search-status');
    const list = document.getElementById('saved-search-list');
    const nameField = document.getElementById('saved-search-name');
    const integer = (value, min, max) => Number.isInteger(value) && value >= min && value <= max;
    const names = (value, limit) => Array.isArray(value) && value.length <= limit && value.every(name => typeof name === 'string' && name.length <= 120);
    function validProfile(value, limit = 16) {
      return value && typeof value === 'object' && names(value.origins, limit) && names(value.destinations, limit)
        && (value.origins.length || value.destinations.length) && integer(value.offset, 0, 366)
        && integer(value.returnGap, 0, 366) && ['1','2','3','4'].includes(value.days)
        && ['0','1','2'].includes(value.stops) && ['120','150','180','240'].includes(value.transfer)
        && typeof value.returnTrip === 'boolean' && (!value.returnTrip || (value.origins.length && value.destinations.length));
    }
    function readSaved() {
      const raw = localStorage.getItem(key);
      if (!raw) return {version:1, searches:[], last:null};
      if (raw.length > 32768) throw new Error('Saved searches could not be read. Clear this site’s browser data to reset them.');
      let data;
      try { data = JSON.parse(raw); } catch (_) { throw new Error('Saved searches could not be read. Clear this site’s browser data to reset them.'); }
      if (!data || data.version !== 1 || !Array.isArray(data.searches) || data.searches.length > 8
          || data.searches.some(item => !item || typeof item.name !== 'string' || !item.name.length || item.name.length > 50 || !validProfile(item.profile))
          || (data.last !== null && !validProfile(data.last))) throw new Error('Saved searches could not be read. Clear this site’s browser data to reset them.');
      return data;
    }
    function writeSaved(data) {
      const raw = JSON.stringify(data);
      if (raw.length > 32768) throw new Error('These searches are too large to save. Remove one first.');
      localStorage.setItem(key, raw);
    }
    function report(error) {
      status.textContent = error.name === 'SecurityError' || error.name === 'QuotaExceededError'
        ? 'Browser storage is unavailable. You can still search normally.' : (error.message || 'Could not save this search.');
    }
    function capture() {
      if (!context.hidden) throw new Error('This return depends on a specific arrival. Save the Manchester outbound, then use Find a return from Saved trips.');
      if (input.value.trim() && !addTyped()) throw new Error('Choose a destination from the list first.');
      if (!form.reportValidity()) throw new Error('Check the dates and search options above.');
      const profile = {origins:selectedOrigins(), destinations:[...selected],
        offset:Math.round((dayValue(startDate.value) - dayValue(startDate.min)) / day),
        returnGap:returnTrip.checked ? Math.round((dayValue(returnDate.value) - dayValue(startDate.value)) / day) : 0,
        returnTrip:returnTrip.checked, days:form.querySelector('#search-days').value,
        stops:form.querySelector('#max-stops').value, transfer:form.querySelector('#min-transfer').value};
      if (!validProfile(profile)) throw new Error('Choose an airport or destination. Saved searches support up to 16 of each and dates within a year.');
      return profile;
    }
    function apply(profile, notice = status) {
      if (profile.origins.some(name => !originNames.has(name)) || profile.destinations.some(name => !cities.has(name.toLowerCase()))) {
        notice.textContent = 'An airport in this search is no longer in your scan. Update scan coverage or make a new search.';
        return false;
      }
      setAirports(new Set(profile.origins), profile.destinations);
      startDate.value = dateValue(dayValue(startDate.min) + profile.offset * day);
      returnDate.value = dateValue(dayValue(startDate.value) + profile.returnGap * day);
      form.querySelector('#search-days').value = profile.days;
      form.querySelector('#max-stops').value = profile.stops;
      form.querySelector('#min-transfer').value = profile.transfer;
      returnTrip.checked = profile.returnTrip;
      sync();
      notice.textContent = 'Search restored. Review the dates and airports, then choose Find routes.';
      form.scrollIntoView({block:'start'});
      startDate.focus({preventScroll:true});
      return true;
    }
    function renderSaved() {
      const data = readSaved();
      list.replaceChildren();
      document.getElementById('last-search-actions').hidden = !data.last;
      data.searches.forEach(item => {
        const row = document.createElement('li');
        const reuse = document.createElement('button');
        reuse.type = 'button'; reuse.className = 'home-text-button'; reuse.textContent = item.name;
        reuse.setAttribute('aria-label', 'Reuse ' + item.name);
        reuse.addEventListener('click', () => apply(item.profile));
        const remove = document.createElement('button');
        remove.type = 'button'; remove.className = 'home-text-button'; remove.textContent = 'Remove';
        remove.setAttribute('aria-label', 'Remove saved search ' + item.name);
        remove.addEventListener('click', () => {
          try {
            const current = readSaved();
            // Read again so another tab’s edits cannot be overwritten.
            current.searches = current.searches.filter(entry => entry.name !== item.name);
            writeSaved(current); renderSaved(); status.textContent = 'Saved search removed.';
          } catch (error) { report(error); }
        });
        row.append(reuse, remove); list.append(row);
      });
    }
    document.getElementById('save-search').addEventListener('click', () => {
      try {
        const profile = capture();
        const name = nameField.value.trim() || `${profile.origins.join(', ') || 'Anywhere'} → ${profile.destinations.join(', ') || 'Anywhere'}`.slice(0,50);
        const data = readSaved();
        const existing = data.searches.find(item => item.name === name);
        if (existing) existing.profile = profile;
        else {
          if (data.searches.length >= 8) throw new Error('You have 8 saved searches. Remove one or use its name to update it.');
          data.searches.push({name, profile});
        }
        writeSaved(data); renderSaved(); nameField.value = ''; status.textContent = existing ? 'Saved search updated.' : 'Search saved in this browser.';
      } catch (error) { report(error); }
    });
    document.getElementById('reuse-last-search').addEventListener('click', () => {
      try { const data = readSaved(); if (data.last) apply(data.last); } catch (error) { report(error); }
    });
    document.getElementById('forget-last-search').addEventListener('click', () => {
      try { const data = readSaved(); data.last = null; writeSaved(data); renderSaved(); status.textContent = 'Last search forgotten.'; } catch (error) { report(error); }
    });
    form.addEventListener('submit', event => {
      if (event.defaultPrevented || !context.hidden) return;
      try { const data = readSaved(); data.last = capture(); writeSaved(data); } catch (error) { report(error); }
    });
    window.addEventListener('storage', event => {
      if (event.key === key || event.key === null) { try { renderSaved(); } catch (error) { report(error); } }
    });
    // A Flight or Edit search link represents this particular journey. Do
    // not read another tab's last search or start a new request on arrival.
    const params = new URLSearchParams(location.search);
    if (params.get('edit') === 'route') {
      const start = dayValue(params.get('start_date'));
      const back = params.get('return_start_date');
      const profile = {
        origins:params.getAll('origins'), destinations:params.getAll('destinations'),
        days:params.get('days'), stops:params.get('max_stops'), transfer:params.get('min_transfer_minutes'),
        offset:(start - dayValue(startDate.min)) / day, returnTrip:Boolean(back),
        returnGap:back ? (dayValue(back) - start) / day : 0
      };
      const notice = document.getElementById('route-restore');
      // Editing a route does not consume saved-search storage.
      if (validProfile(profile, Math.max(16, originNames.size, cities.size))) notice.hidden = apply(profile, notice);
      else {
        notice.textContent = 'These search dates or options are no longer available. Choose new ones below.';
        notice.hidden = false;
      }
    }
    if (params.has('after')) {
      const stamp = params.get('after');
      const code = params.get('origin');
      const origin = code ? originChoices.find(item => item.dataset.code === code || item.value === code)
        : originChoices.find(item => item.checked);
      const earliest = context.dataset.earliest;
      if (origin && earliest) {
        startDate.min = earliest > today ? earliest : today;
        if (code) {
          originChoices.forEach(choice => { choice.checked = choice === origin; });
        }
        if (code || startDate.value < startDate.min) startDate.value = startDate.min;
        after.disabled = false;
        after.value = stamp;
        contextMessage.textContent = 'Arrive in ' + origin.value + ' on ' +
          stamp.slice(0,16).replace('T', ' at ') + '. Earliest return ' + context.dataset.local +
          ' local time. Choose your return airport below.';
        context.hidden = false;
      } else {
        contextMessage.textContent = earliest ? 'No scanned departures from ' + (code || 'this airport') +
          '. Choose another start or clear the arrival limit to browse.' : 'Arrival time unknown. Reopen the Manchester outbound or clear the arrival limit.';
        const watch = form.querySelector('#watch-return');
        if (watch && earliest && code && codes.has(fold(code))) {
          const url = new URL(watch.href);
          url.searchParams.set('origin', code);
          url.searchParams.set('date_from', earliest > today ? earliest : today);
          url.hash = 'create-watch';
          watch.href = url.href;
          watch.textContent = 'Create a watch from ' + code;
          watch.hidden = false;
        }
        context.hidden = false;
      }
    }
    savedPanel.hidden = false;
    try { renderSaved(); } catch (error) { report(error); }
  }
  // If a return date is invalid while its options are collapsed, reveal it
  // before the browser focuses the field for native validation.
  form.addEventListener('invalid', event => {
    const details = event.target.closest('details');
    if (details) details.open = true;
  }, true);
  window.addEventListener('pageshow', sync);
  sync();
})();
