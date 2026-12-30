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
  const originsByName = new Map(originChoices.map(choice => [choice.value, choice]));
  const cities = new Map();
  for (const option of input.list.options) {
    cities.set(option.value.toLowerCase(), option.value);
    if (option.dataset.code) cities.set(option.dataset.code.toLowerCase(), option.value);
  }
  const decision = form.querySelector('#one-way-choice');
  const context = form.querySelector('#return-context');
  const after = context.querySelector('input');
  const contextMessage = context.querySelector('span');
  const selected = new Set();
  const typedCity = () => cities.get(input.value.trim().toLowerCase());
  let hasDestination = false;
  function reversePair() {
    if (selected.size > 1 || (selected.size && input.value.trim())) return null;
    const end = selected.size ? selected.values().next().value : typedCity();
    if (!originsByName.has(end)) return null;
    const starts = originChoices.filter(choice => choice.checked);
    if (starts.length !== 1 || starts[0].value === end || !cities.has(starts[0].value.toLowerCase())) return null;
    return {start:starts[0], end:originsByName.get(end)};
  }

  function sync() {
    const origins = originChoices.filter(choice => choice.checked).map(choice => choice.value);
    const from = origins.length > 0;
    hasDestination = selected.size > 0 || Boolean(typedCity());
    swap.hidden = !reversePair();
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
    form.querySelector('#origin-summary').textContent = origins.length
      ? (origins.length > 2 ? `${origins.slice(0, 2).join(', ')} +${origins.length - 2}` : origins.join(', '))
      : 'Any scanned airport';
    const stops = form.querySelector('#max-stops');
    form.querySelector('#options-summary').textContent = `${stops.selectedOptions[0].textContent} · ${returnTrip.checked ? 'with return search' : 'one way'}`;
    anywhere.setAttribute('aria-pressed', String(!hasDestination));
    message.textContent = returnTrip.checked && (!from || !hasDestination)
      ? 'A return needs both a starting airport and a destination. Choose both or switch to one way.'
      : hasDestination
      ? (from ? 'Add more destinations to compare your options.' : 'Searching from any scanned origin.')
      : (from ? 'Explore anywhere, or add a destination.' : 'Choose a start or destination. Leave the other open.');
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
        input.focus();
        sync();
      });
      chips.append(chip, value);
    }
  }

  function addTyped() {
    const name = typedCity();
    if (!name) {
      input.setCustomValidity('Choose a listed city, airport or code.');
      input.reportValidity();
      return false;
    }
    addCity(name);
    input.value = '';
    input.setCustomValidity('');
    sync();
    return true;
  }

  input.addEventListener('input', () => {
    input.setCustomValidity('');
    // Only an exact city match changes the options while typing.
    if (!selected.size && hasDestination !== Boolean(typedCity())) sync();
    else swap.hidden = !reversePair();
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
  swap.addEventListener('click', () => {
    const pair = reversePair();
    if (!pair) return;
    pair.start.checked = false;
    pair.end.checked = true;
    selected.clear();
    chips.replaceChildren();
    input.value = '';
    input.setCustomValidity('');
    addCity(cities.get(pair.start.value.toLowerCase()));
    resetFilter();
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
    selected.clear();
    chips.replaceChildren();
    input.value = '';
    input.setCustomValidity('');
    sync();
  }
  const originFilter = form.querySelector('#origin-filter');
  const fold = text => text.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/ł/g, 'l');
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
    if (input.value.trim() && !addTyped()) {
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
  }
  context.querySelector('button').addEventListener('click', clearArrival);
  for (const control of [...originChoices, swap, form.querySelector('#clear-origins')]) {
    control.addEventListener('click', clearArrival);
  }
  // Keep small, explicit search preferences in this browser, never credentials.
  const savedPanel = document.getElementById('saved-searches');
  if (savedPanel) {
    const key = 'aycf.saved-searches.v1';
    const status = document.getElementById('saved-search-status');
    const list = document.getElementById('saved-search-list');
    const nameField = document.getElementById('saved-search-name');
    const day = 86400000;
    const dayValue = value => Date.parse(value + 'T12:00:00Z');
    const dateValue = value => new Date(value).toISOString().slice(0, 10);
    const originNames = new Set(originChoices.map(choice => choice.value));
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
      const profile = {origins:originChoices.filter(choice => choice.checked).map(choice => choice.value), destinations:[...selected],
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
      clearArrival();
      originChoices.forEach(choice => { choice.checked = profile.origins.includes(choice.value); });
      resetFilter();
      selected.clear(); chips.replaceChildren(); input.value = ''; input.setCustomValidity('');
      for (const destination of profile.destinations) addCity(cities.get(destination.toLowerCase()));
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
      if (origin && Number.isFinite(Date.parse(stamp)) && /(?:Z|[+-]\d\d:\d\d)$/.test(stamp)) {
        if (code) {
          originChoices.forEach(choice => { choice.checked = choice === origin; });
          startDate.value = stamp.slice(0, 10) > startDate.min ? stamp.slice(0, 10) : startDate.min;
        }
        after.disabled = false;
        after.value = stamp;
        contextMessage.textContent = 'Arrive in ' + origin.value + ' on ' +
          stamp.slice(0,16).replace('T', ' at ') + ' local time. Allow 2h before flying back. Choose your return airport below.';
        context.hidden = false;
      } else {
        contextMessage.textContent = 'No verified starting point for ' + (code || 'this airport') +
          ' at ' + stamp.slice(0, 16).replace('T', ' ') + '. Choose a different start or clear the arrival limit to browse.';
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
