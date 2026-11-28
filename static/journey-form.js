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
  const cities = new Map(Array.from(input.list.options, opt => [opt.value.toLowerCase(), opt.value]));
  const selected = new Set();
  const typedCity = () => cities.get(input.value.trim().toLowerCase());

  function sync() {
    const origins = originChoices.filter(choice => choice.checked).map(choice => choice.value);
    const from = origins.length > 0;
    const hasDestination = selected.size > 0 || Boolean(typedCity());
    legacy.value = selected.values().next().value || '';
    returnTrip.disabled = !from || !hasDestination;
    if (returnTrip.disabled) returnTrip.checked = false;
    returnDate.disabled = !returnTrip.checked;
    form.querySelector('#return-date-wrap').hidden = !returnTrip.checked;
    form.querySelector('#return-help').textContent = returnTrip.disabled
      ? 'Choose a starting airport and a destination to add a return.'
      : 'Include a separate search for your journey home.';
    returnDate.min = startDate.value || startDate.min;
    if (returnDate.value && returnDate.value < returnDate.min) returnDate.value = returnDate.min;
    form.querySelector('#origin-summary').textContent = origins.length
      ? (origins.length > 2 ? `${origins.slice(0, 2).join(', ')} +${origins.length - 2}` : origins.join(', '))
      : 'Any scanned airport';
    const stops = form.querySelector('#max-stops');
    form.querySelector('#options-summary').textContent = `${stops.selectedOptions[0].textContent} · ${returnTrip.checked ? 'with return search' : 'one way'}`;
    anywhere.setAttribute('aria-pressed', String(!hasDestination));
    message.textContent = hasDestination
      ? (from ? 'Add more destinations to compare your options.' : 'Searching from any scanned origin.')
      : (from ? 'Explore anywhere, or add a destination.' : 'Choose a starting airport to explore anywhere.');
  }

  function addTyped() {
    const name = typedCity();
    if (!name) {
      input.setCustomValidity('Choose a destination from the list.');
      input.reportValidity();
      return false;
    }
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
    input.value = '';
    input.setCustomValidity('');
    sync();
    return true;
  }

  input.addEventListener('input', () => { input.setCustomValidity(''); sync(); });
  form.querySelector('#add-destination').addEventListener('click', () => {
    if (addTyped()) input.focus();
  });
  input.addEventListener('keydown', event => {
    if (event.key === 'Enter' && input.value.trim() && !event.isComposing) {
      event.preventDefault();
      addTyped();
    }
  });
  anywhere.addEventListener('click', () => {
    selected.clear();
    chips.replaceChildren();
    input.value = '';
    input.setCustomValidity('');
    sync();
  });
  form.querySelector('#clear-origins').addEventListener('click', () => {
    originChoices.forEach(choice => { choice.checked = false; });
    input.setCustomValidity('');
    sync();
  });
  form.querySelector('#origin-done').addEventListener('click', () => {
    originPicker.open = false;
    originPicker.querySelector('summary').focus();
  });
  const originFilter = form.querySelector('#origin-filter');
  if (originFilter) originFilter.addEventListener('input', () => {
    const query = originFilter.value.trim().toLocaleLowerCase();
    originChoices.forEach(choice => { choice.closest('label').hidden = !choice.value.toLocaleLowerCase().includes(query); });
    form.querySelector('#origin-filter-empty').hidden = originChoices.some(choice => !choice.closest('label').hidden);
  });
  form.addEventListener('change', () => { input.setCustomValidity(''); sync(); });
  form.addEventListener('submit', event => {
    if (input.value.trim() && !addTyped()) {
      event.preventDefault();
    } else if (!selected.size && !originChoices.some(choice => choice.checked)) {
      event.preventDefault();
      input.setCustomValidity('Choose a starting airport or a destination.');
      input.reportValidity();
    }
  });
  // If a return date is invalid while its options are collapsed, reveal it
  // before the browser focuses the field for native validation.
  form.addEventListener('invalid', event => {
    const details = event.target.closest('details');
    if (details) details.open = true;
  }, true);
  window.addEventListener('pageshow', sync);
  sync();
})();
