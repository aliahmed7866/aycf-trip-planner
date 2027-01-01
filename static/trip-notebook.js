(() => {
  // Manchester can refresh a card after page load.
  document.addEventListener('submit', async event => {
    const form = event.target;
    if (!form.matches('[data-save-trip]') || event.defaultPrevented) return;
    event.preventDefault();
    const button = event.submitter || form.querySelector('button');
    const dataToSave = new FormData(form);
    if (button.name) dataToSave.set(button.name, button.value);
    const status = form.parentElement.querySelector('[data-save-status]');
    if (button.disabled) return;
    form.querySelectorAll('button').forEach(b => b.disabled = true);
    status.textContent = 'Saving…';
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 12000);
    try {
      const response = await fetch(form.action, {method: 'POST', body: dataToSave,
        headers: {Accept: 'application/json'}, signal: controller.signal});
      if (response.redirected) throw new Error('Please sign in again, then save this trip.');
      const data = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(data.error || 'Could not save. Reload the page and try again.');
      button.textContent = button.name === 'watch' ? 'Watching ✓' : 'Saved ✓';
      status.textContent = data.message;
      form.parentElement.querySelector('[data-saved-link]').hidden = false;
    } catch (error) {
      status.textContent = error.name === 'AbortError'
        ? 'Saving took too long. Check Saved trips before trying again.'
        : (error.message || 'Could not save. Check AYCF is running and try again.');
    } finally {
      clearTimeout(timeout);
      form.querySelectorAll('button').forEach(b => b.disabled = false);
    }
  });
  const form = document.getElementById('compare-trips-form');
  if (!form) return;
  const choices = Array.from(document.querySelectorAll('input[form="compare-trips-form"]'));
  const status = document.getElementById('compare-status');
  const nearby = document.createElement('button');
  nearby.type = 'submit';
  nearby.setAttribute('form', form.id);
  nearby.className = 'btn btn-primary mb-2';
  function sync(event) {
    const count = choices.filter(input => input.checked).length;
    form.querySelector('button').disabled = count < 2;
    status.textContent = `${count} selected · choose 2 or 3 trips.`;
    if (count >= 2) {
      nearby.textContent = 'Compare ' + count + ' trips';
      const card = (event?.target || choices.find(input => input.checked)).closest('article');
      card.querySelector('h2').before(nearby);
    } else nearby.remove();
    choices.forEach(input => { input.disabled = !input.checked && count >= 3; });
  }
  choices.forEach(input => input.addEventListener('change', sync));
  form.addEventListener('submit', event => {
    if (choices.filter(input => input.checked).length < 2) {
      event.preventDefault();
      status.textContent = 'Choose at least two trips to compare.';
      choices.find(input => !input.checked)?.focus();
    }
  });
  sync();
})();
