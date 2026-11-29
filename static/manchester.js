(() => {
  for (const form of document.querySelectorAll('[data-fare-check]')) {
    form.addEventListener('submit', event => {
      if (form.dataset.busy) { event.preventDefault(); return; }
      form.dataset.busy = 'true';
      const button = form.querySelector('button');
      button.disabled = true;
      button.textContent = 'Checking fares…';
      const status = document.createElement('p');
      status.setAttribute('role', 'status');
      status.textContent = 'This may take up to a minute. Your results will appear when the check finishes.';
      form.append(status);
    });
  }
  window.addEventListener('pageshow', event => { if (event.persisted) location.reload(); });
})();
