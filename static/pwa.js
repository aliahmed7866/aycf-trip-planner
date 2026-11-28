(() => {
  const standalone = window.matchMedia('(display-mode: standalone)').matches || window.navigator.standalone === true;
  const buttons = Array.from(document.querySelectorAll('[data-install-aycf]'));
  let promptEvent = null;
  const hideButtons = () => buttons.forEach(button => { button.hidden = true; });
  buttons.forEach(button => { button.hidden = standalone; });

  window.addEventListener('beforeinstallprompt', event => {
    event.preventDefault();
    promptEvent = event;
  });
  window.addEventListener('appinstalled', hideButtons);

  async function prepare() {
    if (!('serviceWorker' in navigator) || !window.isSecureContext) return;
    try {
      await navigator.serviceWorker.register('/service-worker.js', { scope: '/' });
      await navigator.serviceWorker.ready;
      // navigator.serviceWorker.controller can be null until clients.claim() runs.
      // Activation attaches the worker without reloading an in-progress form.
    } catch (_) {
      // Search still works when the browser cannot install this app.
    }
  }

  buttons.forEach(button => button.addEventListener('click', async () => {
    if (promptEvent) {
      const install = promptEvent;
      promptEvent = null;
      try {
        await install.prompt();
        const choice = await install.userChoice;
        if (choice.outcome === 'accepted') hideButtons();
      } catch (_) {
        showInstallHelp();
      }
    } else {
      showInstallHelp();
    }
  }));

  function showInstallHelp() {
    window.alert('To install AYCF, open this page in Chrome on your phone and choose “Install app” from the browser menu. If it is not available yet, keep using AYCF in this tab and try again later.');
  }
  prepare();
})();
