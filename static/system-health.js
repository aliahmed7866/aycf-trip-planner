(() => {
  const byId = id => document.getElementById(id);
  const endpoint = document.currentScript.dataset.statusUrl;
  const login = byId('wizz-login');
  const refresh = byId('refresh-state');
  const initial = JSON.parse(byId('status-initial').textContent);
  let needsLogin = false, needsRecovery = false, refreshing = false;
  function text(id, value) {
    const item = byId(id);
    if (item.textContent !== value) item.textContent = value;
  }
  function age(seconds) {
    if (seconds == null) return '—';
    if (seconds < 60) return 'just now';
    if (seconds < 3600) return Math.floor(seconds / 60) + ' min ago';
    if (seconds < 86400) return Math.floor(seconds / 3600) + 'h ' + Math.floor(seconds % 3600 / 60) + 'm ago';
    return Math.floor(seconds / 86400) + 'd ago';
  }

  // Use UK local time in the summary. Keep exact UTC times in service details.
  // The server decides when a retry is eligible, even with a wrong device clock.
  function ukTime(value) {
    if (!value) return '';
    let millis = Number(value) * 1000;
    if (!Number.isFinite(millis) && typeof value === 'string' && value.includes('T')) {
      millis = Date.parse(/[zZ]|[+-]\d{2}:?\d{2}$/.test(value) ? value : value + 'Z');
    }
    if (!(millis > 0) || !Number.isFinite(new Date(millis).valueOf())) return '';
    try {
      return new Intl.DateTimeFormat('en-GB', {
        timeZone: 'Europe/London', day: 'numeric', month: 'short', year: 'numeric',
        hour:'2-digit', minute:'2-digit', second:'2-digit', timeZoneName:'short'
      }).format(millis);
    } catch (_) { return ''; }
  }
  function guidance(h) {
    if (h.rate_limit.blocked) {
      const when = ukTime(h.rate_limit.retry_at);
      if (when) return `Wizz limited requests (HTTP 429). AYCF will wait until ${when}, then resume more slowly. You can still search saved flights.`;
    } else if (h.scan.state === 'service_unavailable' && h.guidance?.startsWith(h.scan_card.message)) {
      const when = ukTime(h.scan.retry_at_epoch) || ukTime(h.scan.retry_at) ||
        (h.supervisor.state === 'scan_retry_pending' && ukTime(h.supervisor.retry_at));
      if (when && h.status_label === 'Retry due') {
        return `${h.scan_card.message} Ready to retry since ${when}. Waiting for the phone’s next scheduled check.`;
      }
      if (when && h.status_label === 'Waiting to retry') {
        return `${h.scan_card.message} AYCF can retry when the phone next wakes at or after ${when}.`;
      }
    }
    const recovery = h.login_recovery;
    if (recovery?.waiting && !recovery.manual && recovery.reason !== 'checking') {
      const when = ukTime(recovery.retry_at);
      if (when) return h.guidance.replace(/\d{2} \w+, \d{2}:\d{2} UTC/, when);
    }
    return h.guidance || '';
  }
  function renderSummary(h) {
    const notice = guidance(h);
    text('scan-guidance', notice);
    byId('scan-guidance').hidden = !notice;
    text('overall-text', h.status_label);
    byId('overall-pill').className = 'pill ' + (h.ok ? 'success' : 'warning');
    const scanTitle = {running:'Scanning flights', complete:'Scan complete', idle:'Ready to scan'};
    text('scan-heading', notice ? 'Flight scan' : h.first_scan ? 'Ready for your first scan' :
      (scanTitle[h.scan.state] || 'Scan · ' + h.scan_card.title));
    const helpSignIn = h.login_repair || (!h.first_scan && !h.login_blocked && !notice && !h.ok &&
      (!h.scan.state || ['auth_failed', 'wizz_authentication_required'].includes(h.scan.state)));
    let note = h.scan_card.message;
    if (helpSignIn) note = 'Check your Wizz sign-in before starting a scan.';
    else if (h.scan.state === 'complete') note = 'The scan finished. See the service details below for any issues.';
    text('scan-status-note', note);
    byId('scan-status-note').hidden = !!notice || h.ok || h.first_scan;

    const recovery = h.login_recovery || {}, ages = h.ages;
    const firstScan = h.first_scan;
    const setup = h.login_setup && !!byId('login-credentials');
    const recoveryNeeded = h.rate_limit.blocked || (!h.ok && !firstScan && !setup);
    // Open on a new problem, then respect the user's choice during polling.
    if (recoveryNeeded && !needsRecovery) byId('scan-recovery').open = true;
    needsRecovery = recoveryNeeded;
    byId('check-saved').hidden = setup;
    if (byId('credentials-title')) text('credentials-title', setup ? 'Sign in with email or username' : 'Change saved Wizz login');
    text('login-hint', setup ? 'Use your Wizz login or a signed-in Chrome session on this phone.' :
      'AYCF resumes pending checks after verification.');
    text('login-title', setup ? 'Set up Wizz' : h.login_repair ? 'Restore Wizz sign-in' : 'Wizz sign-in');
    text('run-scan', firstScan ? 'Run first scan' : 'Run scan');
    byId('first-scan').hidden = !firstScan;
    byId('login-hint').hidden = !!firstScan;
    text('login-guidance', notice);
    byId('login-guidance').hidden = !(h.login_blocked || recovery.reason) || !notice;
    text('login-summary', recovery.attempts ? 'Last attempt ' + age(ages.login_attempt) +
      ' · ' + recovery.attempts + (recovery.attempts === 1 ? ' attempt' : ' attempts') :
      (ages.health_success == null ? '' : 'Last verified ' + age(ages.health_success)));
    byId('login-link').hidden = !(setup || helpSignIn);
    byId('diagnostics-link').hidden = !!(setup || helpSignIn);
    if ((h.login_repair || setup) && !needsLogin) {
      login.open = true;
      if (setup && byId('login-credentials')) byId('login-credentials').open = true;
    }
    needsLogin = h.login_repair || setup;
    login.querySelectorAll('[data-login-action]').forEach(button => { button.disabled = !!h.login_blocked; });
    for (const [id, key] of [['wake','wake'],['health','health'],['health-success','health_success'],['scan','scan']]) {
      text('age-' + id, age(ages[key]));
      if (id === 'scan' || id === 'wake') byId('age-' + id).parentElement.hidden = ages[key] == null;
    }
  }
  function updateProgress(h) {
    const p = h.scan.progress;
    const meter = byId('scan-meter');
    meter.hidden = !(p?.total_groups > 0);
    document.querySelector('.scan-counts').hidden = meter.hidden;
    if (!meter.hidden) {
      meter.max = p.total_groups;
      meter.value = p.completed_groups;
      text('scan-completed', `${p.completed_groups}/${p.total_groups}`);
      text('scan-flights', String(p.flights_found ?? '—'));
      text('scan-requests', String(p.live_requests ?? '—'));
    }
    const minutes = Math.ceil(p?.eta_seconds / 60);
    byId('scan-eta').hidden = meter.hidden || h.scan.state !== 'running' || h.rate_limit.blocked || !(minutes > 0);
    if (!byId('scan-eta').hidden) text('scan-eta', `About ${minutes} min left`);
  }
  function logTime(label, epoch, exists) {
    // Keep a fixed timestamp between log reads, rather than a stale age.
    if (!label) return;
    const stamp = ukTime(epoch);
    label.textContent = stamp || (exists ? 'available' : 'no log yet');
  }
  function renderDetails(h) {
    const limit = h.rate_limit, history = limit.history || {};
    byId('wizz-limit-diagnostics').hidden = !history.status;
    text('wizz-limit-status', history.status || '');
    byId('wizz-limit-status').classList.toggle('warning', !!limit.blocked);
    text('wizz-limit-date', history.observed || '');
    text('wizz-limit-facts', history.facts || '');
    byId('wizz-last-response').hidden = !limit.last_limit;
    text('wizz-last-response', limit.last_limit ? JSON.stringify(limit.last_limit, null, 2) : '');
    for (const [key, log] of Object.entries(h.logs || {})) {
      const lines = document.querySelector(`[data-log-lines="${key}"]`);
      const updated = document.querySelector(`[data-log-age="${key}"]`);
      const content = (log.lines || []).join('\n') || 'No entries yet.';
      if (lines && content !== lines.textContent) lines.textContent = content;
      const download = document.querySelector(`[data-download-log="${key}"]`);
      if (download) download.hidden = !log.exists;
      logTime(updated, log.updated_at, log.exists);
    }
    text('wizz-budget', limit.budget_text || 'Request counts unavailable.');
    byId('rate-limit-details').hidden = !limit.blocked;
    text('rate-limit-retry', limit.retry_label || 'Awaiting saved retry time');
    text('rate-limit-interval', limit.effective_request_interval ? `${limit.effective_request_interval}s` : 'Slower on resume');
    document.querySelectorAll('[data-wizz-network-action]').forEach(button => { button.disabled = !!limit.blocked; });
    text('supervisor-state', h.supervisor_card.title);
    text('supervisor-message', h.supervisor_card.message);
    text('wizz-state', String(h.wizz.state || 'unknown').replaceAll('_',' ').replace(/\b\w/g, c => c.toUpperCase()));
    text('wizz-detail', h.wizz.detail || 'No Wizz status yet.');
    const bridge = h.browser_bridge || {};
    text('bridge-state', bridge.label || 'Browser fallback unknown');
    text('bridge-detail', bridge.detail || 'No browser recovery status yet.');
    byId('bridge-pill').className = 'pill ' + (['success','warning'].includes(bridge.severity) ? bridge.severity : '');
    text('scan-state', h.scan_card.title);
    text('scan-message', h.scan_card.message);
    text('directory-status', h.directory?.message || '');
  }

  async function refreshHealth() {
    if (refreshing || document.hidden) return;
    refreshing = true;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 9000);
    try {
      // A normal refresh needs no log tails. Only include them while reading one.
      const url = new URL(endpoint, location.href);
      if (document.querySelector('.log-viewer[open]')) url.searchParams.set('logs', '1');
      const response = await fetch(url, {headers:{Accept:'application/json'}, cache:'no-store', signal:controller.signal});
      if (!response.ok) throw new Error();
      const h = await response.json();
      renderDetails(h);
      updateProgress(h);
      renderSummary(h);
      text('refresh-state', 'Updates every 10s');
      refresh.classList.remove('stale');
    } catch (_) {
      text('refresh-state', 'Showing the last update. Retrying…');
      refresh.classList.add('stale');
    } finally {
      clearTimeout(timeout);
      refreshing = false;
    }
  }
  renderSummary(initial);
  refresh.hidden = false;
  document.querySelectorAll('[data-log-epoch]').forEach(label => {
    if (label.dataset.logEpoch) logTime(label, label.dataset.logEpoch, true);
  });
  byId('login-link').addEventListener('click', () => { login.open = true; });
  if (location.hash === '#wizz-login') login.open = true;
  login.addEventListener('submit', () => {
    login.querySelectorAll('button').forEach(button => { button.disabled = true; });
  });
  byId('fresh-scan-form').addEventListener('submit', event => {
    const button = event.currentTarget.querySelector('button');
    button.disabled = true;
    button.textContent = 'Preparing retry…';
  });
  setInterval(refreshHealth, 10000);
  document.addEventListener('visibilitychange', refreshHealth);
})();
