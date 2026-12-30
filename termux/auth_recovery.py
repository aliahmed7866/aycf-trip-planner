"""Shared repair budget for scheduled, in-scan and manual authentication repair."""

import os
import json
import time

from termux import run_state


def refresh_timeout() -> int:
    try:
        seconds = int(os.environ.get("AYCF_WIZZ_REFRESH_TIMEOUT", "300"))
    except ValueError:
        seconds = 300
    return max(30, min(900, seconds))


def server_session_recovery_due(*, success=False, consecutive_500=False) -> bool:
    """Persist a bounded HTTP-500 recovery budget across supervisor processes.

    Two failed scans within six hours or three consecutive HTTP 500 airport
    checks allow one saved-session diagnostic. Both share the same hourly
    limit. A successful scan clears the streak but never the last attempt.
    """
    path = run_state.STATE_DIR / 'server-session-recovery.json'
    with run_state.process_lock(path.with_suffix('.lock')) as acquired:
        if not acquired:
            return False
        try:
            state = json.loads(path.read_text(encoding='utf-8'))
            failures = int(state.get('failures', 0))
            last_failure = float(state.get('last_failure', 0))
            last_attempt = float(state.get('last_attempt', 0))
        except (OSError, ValueError, TypeError, AttributeError):
            failures, last_failure, last_attempt = 0, 0, 0
        now = time.time()
        if success:
            failures = 0
        else:
            failures = failures + 1 if 0 <= now - last_failure < 21600 else 1
            last_failure = now
        due = (not success and (consecutive_500 or failures >= 2) and
               (not last_attempt or now - last_attempt >= 3600) and
               os.environ.get('AYCF_AUTO_REFRESH_WIZZ_SESSION', 'true').lower() == 'true')
        if due:
            last_attempt = now
        # The lock protects the fixed temporary name; replace is atomic for readers.
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps({'failures': failures, 'last_failure': last_failure,
                                   'last_attempt': last_attempt}), encoding='utf-8')
        tmp.chmod(0o600)
        tmp.replace(path)
        return due


# Shared across the supervisor, scans, HTTP 500 diagnostics and the repair button.
# Only fixed messages and local timestamps are persisted. A provider pause lives
# independently in wizz_rate_limit or scan-status and always takes precedence.
_REASONS = {
    2: ('setup', 'Capture the initial Wizz request before scanning.'),
    10: ('missing', 'No saved login is available. Save your Wizz login or use an existing Chrome session.'),
    11: ('vault', 'AYCF could not read the encrypted login. Check the local key before replacing it.'),
    12: ('challenge', 'Complete verification with Wizz in Chrome, then use the signed-in Chrome session below.'),
    13: ('form', 'AYCF could not identify the Wizz sign-in form safely. Use a signed-in Chrome session.'),
    14: ('rejected', 'Wizz declined the sign-in. Automatic attempts have stopped. Check your login with Wizz before retrying.'),
    15: ('unconfirmed', 'Wizz did not confirm sign-in. Your saved login is unchanged.'),
    16: ('unconfirmed', 'Wizz did not return a reusable session.'),
    17: ('validation', 'AYCF could not verify flight access. Your saved session is unchanged.'),
    20: ('network', 'The connection to Wizz was interrupted.'),
    21: ('browser', 'AYCF could not reach the paired phone. Check wireless debugging before importing from Chrome.'),
    23: ('browser', 'Chrome did not respond. Open the signed-in Wizz page before importing again.'),
    24: ('browser', 'Sign in to Wizz in Chrome before importing the session.'),
    25: ('not_saved', 'The new login could not be verified. Your previous login is unchanged.'),
    124: ('timeout', 'The session check timed out.'),
}
_STOP = {2, 10, 11, 12, 13, 14, 21, 23, 24, 25}
_BUSY = 75


def _file():
    return run_state.STATE_DIR / 'login-recovery.json'


def _credential_version():
    from pathlib import Path
    default = Path.home() / '.config/aycf/wizz_credentials.enc'
    try:
        return Path(os.environ.get('AYCF_WIZZ_CREDENTIAL_FILE') or default).stat().st_mtime_ns
    except OSError:
        return 0


def _read_recovery():
    try:
        record = json.loads(_file().read_text(encoding='utf-8'))
        return {key: int(record.get(key, 0)) for key in (
            'code', 'attempts', 'updated_at', 'retry_at', 'credential_version')}
    except (OSError, ValueError, OverflowError, TypeError, AttributeError):
        return {}


def _save_recovery(record):
    path = _file()
    if not record:
        path.unlink(missing_ok=True)
        return
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(record), encoding='utf-8')
    tmp.chmod(0o600)
    tmp.replace(path)


def recovery_status(*, now=None):
    """Read-only explanation for the planner, supervisor and diagnostics."""
    record = _read_recovery()
    if not record:
        return {}
    code = record['code']
    if code in {10, 11, 14, 15, 16, 25} and record['credential_version'] != _credential_version():
        return {}
    now = int(time.time() if now is None else now)
    reason, message = _REASONS.get(code, ('temporary', 'Session renewal could not finish.'))
    if code == _BUSY and record['retry_at'] > now:
        reason, message = 'checking', 'Checking the Wizz session. Saved flights are still available.'
    manual = code in _STOP or (code in {15, 16} and record['attempts'] >= 2)
    if manual and code in {15, 16}:
        message += ' Automatic attempts have stopped. Check sign-in in Chrome.'
    waiting = manual or record['retry_at'] > now
    if not manual and reason != 'checking':
        if waiting and record['retry_at'] < 253402300800:
            from datetime import datetime, timezone
            due = datetime.fromtimestamp(record['retry_at'], timezone.utc).strftime('%d %b, %H:%M UTC')
            message += f' AYCF will try again on the next wake after {due}.'
        else:
            message += ' A retry is due on the next wake.'
    return {'reason': reason, 'message': message, 'manual': manual, 'waiting': waiting,
            'attempts': record['attempts'], 'updated_at': record['updated_at'],
            'retry_at': None if manual else record['retry_at'] or None, 'code': code}


def verified_import():
    """A new verified setup capture also resolves an initial setup pause."""
    with run_state.process_lock(run_state.STATE_DIR / 'login-recovery.lock') as acquired:
        if acquired:
            _save_recovery({})


def guarded_repair(start, *, manual=False, browser=False, changed=False):
    """Reserve before launch so process death or concurrent clicks cannot loop."""
    from subprocess import TimeoutExpired
    with run_state.process_lock(run_state.STATE_DIR / 'login-recovery.lock') as acquired:
        if not acquired:
            return _BUSY
        previous = recovery_status()
        if previous and previous['waiting'] and not manual:
            return previous['code']
        if not manual and os.environ.get('AYCF_AUTO_REFRESH_WIZZ_SESSION', 'true').lower() != 'true':
            return _BUSY
        before = _read_recovery() if previous else {}
        now = int(time.time())
        attempts = min(1000, max(0, before.get('attempts', 0)) + 1)
        record = dict(code=_BUSY, attempts=attempts, updated_at=now,
                      retry_at=now + max(900, refresh_timeout()), credential_version=_credential_version())
        # A failed manual import must never restart password retries.
        if not previous.get('manual'):
            _save_recovery(record)
        try:
            rc = start()
        except TimeoutExpired:
            rc = 124
        except OSError:
            rc = 125
        if rc == 0:
            _save_recovery({})
        elif rc in {5, 6, 18, 19}:
            # HTTP 418/429 have authoritative state. 18 means a healthy saved
            # session during a server error. An inconclusive wallet check
            # (19) leaves the previous guard intact. Neither submits a login.
            _save_recovery(before if rc != 18 else {})
        elif previous.get('manual') and rc not in _STOP and not (changed or browser):
            # A network failure during a one-off retry does not authorize
            # unattended password submissions after an explicit rejection.
            _save_recovery(before)
        else:
            if changed and rc not in _STOP:
                rc = 25
            if browser and rc not in _STOP:
                rc = 24
            delays = (900, 1800, 3600, 7200, 14400, 21600)
            delay = delays[min(attempts - 1, len(delays) - 1)]
            now = int(time.time())
            record.update(code=rc, updated_at=now, retry_at=0 if rc in _STOP else now + delay)
            _save_recovery(record)
        return rc
