"""Restore the local Admin Hub independently of Git, scans and Wizz."""
import argparse
import fcntl
import os
from pathlib import Path
import subprocess
import time

if __package__:
    from .service_health import admin_probe
else:
    from service_health import admin_probe


ROOT = Path(__file__).resolve().parent.parent


def _acquire(file):
    try:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False


def _state():
    return Path(os.environ.get('AYCF_STATE_DIR', Path.home() / '.local/share/aycf'))


def _has_owner(state):
    # run-admin.sh holds this descriptor for the life of the server.
    with (state / 'admin-web.lock').open('a') as owner:
        return not _acquire(owner)


def _launch(state, log):
    env = os.environ.copy()
    # A planner running under runit must not bypass the Hub's own supervisor.
    env.pop('AYCF_SERVICE_MANAGED', None)
    env.pop('AYCF_WEB_PROCESS', None)
    env['AYCF_APP_DIR'] = str(ROOT)
    env['AYCF_STATE_DIR'] = str(state)
    env['AYCF_HUB_ONLY'] = '1'
    return subprocess.Popen(
        ['bash', str(ROOT / 'termux/run-admin.sh')], cwd=ROOT, env=env,
        stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
        start_new_session=True, close_fds=True)


def _ensure(automatic):
    state = _state()
    state.mkdir(parents=True, exist_ok=True)
    with (state / 'deploy.flock').open('a') as lock:
        if not _acquire(lock):
            return False, 'An update or Hub start is in progress. Try again shortly.'
        if automatic and _has_owner(state):
            return True, 'Admin Hub is already running or starting.'
        status, detail = admin_probe()
        if status != 'missing':
            return status == 'ready', detail
        prefix = os.environ.get('PREFIX')
        if automatic and prefix and (Path(prefix) / 'var/service/aycf-admin/down').exists():
            if not (state / 'deploy-pending').exists():
                return True, 'Admin Hub is switched off.'
        config = Path(os.environ.get('AYCF_CONFIG_DIR', Path.home() / '.config/aycf'))
        if not (config / 'env').is_file():
            return False, 'AYCF setup is missing its private environment file.'
        logs = state / 'logs'
        logs.mkdir(exist_ok=True)
        child = None
        if not _has_owner(state):
            with (logs / 'admin.log').open('ab') as log:
                log.write(time.strftime('\n[%Y-%m-%d %H:%M:%S] Starting Admin Hub\n').encode())
                log.flush()
                child = _launch(state, log)
        # runit hands off to its own process. A zero exit is not proof of readiness.
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            time.sleep(0.4)
            status, detail = admin_probe()
            if status == 'ready':
                return True, detail
            if child and child.poll() not in (None, 0):
                break
        return False, f'{detail} Check the local logs/admin.log file.'


def ensure(automatic=False):
    try:
        return _ensure(automatic)
    except OSError as exc:
        return False, f'Unable to start Admin Hub ({type(exc).__name__}). Check Termux storage and permissions.'


def watch():
    """Lightweight local check inside the planner. No extra daemon or wake lock."""
    delay = 30
    while True:
        time.sleep(delay)
        ok, detail = ensure(automatic=True)
        if not ok:
            print(f'[Admin Hub] {detail}', flush=True)
        delay = 60 if ok else min(900, max(60, delay * 2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--automatic', action='store_true')
    args = parser.parse_args()
    ok, message = ensure(automatic=args.automatic)
    if not ok or not args.automatic:
        print(message)
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
