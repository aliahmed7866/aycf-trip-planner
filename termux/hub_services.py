"""Give the Hub and planner dedicated runit supervisors on Termux."""
import fcntl
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys

if __package__:
    from . import admin_hub as hub
else:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from termux import admin_hub as hub

MARK = '# AYCF Hub managed service'
SERVICES = {'web': 'aycf-web', 'admin': 'aycf-admin'}


def _legacy_launcher(run, kind):
    """Recognize the old main-branch installer, not arbitrary user services."""
    try:
        lines = [shlex.split(line) for line in run.read_text().splitlines()
                 if line.strip() and not line.lstrip().startswith('#')]
    except (OSError, ValueError):
        return False
    # Some installed launchers explicitly export runit's default service root.
    # Accept only this known preamble; other commands/settings remain custom.
    if lines and lines[0] in (['export', 'SVDIR=$PREFIX/var/service'],
                              ['export', 'SVDIR=${PREFIX}/var/service']):
        lines = lines[1:]
    key = 'PORT' if kind == 'web' else 'AYCF_ADMIN_PORT'
    script = 'termux/run-web.py' if kind == 'web' else 'termux/admin_hub.py'
    return (len(lines) == 6 and lines[0] == ['exec', '2>&1']
            and lines[1] == ['cd', str(hub.APP_ROOT)]
            and lines[2] == [f'ENV_FILE={hub.CONFIG_DIR / "env"}']
            and lines[3] == ['[', '-f', '$ENV_FILE', ']', '&&', '.', '$ENV_FILE']
            and len(lines[4]) == 2 and lines[4][0] == 'export'
            and bool(re.fullmatch(rf'{key}=\$\{{{key}:-\d+\}}', lines[4][1]))
            and lines[5] == ['exec', str(hub.APP_ROOT / '.venv/bin/python'), script])


def _ours(run, kind):
    return run.is_file() and (MARK in run.read_text() or _legacy_launcher(run, kind))


def _hold_down(directory):
    (directory / 'down').touch()
    probe = subprocess.run(['sv', 'status', str(directory)], capture_output=True)
    if not probe.returncode:
        subprocess.run(['sv', '-w', '10', 'down', str(directory)], check=True)


def _retire_legacy_web():
    # Earlier handoffs leave this service installed but down. Never let it
    # compete with aycf-web when an old runsv process or boot hook returns.
    directory = hub._service_dir('aycf')
    if _legacy_launcher(directory / 'run', 'web'):
        backup = directory / 'run.before-hub-migration'
        if not backup.exists():
            shutil.copy2(directory / 'run', backup)
        _hold_down(directory)
        temp = directory / 'run.new'
        temp.write_text(f'#!{os.environ["PREFIX"]}/bin/bash\n# AYCF legacy service retired\n'
                        f'sv down {shlex.quote(str(directory))}\nexit 0\n')
        temp.chmod(0o700)
        temp.replace(directory / 'run')


def _configure(kind):
    directory = hub._service_dir(SERVICES[kind])
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / '.control.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        _write_service(kind, directory)


def _write_service(kind, directory):
    run = directory / 'run'
    if run.exists() and not _ours(run, kind):
        raise RuntimeError(f'{SERVICES[kind]} has a custom launcher; left it unchanged.')
    if run.exists() and MARK not in run.read_text():
        backup = directory / 'run.before-hub-migration'
        if not backup.exists():
            shutil.copy2(run, backup)
        print(f'Migrating legacy {SERVICES[kind]}; original launcher saved at {backup}', flush=True)
    _hold_down(directory)
    scripts = hub.checkout_processes.WEB if kind == 'web' else hub.checkout_processes.ADMIN
    hub.checkout_processes.terminate(lambda: hub.checkout_processes.pids(hub.APP_ROOT, scripts))
    hub.LOG_DIR.mkdir(parents=True, exist_ok=True)
    lines = [f'#!{os.environ["PREFIX"]}/bin/bash', MARK]
    if kind == 'web':
        lines.append(f'[ ! -e {shlex.quote(str(hub.STATE_DIR / "planner.down"))} ] || {{ sv down {shlex.quote(str(directory))}; exit 0; }}')
    command = ['env', 'AYCF_SERVICE_MANAGED=1', f'AYCF_APP_DIR={hub.APP_ROOT}', f'AYCF_STATE_DIR={hub.STATE_DIR}',
               f'AYCF_CONFIG_DIR={hub.CONFIG_DIR}', 'bash', str(hub.APP_ROOT / 'termux' / f'run-{kind}.sh')]
    lines.append('exec ' + shlex.join(command) + ' >>' + shlex.quote(str(hub.LOG_DIR / f'{kind}.log')) + ' 2>&1')
    temp = directory / 'run.new'
    temp.write_text('\n'.join(lines) + '\n')
    temp.chmod(0o700)
    temp.replace(run)


def install_akhlaq(app):
    """Replace the Hub's historical background launch with one owned service."""
    if not os.environ.get('PREFIX'):
        return
    directory = hub._service_dir('akhlaq-hub')
    run = directory / 'run'
    if run.exists() and MARK not in run.read_text():
        raise RuntimeError('akhlaq-hub has a custom launcher; left it unchanged.')
    directory.mkdir(parents=True, exist_ok=True)
    (directory / 'down').touch()
    probe = subprocess.run(['sv', 'status', str(directory)], capture_output=True)
    if not probe.returncode:
        subprocess.run(['sv', '-w', '10', 'down', str(directory)], check=True)
    off = hub.update_path('akhlaq').with_suffix('.off')
    command = hub._expand_parts(app.get('start'))
    if not command:
        raise RuntimeError('Akhlaq has no start command; existing files preserved.')
    lines = [f'#!{os.environ["PREFIX"]}/bin/bash', MARK,
             f'[ ! -e {shlex.quote(str(off))} ] && [ ! -e {shlex.quote(str(directory / "down"))} ] || {{ sv down {shlex.quote(str(directory))}; exit 0; }}',
             'cd ' + shlex.quote(app['working_dir']) + ' || exit 1',
             'exec ' + shlex.join(['env', f'AYCF_STATE_DIR={hub.STATE_DIR}', f'PORT={app["port"]}', *command]) +
             ' >>' + shlex.quote(str(hub.LOG_DIR / 'admin-akhlaq.log')) + ' 2>&1']
    temp = directory / 'run.new'
    temp.write_text('\n'.join(lines) + '\n')
    temp.chmod(0o700)
    temp.replace(run)
    hub._recover_supervisor('akhlaq-hub')


def stop_for_update(kinds=()):
    """Hold our native services down while checkout processes are replaced."""
    selected = set(kinds or SERVICES)
    if selected.difference(SERVICES):
        raise ValueError('Unknown AYCF service')
    # Validate every target before stopping a working server. A custom service
    # must not be discovered only after checkout process cleanup has killed it.
    for kind, service in SERVICES.items():
        run = hub._service_dir(service) / 'run'
        if run.exists() and not _ours(run, kind):
            raise RuntimeError(f'{service} has a custom launcher; left it unchanged.')
    if 'web' in selected:
        _retire_legacy_web()
    for kind, service in SERVICES.items():
        if kind not in selected:
            continue
        directory = hub._service_dir(service)
        run = directory / 'run'
        if not _ours(run, kind):
            continue
        _hold_down(directory)


def start(kind):
    service = SERVICES[kind]
    directory = hub._service_dir(service)
    if MARK not in (directory / 'run').read_text():
        if not _legacy_launcher(directory / 'run', kind):
            raise RuntimeError(f'{service} belongs to another launcher; preserved it.')
        _configure(kind)
    probe = subprocess.run(['sv', 'status', str(directory)], capture_output=True, text=True)
    if probe.returncode or not probe.stdout.startswith(('run:', 'down:')):
        hub._recover_supervisor(service)
    if kind == 'web' and (hub.STATE_DIR / 'planner.down').exists():
        (directory / 'down').touch()
        subprocess.run(['sv', '-w', '10', 'down', str(directory)], check=True)
    else:
        (directory / 'down').unlink(missing_ok=True)
        subprocess.run(['sv', '-w', '10', 'up', str(directory)], check=True)


def install():
    prefix = os.environ.get('PREFIX')
    if not prefix:
        return  # Linux tests and non-Termux installations retain their launchers.
    if not shutil.which('runsv') or not shutil.which('sv'):
        subprocess.run(['pkg', 'install', '-y', 'termux-services'], check=True)
    for kind, service in SERVICES.items():
        directory = hub._service_dir(service)
        run = directory / 'run'
        if run.exists() and not _ours(run, kind):
            raise RuntimeError(f'{service} has a custom launcher; left it unchanged.')
    _retire_legacy_web()
    for kind, service in SERVICES.items():
        _configure(kind)
        start(kind)


if __name__ == '__main__':
    if sys.argv[1:] == ['install']:
        install()
    elif sys.argv[1:2] == ['stop-for-update']:
        stop_for_update(sys.argv[2:])
    else:
        start(sys.argv[1])
