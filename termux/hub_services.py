"""Give the Hub and planner dedicated runit supervisors on Termux."""
import os
from pathlib import Path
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


def stop_for_update():
    """Hold our native services down while checkout processes are replaced."""
    for service in SERVICES.values():
        directory = hub._service_dir(service)
        run = directory / 'run'
        if not run.exists() or MARK not in run.read_text():
            continue
        (directory / 'down').touch()
        probe = subprocess.run(['sv', 'status', str(directory)], capture_output=True)
        if not probe.returncode:
            subprocess.run(['sv', '-w', '10', 'down', str(directory)], check=True)


def start(kind):
    service = SERVICES[kind]
    directory = hub._service_dir(service)
    if MARK not in (directory / 'run').read_text():
        raise RuntimeError(f'{service} belongs to another launcher; preserved it.')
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
        if run.exists() and MARK not in run.read_text():
            raise RuntimeError(f'{service} has a custom launcher; left it unchanged.')
    for kind, service in SERVICES.items():
        directory = hub._service_dir(service)
        directory.mkdir(parents=True, exist_ok=True)
        (directory / 'down').touch()
        probe = subprocess.run(['sv', 'status', str(directory)], capture_output=True)
        if not probe.returncode:
            subprocess.run(['sv', '-w', '10', 'down', str(directory)], check=True)
        scripts = hub.checkout_processes.WEB if kind == 'web' else hub.checkout_processes.ADMIN
        hub.checkout_processes.terminate(lambda: hub.checkout_processes.pids(hub.APP_ROOT, scripts))
        lines = [f'#!{prefix}/bin/bash', MARK]
        if kind == 'web':
            lines.append(f'[ ! -e {shlex.quote(str(hub.STATE_DIR / "planner.down"))} ] || {{ sv down {shlex.quote(str(directory))}; exit 0; }}')
        command = ['env', 'AYCF_SERVICE_MANAGED=1', f'AYCF_APP_DIR={hub.APP_ROOT}', f'AYCF_STATE_DIR={hub.STATE_DIR}',
                   f'AYCF_CONFIG_DIR={hub.CONFIG_DIR}', 'bash', str(hub.APP_ROOT / 'termux' / f'run-{kind}.sh')]
        lines.append('exec ' + shlex.join(command) + ' >>' + shlex.quote(str(hub.LOG_DIR / f'{kind}.log')) + ' 2>&1')
        temp = directory / 'run.new'
        temp.write_text('\n'.join(lines) + '\n')
        temp.chmod(0o700)
        temp.replace(directory / 'run')
        start(kind)


if __name__ == '__main__':
    if sys.argv[1:] == ['install']:
        install()
    elif sys.argv[1:] == ['stop-for-update']:
        stop_for_update()
    else:
        start(sys.argv[1])
