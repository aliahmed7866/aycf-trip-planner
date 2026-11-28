import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
from urllib.request import urlopen

import pytest
from termux import admin_hub as hub, hub_services


def legacy_run(root, config, kind, port):
    key = 'PORT' if kind == 'web' else 'AYCF_ADMIN_PORT'
    script = 'termux/run-web.py' if kind == 'web' else 'termux/admin_hub.py'
    return (f'#!/bin/bash\nexec 2>&1\ncd "{root}"\nENV_FILE="{config / "env"}"\n'
            '[ -f "$ENV_FILE" ] && . "$ENV_FILE"\n'
            f'export {key}="${{{key}:-{port}}}"\n'
            f'exec "{root}/.venv/bin/python" {script}\n')


def test_only_recognizes_the_known_installer_for_this_checkout(tmp_path, monkeypatch):
    monkeypatch.setattr(hub, 'APP_ROOT', tmp_path / 'checkout')
    monkeypatch.setattr(hub, 'CONFIG_DIR', tmp_path / 'config')
    run = tmp_path / 'run'
    original = legacy_run(hub.APP_ROOT, hub.CONFIG_DIR, 'admin', 8079)
    run.write_text(original)
    assert hub_services._legacy_launcher(run, 'admin')
    assert not hub_services._legacy_launcher(run, 'web')
    for custom in (original + 'echo custom\n', original.replace(str(hub.APP_ROOT), '/other/checkout'),
                   '#!/bin/sh\nexec python custom-admin.py\n'):
        run.write_text(custom)
        assert not hub_services._legacy_launcher(run, 'admin')


def test_reported_phone_launcher_with_svdir(tmp_path, monkeypatch):
    monkeypatch.setattr(hub, 'APP_ROOT', Path('/data/data/com.termux/files/home/aycf-trip-planner'))
    monkeypatch.setattr(hub, 'CONFIG_DIR', Path('/data/data/com.termux/files/home/.config/aycf'))
    run = tmp_path / 'run'
    original = (Path(__file__).parent / 'fixtures/legacy-admin-svdir.run').read_text()
    run.write_text(original)
    assert hub_services._legacy_launcher(run, 'admin')
    run.write_text(original.replace('$PREFIX/var/service', '/other/services'))
    assert not hub_services._legacy_launcher(run, 'admin')
    run.write_text(original.replace('export SVDIR=', 'export CUSTOM='))
    assert not hub_services._legacy_launcher(run, 'admin')


def test_migration_preserves_unrecognized_launcher(tmp_path, monkeypatch):
    monkeypatch.setenv('PREFIX', str(tmp_path))
    directory = hub._service_dir('aycf-admin')
    directory.mkdir(parents=True)
    original = '#!/bin/sh\nexec python custom-admin.py\n'
    (directory / 'run').write_text(original)
    with pytest.raises(RuntimeError, match='custom launcher'):
        hub_services._configure('admin')
    assert (directory / 'run').read_text() == original
    assert not (directory / 'down').exists()
    assert not (directory / 'run.before-hub-migration').exists()
    web = hub._service_dir('aycf-web')
    web.mkdir(parents=True)
    (web / 'run').write_text('#!/bin/sh\n' + hub_services.MARK + '\n')
    with pytest.raises(RuntimeError, match='custom launcher'):
        hub_services.stop_for_update()
    assert not (web / 'down').exists()  # Fail before interrupting any server.
    assert not (directory / 'down').exists()


@pytest.mark.skipif(not shutil.which('runsv') or not shutil.which('sv'), reason='runit required')
@pytest.mark.parametrize('legacy', [False, True])
def test_hub_and_planner_recover_and_respect_off(tmp_path, monkeypatch, legacy):
    prefix = tmp_path / 'prefix'
    (prefix / 'bin').mkdir(parents=True)
    (prefix / 'bin/bash').symlink_to(shutil.which('bash'))
    root = tmp_path / 'checkout'
    (root / 'termux').mkdir(parents=True)
    state = tmp_path / 'state'
    logs = state / 'logs'
    logs.mkdir(parents=True)
    ports = []
    for _ in range(2):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            ports.append(sock.getsockname()[1])
    for kind, port, identity in zip(('web', 'admin'), ports, ('aycf', 'aycf-admin')):
        name = 'watch_app.py' if kind == 'web' else 'termux/admin_hub.py'
        (root / name).write_text(f'''import os, json
from http.server import HTTPServer, BaseHTTPRequestHandler
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({{'service': {identity!r}, 'ok': True, 'pid': os.getpid()}}).encode())
    def log_message(self, *_): pass
HTTPServer(('127.0.0.1', {port}), Handler).serve_forever()
''')
        (root / 'termux' / f'run-{kind}.sh').write_text('#!/bin/sh\nexec ' + shlex.join([sys.executable, str(root / name)]) + '\n')
    monkeypatch.setenv('PREFIX', str(prefix))
    monkeypatch.setattr(hub, 'APP_ROOT', root)
    monkeypatch.setattr(hub, 'STATE_DIR', state)
    monkeypatch.setattr(hub, 'CONFIG_DIR', tmp_path / 'config')
    monkeypatch.setattr(hub, 'LOG_DIR', logs)
    target = dict(id='aycf', name='AYCF', service='aycf-web', working_dir=str(root), port=ports[0],
                  health_url=f'http://127.0.0.1:{ports[0]}/health')
    monkeypatch.setattr(hub, '_find_app', lambda _: target)
    def health(port):
        try:
            with urlopen(f'http://127.0.0.1:{port}/health', timeout=.3) as response:
                return json.load(response)
        except OSError:
            return None
    def wait(check):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            value = check()
            if value:
                return value
            time.sleep(.1)
        raise AssertionError('Service did not reach the expected state')
    supervisors = []
    try:
        if legacy:
            (root / '.venv/bin').mkdir(parents=True)
            (root / '.venv/bin/python').symlink_to(sys.executable)
            shutil.copy2(root / 'watch_app.py', root / 'termux/run-web.py')
            for kind, service, port in zip(('web', 'admin'), ('aycf', 'aycf-admin'), ports):
                directory = hub._service_dir(service)
                directory.mkdir(parents=True)
                run = directory / 'run'
                run.write_text(legacy_run(root, hub.CONFIG_DIR, kind, port))
                run.chmod(0o700)
                supervisors.append(subprocess.Popen(['runsv', str(directory)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            wait(lambda: health(ports[0]) and health(ports[1]))
        hub_services.install()
        if legacy:
            for service in ('aycf', 'aycf-admin'):
                assert (hub._service_dir(service) / 'run.before-hub-migration').exists()
            assert (hub._service_dir('aycf') / 'down').exists()
        before = wait(lambda: health(ports[0]))['pid']
        wait(lambda: health(ports[1]))
        os.kill(before, signal.SIGKILL)
        wait(lambda: health(ports[0]) and health(ports[0])['pid'] != before)
        hub.change_power(target, 'stop')
        assert not health(ports[0])
        assert health(ports[1])  # Hub stays available while planner is Off.
        subprocess.run(['sv', 'up', str(hub._service_dir('aycf-web'))], check=True, capture_output=True)
        wait(lambda: subprocess.check_output(['sv', 'status', str(hub._service_dir('aycf-web'))], text=True).startswith('down:'))
        assert not health(ports[0])
        hub.change_power(target, 'start')
        assert health(ports[0])
        # Updaters pause runit before replacing servers, so it cannot respawn
        # the old process during checkout cleanup.
        hub_services.stop_for_update()
        assert not health(ports[0])
        assert not health(ports[1])
        hub_services.start('web')
        hub_services.start('admin')
        wait(lambda: health(ports[0]) and health(ports[1]))
    finally:
        for service in (*hub_services.SERVICES.values(), 'aycf'):
            path = str(hub._service_dir(service))
            subprocess.run(['sv', '-w', '5', 'down', path], capture_output=True, timeout=8)
            subprocess.run(['sv', '-w', '5', 'shutdown', path], capture_output=True, timeout=8)
        for supervisor in supervisors:
            supervisor.wait(timeout=5)


@pytest.mark.skipif(not shutil.which('runsv') or not shutil.which('sv'), reason='runit required')
def test_akhlaq_migration_preserves_off_and_recovers_crashes(tmp_path, monkeypatch):
    prefix = tmp_path / 'prefix'
    (prefix / 'bin').mkdir(parents=True)
    (prefix / 'bin/bash').symlink_to(shutil.which('bash'))
    root = tmp_path / 'Akhlaq'
    root.mkdir()
    state = tmp_path / 'state'
    logs = state / 'logs'
    logs.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    (root / 'server.mjs').write_text('''import os, json
from http.server import HTTPServer, BaseHTTPRequestHandler
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({'service': 'akhlaq', 'ok': True, 'pid': os.getpid()}).encode())
    def log_message(self, *_): pass
HTTPServer(('127.0.0.1', int(os.environ['PORT'])), Handler).serve_forever()
''')
    monkeypatch.setenv('PREFIX', str(prefix))
    monkeypatch.setattr(hub, 'STATE_DIR', state)
    monkeypatch.setattr(hub, 'LOG_DIR', logs)
    target = dict(id='akhlaq', name='Akhlaq', service='akhlaq-hub', working_dir=str(root),
                  port=port, health_url=f'http://127.0.0.1:{port}/health',
                  start=['python', 'server.mjs'], process_script='server.mjs')
    monkeypatch.setattr(hub, '_find_app', lambda _: target)
    off = hub._off_file(target)
    off.parent.mkdir(parents=True, exist_ok=True)
    off.touch()
    directory = hub._service_dir('akhlaq-hub')
    try:
        hub_services.install_akhlaq(target)
        assert hub.app_status(target)['state'] == 'stopped'
        hub.change_power(target, 'start')
        with urlopen(target['health_url'], timeout=1) as response:
            before = json.load(response)['pid']
        os.kill(before, signal.SIGKILL)
        assert hub.wait_for_control(target, 'start')[0]
        with urlopen(target['health_url'], timeout=1) as response:
            assert json.load(response)['pid'] != before
        hub.change_power(target, 'stop')
        hub_services.install_akhlaq(target)
        assert hub.app_status(target)['state'] == 'stopped'
        assert off.exists()
        subprocess.run(['sv', 'up', str(directory)], check=True, capture_output=True)
        assert hub.wait_for_control(target, 'stop')[0]
    finally:
        subprocess.run(['sv', '-w', '5', 'down', str(directory)], capture_output=True, timeout=8)
        subprocess.run(['sv', 'exit', str(directory)], capture_output=True, timeout=5)
