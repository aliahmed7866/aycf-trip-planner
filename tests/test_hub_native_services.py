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


@pytest.mark.skipif(not shutil.which('runsv') or not shutil.which('sv'), reason='runit required')
def test_hub_and_planner_recover_and_respect_off(tmp_path, monkeypatch):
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
    try:
        hub_services.install()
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
        for service in hub_services.SERVICES.values():
            path = str(hub._service_dir(service))
            subprocess.run(['sv', '-w', '5', 'down', path], capture_output=True, timeout=8)
            subprocess.run(['sv', 'exit', path], capture_output=True, timeout=5)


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
