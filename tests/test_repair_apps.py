"""Run the repair across eight isolated checkouts and real local HTTP servers."""
import importlib.util
import json
import os
from pathlib import Path
import shlex
import socket
import subprocess
import sys

from termux import admin_hub as hub


def test_repair_all_apps_dedicates_ports_and_preserves_off(tmp_path, monkeypatch):
    module_path = Path(__file__).resolve().parents[1] / 'termux/repair-apps.py'
    spec = importlib.util.spec_from_file_location('repair_apps', module_path)
    repair = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(repair)
    home = tmp_path / 'home'
    home.mkdir()
    state = home / '.local/share/aycf'
    config = home / '.config/aycf'
    config.mkdir(parents=True)
    rows = []
    for app_id in ('aycf', 'sunscape', 'expenses', 'mediahub', 'places', 'notes', 'muso', 'akhlaq'):
        root = home / ('checkout-' + app_id)
        (root / 'termux').mkdir(parents=True)
        for name in ('install.sh', 'install-service.sh', 'service.sh'):
            (root / 'termux' / name).write_text('#!/bin/sh\nexit 0\n')
        (root / '.venv/bin').mkdir(parents=True)
        python = root / '.venv/bin/python'
        python.write_text('#!/bin/sh\n[ "$2" != pip ] || exit 0\nexec ' + shlex.quote(sys.executable) + ' "$@"\n')
        python.chmod(0o700)
        identity = {'expenses': 'expense-manager', 'muso': 'Muso'}.get(app_id, app_id)
        prefix = hub.APP_PREFIXES[app_id]
        port_key = 'PORT' if app_id in ('aycf', 'sunscape', 'akhlaq') else prefix + '_PORT'
        (root / 'serve.py').write_text(f'''import os, json
from http.server import BaseHTTPRequestHandler, HTTPServer
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({{'ok': True, 'service': {identity!r}, 'app': {identity!r}}}).encode())
    def log_message(self, *_): pass
HTTPServer(('127.0.0.1', int(os.environ[{port_key!r}])) , Handler).serve_forever()
''')
        (root / 'server.mjs').write_text('// installer syntax check fixture\n')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        if app_id == 'places':
            port = rows[-1]['port']
        rows.append(dict(id=app_id, name=app_id, working_dir=str(root), port=port,
                         health_url=f'http://127.0.0.1:{port}/health', open_url=f'http://127.0.0.1:{port}',
                         health_service=identity, update_branch='main', start=['python', 'serve.py'],
                         process_script='serve.py'))
    app_root = home / 'checkout-aycf'
    (app_root / 'termux/apps.json.example').write_text(json.dumps({'apps': rows}))
    registry = config / 'apps.json'
    registry.write_text(json.dumps({'apps': rows}))
    for row in rows:
        root = Path(row['working_dir'])
        def git(*args):
            return subprocess.run(['git', '-C', str(root), *args], check=True, capture_output=True)
        git('init', '-b', 'main')
        git('add', '.')
        git('-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', 'commit', '-m', 'fixture')
        git('remote', 'add', 'origin', str(root))
        (root / 'user-data.keep').write_text('preserve my app data')
    monkeypatch.setattr(hub, 'HOME', home)
    monkeypatch.setattr(hub, 'APP_ROOT', app_root)
    monkeypatch.setattr(hub, 'CONFIG_DIR', config)
    monkeypatch.setattr(hub, 'REGISTRY_PATH', registry)
    monkeypatch.setattr(hub, 'STATE_DIR', state)
    monkeypatch.setattr(hub, 'LOG_DIR', state / 'logs')
    monkeypatch.setenv('PREFIX', str(home / 'prefix'))
    from termux import hub_services
    monkeypatch.setattr(hub_services, 'install', lambda: None)  # Native supervisors have separate runit integration coverage.
    monkeypatch.setattr(hub_services, 'install_akhlaq', lambda row: None)
    monkeypatch.setattr(sys, 'argv', ['repair-apps.py', '--apply'])
    off = {'aycf', 'notes', 'muso'}
    for row in rows:
        if row['id'] in off:
            flag = hub._off_file(row)
            flag.parent.mkdir(parents=True, exist_ok=True)
            flag.touch()
    try:
        assert repair.main() == 0
        current = hub._load_registry()
        assert len({row['port'] for row in current}) == 8
        assert all(not row.get('port_conflict') for row in current)
        for row in current:
            status = hub.app_status(row)
            assert status['state'] == ('stopped' if row['id'] in off else 'running'), status
            assert hub._off_file(row).exists() == (row['id'] in off)
            assert (Path(row['working_dir']) / 'user-data.keep').read_text() == 'preserve my app data'
    finally:
        for row in rows:
            hub.checkout_processes.terminate(lambda row=row: hub.checkout_processes.pids(row['working_dir'], ['serve.py']))
