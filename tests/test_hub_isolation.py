"""Cross-app coordination, owner checks and read-only status refreshes."""
from contextlib import ExitStack
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import Mock

import pytest
from termux import admin_hub as hub


@pytest.fixture
def home(monkeypatch, tmp_path):
    monkeypatch.setenv('PREFIX', str(tmp_path / 'prefix'))
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setattr(hub, 'HOME', tmp_path)
    monkeypatch.setattr(hub, 'APP_ROOT', Path(__file__).resolve().parents[1])
    monkeypatch.setattr(hub, 'STATE_DIR', tmp_path / 'state')
    monkeypatch.setattr(hub, 'LOG_DIR', tmp_path / 'state/logs')
    monkeypatch.setattr(hub, 'REGISTRY_PATH', tmp_path / 'apps.json')
    monkeypatch.setattr(hub, 'CONFIG_DIR', tmp_path / '.config/aycf')
    monkeypatch.setattr(hub, '_trusted_local_request', lambda: True)
    return tmp_path


def test_second_app_cannot_change_while_detached_worker_holds_locks(home, monkeypatch):
    launched = []
    spawn = subprocess.Popen

    def detached(command, **kw):
        # Same file descriptors and detached lifetime as hub_update.py.
        launched.append(spawn([sys.executable, '-c', 'import time; time.sleep(30)'], **kw))
        return launched[-1]

    monkeypatch.setattr(subprocess, 'Popen', detached)
    try:
        hub.start_update(dict(id='notes', update_ready=True))
        with pytest.raises(RuntimeError, match='Another app'):
            hub.start_update(dict(id='expenses', update_ready=True))
        with pytest.raises(RuntimeError, match='Another app'):
            with hub.runtime_action('mediahub'):
                pytest.fail('Overlapping power action')
        assert hub.update_status('notes')['state'] == 'queued'
        assert not hub.update_path('expenses').exists()
        assert len(launched) == 1
    finally:
        for worker in launched:
            worker.kill()
            worker.wait(timeout=5)
    assert hub.update_status('notes')['state'] == 'error'
    with hub.runtime_action('mediahub'):
        with pytest.raises(RuntimeError, match='already running'):
            with hub.runtime_actions(['notes', 'mediahub']):
                pytest.fail('Partial restart')
    with hub.runtime_actions(['notes', 'mediahub']):
        with (hub.STATE_DIR / 'deploy.flock').open('a') as lock:
            with pytest.raises(BlockingIOError):
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_saved_ports_are_used_without_modifying_registry(home, monkeypatch):
    for app, key, port in [('places', 'PLACES_PORT', 8094), ('mediahub', 'MEDIAHUB_PORT', 8084)]:
        folder = home / '.config' / app
        folder.mkdir(parents=True)
        (folder / 'env').write_text(f'export {key}={port}\n')
    rows = [{'id': 'mediahub', 'name': 'Media Hub', 'port': 8084},
            {'id': 'places', 'name': 'Places', 'port': 8084}]
    saved = json.dumps({'apps': rows})
    hub.REGISTRY_PATH.write_text(saved)
    assert hub._find_app('places')['health_url'] == 'http://127.0.0.1:8094/health'
    assert hub._find_app('mediahub')['port'] == 8084
    assert hub.REGISTRY_PATH.read_text() == saved
    monkeypatch.setenv('PORT', '8080')
    monkeypatch.setenv('AYCF_SERVICE_MANAGED', '1')
    env = hub.app_environment(hub._find_app('mediahub'))
    assert 'PORT' not in env and 'AYCF_SERVICE_MANAGED' not in env
    assert env['MEDIAHUB_PORT'] == '8084'


@pytest.mark.parametrize('service', ['aycf-admin', 'mediahub', 'alias', 'mediahub-deploy', '../aycf-admin'])
def test_other_apps_cannot_control_reserved_services(home, service):
    admin = hub._service_dir('aycf-admin')
    admin.mkdir(parents=True)
    (admin / 'run').touch()
    hub._service_dir('alias').symlink_to(admin, target_is_directory=True)
    row = dict(id='custom', name='Custom', working_dir=str(home / 'custom'), service=service)
    hub.REGISTRY_PATH.write_text(json.dumps({'apps': [row]}))
    target = hub._find_app('custom')
    with pytest.raises(RuntimeError, match='another app'):
        hub.change_power(target, 'stop')
    assert not (admin / 'down').exists()


@pytest.mark.parametrize('kind', ['checkout', 'service'])
def test_shared_custom_targets_are_flagged_on_both_cards(home, kind):
    rows = []
    for name in ['first', 'second']:
        folder = home / ('same' if kind == 'checkout' else name)
        folder.mkdir(exist_ok=True)
        rows.append(dict(id=name, name=name, working_dir=str(folder),
                         service='same' if kind == 'service' else name))
    hub._check_ownership(rows)
    for row in rows:
        with pytest.raises(RuntimeError, match='Shared ' + kind):
            hub.verify_owner(row)


def test_nine_app_refresh_and_power_are_scoped_to_the_selected_service(home, monkeypatch):
    # Simulate live runit status files, including the supervisor's open FIFO.
    rows = []
    status = {}
    calls = []
    with ExitStack() as stack:
        for index in range(9):
            name = f'app{index}'
            root = home / name
            git = root / '.git'
            (git / 'refs/heads').mkdir(parents=True)
            (git / 'HEAD').write_text('ref: refs/heads/main\n')
            (git / 'refs/heads/main').write_text('a' * 40 + '\n')
            service = hub._service_dir(name)
            path = service / 'supervise'
            path.mkdir(parents=True)
            (service / 'run').touch()
            os.mkfifo(path / 'ok')
            fd = os.open(path / 'ok', os.O_RDONLY | os.O_NONBLOCK)
            stack.callback(os.close, fd)
            status[name] = path / 'status'
            rows.append(dict(id=name, name=name, working_dir=str(root), service=name,
                             actions=[], update_ready=True, update_branch='main'))

        def record(name, pid):
            data = bytearray(20)
            data[12:16] = pid.to_bytes(4, 'little')
            data[19] = 1 if pid else 0
            status[name].write_bytes(data)

        def dispatch(app, action, verb, service, managed):
            assert managed and service == app['id']
            calls.append((service, verb))
            record(service, 0 if verb == 'down' else 500 + len(calls))
            return True

        for i, name in enumerate(status):
            record(name, 100 + i)
        original = {key: path.read_bytes() for key, path in status.items()}
        monkeypatch.setattr(hub, '_load_registry', lambda: [dict(row) for row in rows])
        monkeypatch.setattr(hub, '_dispatch_service', dispatch)
        monkeypatch.setattr(hub, '_app_health', lambda row: (bool(status[row['id']].read_bytes()[19]), 'checked'))
        monkeypatch.setattr(subprocess, 'Popen', Mock(side_effect=AssertionError('Unexpected subprocess')))
        client = hub.create_app().test_client()
        url = '/workspace-status?section=manage'
        snapshot = client.get(url).get_json()
        assert snapshot['totals']['running'] == 9 and 'aaaaaaaaaa' in snapshot['cards']
        assert client.get('/manage').status_code == client.get('/').status_code == 200
        assert calls == []
        for action, count in [('stop', 8), ('start', 9), ('restart', 9)]:
            response = client.post('/apps/app3/' + action, data={'csrf_token': snapshot['csrf']})
            assert response.status_code == 302
            assert client.get(url).get_json()['totals']['running'] == count
            for key, path in status.items():
                if key != 'app3':
                    assert path.read_bytes() == original[key]
                    assert not (hub._service_dir(key) / 'down').exists()
        assert calls == [('app3', 'down'), ('app3', 'up'), ('app3', 'restart')]
    # The same file is stale after its supervisor goes away.
    monkeypatch.setattr(subprocess, 'run', Mock(return_value=subprocess.CompletedProcess([], 1, '', 'no runsv')))
    with pytest.raises(RuntimeError, match='no runsv'):
        hub.supervisor_status('app3')


def test_next_app_can_start_immediately_when_success_is_visible(home, monkeypatch):
    from termux import hub_update
    monkeypatch.setitem(sys.modules, 'admin_hub', hub)
    monkeypatch.setattr(hub_update, 'update', lambda *args: ('success', 'done'))
    original = hub_update.save
    events = []

    def save(path, state, message):
        original(path, state, message)
        if state == 'success':
            # Make the request before handler return or Python shutdown.
            with hub.runtime_action('expenses'):
                events.append('next app')
            with pytest.raises(RuntimeError, match='already running'):
                with hub.runtime_action('notes'):
                    pytest.fail('Receipt is still being published')

    monkeypatch.setattr(hub_update, 'save', save)
    with hub.runtime_action('notes', update=True) as descriptors:
        fds = [os.dup(fd) for fd in descriptors]
    monkeypatch.setattr(sys, 'argv', ['hub_update.py', 'notes', *map(str, fds)])
    hub_update.main()
    assert events == ['next app']
    with hub.runtime_action('notes'):
        assert hub.update_status('notes')['state'] == 'success'
