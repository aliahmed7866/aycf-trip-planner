import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from termux import port_contract as ports, admin_hub as hub


def row(app, port):
    return dict(id=app, name=app, port=port, open_url=f'http://127.0.0.1:{port}',
                health_url=f'http://127.0.0.1:{port}/health')


def test_all_default_ports_are_dedicated_and_reserve_admin():
    assert len(set(ports.DEFAULTS.values())) == len(ports.DEFAULTS)
    assert 8079 not in ports.DEFAULTS.values()


def test_legacy_aycf_entrypoint_cannot_revive_off_planner(tmp_path):
    (tmp_path / 'planner.down').touch()
    result = subprocess.run([sys.executable, 'watch_app.py'],
                            cwd=Path(__file__).resolve().parents[1],
                            env={**os.environ, 'AYCF_STATE_DIR': str(tmp_path)},
                            capture_output=True, text=True, timeout=5)
    assert result.returncode == 0
    assert 'AYCF is off' in result.stdout


def test_saved_config_collision_and_wrong_open_link_are_reported(tmp_path):
    config = tmp_path / '.config/places/env'
    config.parent.mkdir(parents=True)
    config.write_text('export PLACES_PORT=8094\n')
    rows = [row('mediahub', 8084), row('places', 8084), row('notes', 8086), row('custom', 8079)]
    rows[2]['open_url'] = 'http://127.0.0.1:8083'
    result = ports.issues(rows, 8079, tmp_path, tmp_path / 'services', tmp_path / '.config/aycf')
    assert 'shared' in result['mediahub'] and 'shared' in result['places']
    assert 'open url' in result['notes']
    assert 'Admin Hub' in result['custom']


def test_repair_preserves_working_custom_ports_and_assigns_collision_once(tmp_path, monkeypatch):
    monkeypatch.setattr(ports, 'available', lambda p: p != 8084)
    rows = [row('mediahub', 8084), row('places', 8084), row('notes', 8122)]
    plan = ports.choose_ports(rows, 8079, lambda app, p: app['id'] == 'mediahub', tmp_path,
                             tmp_path / 'services', tmp_path / '.config/aycf')
    assert plan == dict(mediahub=8084, places=8094, notes=8122)
    for app in rows:
        app['port'] = plan[app['id']]
    assert ports.choose_ports(rows, 8079, lambda app, p: app['id'] == 'mediahub', tmp_path,
                              tmp_path / 'services', tmp_path / '.config/aycf') == plan


def test_config_repair_preserves_secret_and_data_assignments(tmp_path):
    path = tmp_path / '.config/mediahub/env'
    path.parent.mkdir(parents=True)
    original = 'export MEDIAHUB_PORT=8084 MEDIAHUB_DATA_DIR="/custom data"\nexport SECRET="keep me"\n'
    path.write_text(original)
    ports.write_saved_port('mediahub', 8093, tmp_path, tmp_path / 'services', tmp_path / '.config/aycf')
    values = ports.read_assignments(path)
    assert values['MEDIAHUB_PORT'] == '8093'
    assert values['MEDIAHUB_DATA_DIR'] == '/custom data'
    assert values['SECRET'] == 'keep me'
    assert path.with_name('env.before-hub-port-repair').read_text() == original
    after = path.read_text()
    ports.write_saved_port('mediahub', 8093, tmp_path, tmp_path / 'services', tmp_path / '.config/aycf')
    assert path.read_text() == after


def test_power_rejects_port_conflict_without_dispatching_start(monkeypatch):
    target = {**row('notes', 8083), 'port_conflict': 'Port 8083 is shared.'}
    monkeypatch.setattr(hub, '_find_app', lambda _: target)
    start = Mock()
    monkeypatch.setattr(hub, 'start_app', start)
    with pytest.raises(RuntimeError, match='shared'):
        hub.change_power(target, 'start')
    start.assert_not_called()


def test_start_clears_guard_before_supervisor_command_and_restores_on_failure(tmp_path, monkeypatch):
    directory = tmp_path / 'service'
    directory.mkdir()
    (directory / 'run').touch()
    marker = directory / 'down'
    marker.touch()
    monkeypatch.setattr(hub, '_service_dir', lambda _: directory)
    def start(*_):
        assert not marker.exists(), 'The guarded service would undo this Start.'
        raise RuntimeError('supervisor unavailable')
    monkeypatch.setattr(hub, '_send_service_action', start)
    with pytest.raises(RuntimeError, match='unavailable'):
        hub._service_action({'id': 'mediahub', 'service': 'mediahub'}, 'start')
    assert marker.exists()
