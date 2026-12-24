"""Local-only recovery checks with a real launcher and isolated phone settings."""
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import signal
import socket
import subprocess
import threading
from unittest.mock import Mock

import pytest

from termux import ensure_admin as recovery
from termux import service_health
from tests.test_rate_limit_status_ui import health_app


@pytest.fixture
def phone(tmp_path, monkeypatch):
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        port = str(s.getsockname()[1])
    config = tmp_path / 'config'
    config.mkdir()
    (config / 'env').write_text(f'export AYCF_ADMIN_PORT={port}\n')
    state = tmp_path / 'state'
    state.mkdir()
    (state / 'planner.down').touch()
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('AYCF_APP_DIR', str(recovery.ROOT))
    monkeypatch.setenv('PREFIX', str(tmp_path / 'prefix'))
    monkeypatch.setenv('AYCF_ADMIN_PORT', port)
    return state


def test_scheduler_recovers_with_planner_off_then_manual_hub_is_idempotent(phone):
    # Record only this fixture's PID and keep the real Flask server and advisory lock.
    config = Path(os.environ['AYCF_CONFIG_DIR']) / 'env'
    with config.open('a') as env:
        env.write('if [[ "$0" == *run-admin.sh ]]; then echo $$ >> "$AYCF_STATE_DIR/pids"; fi\n')
    del os.environ['AYCF_ADMIN_PORT']  # require both entrypoints to load config
    def run(*command):
        result = subprocess.run(['bash', *command], cwd=recovery.ROOT, timeout=30,
                                capture_output=True, text=True)
        assert result.returncode == 0, result.stderr + result.stdout
        return result.stdout
    pids = phone / 'pids'
    try:
        run('termux/morning-gate.sh')
        assert pids.exists(), (phone / 'logs/admin-recovery.log').read_text()
        secret = (phone / 'admin-flask-secret').read_bytes()
        assert 'Admin Hub ready at http://127.0.0.1:' in run('termux/aycf', 'hub')
        run('termux/morning-gate.sh')
        assert len(pids.read_text().splitlines()) == 1
        assert (phone / 'planner.down').exists()
        assert not (phone / 'logs/supervisor.log').exists()
        with (phone / 'deploy.flock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.kill(int(pids.read_text()), signal.SIGTERM)
        import time
        deadline = time.monotonic() + 5
        while recovery._has_owner(phone) and time.monotonic() < deadline:
            time.sleep(.05)
        run('termux/morning-gate.sh')
        assert len(pids.read_text().splitlines()) == 2
        assert (phone / 'admin-flask-secret').read_bytes() == secret
    finally:
        if pids.exists():
            for pid in pids.read_text().splitlines():
                try:
                    os.kill(int(pid), signal.SIGTERM)
                except ProcessLookupError:
                    pass


def test_recovery_respects_ownership_deploy_lock_and_requested_stop(phone, monkeypatch):
    launch = Mock(side_effect=AssertionError('Do not start a duplicate'))
    monkeypatch.setattr(recovery, '_launch', launch)
    with (phone / 'admin-web.lock').open('a') as owner:
        fcntl.flock(owner, fcntl.LOCK_EX)
        assert recovery.ensure(automatic=True)[0]
    with (phone / 'deploy.flock').open('a') as deploy:
        fcntl.flock(deploy, fcntl.LOCK_EX)
        assert not recovery.ensure()[0]
    service = Path(os.environ['PREFIX']) / 'var/service/aycf-admin'
    service.mkdir(parents=True)
    (service / 'down').touch()
    assert 'switched off' in recovery.ensure(automatic=True)[1]
    launch.assert_not_called()


def test_watch_catches_failure_and_backs_off_without_repeated_starts(phone, monkeypatch):
    sleep = Mock(side_effect=[None, None, None, StopIteration])
    monkeypatch.setattr(recovery.time, 'sleep', sleep)
    check = Mock(side_effect=[(False, 'busy'), (False, 'busy'), (True, 'ready')])
    monkeypatch.setattr(recovery, 'ensure', check)
    with pytest.raises(StopIteration):
        recovery.watch()
    assert [item.args[0] for item in sleep.call_args_list] == [30, 60, 120, 60]
    assert all(call.kwargs == {'automatic': True} for call in check.call_args_list)


def test_child_does_not_inherit_parent_service_or_deployment_descriptors(phone, monkeypatch):
    launch = Mock()
    monkeypatch.setattr(recovery.subprocess, 'Popen', launch)
    monkeypatch.setenv('AYCF_SERVICE_MANAGED', '1')
    monkeypatch.setenv('AYCF_WEB_PROCESS', 'true')
    recovery._launch(phone, None)
    kw = launch.call_args.kwargs
    assert 'AYCF_SERVICE_MANAGED' not in kw['env'] and 'AYCF_WEB_PROCESS' not in kw['env']
    assert kw['start_new_session'] and kw['close_fds']
    assert kw['env']['AYCF_HUB_ONLY'] == '1'


def test_unknown_port_and_redirect_are_left_alone(phone, monkeypatch):
    class Other(BaseHTTPRequestHandler):
        def do_GET(self):
            self.server.paths.append(self.path)
            self.send_response(self.server.code)
            self.send_header('Location', '/wrong')
            self.end_headers()
            self.wfile.write(b'{"ok":true,"service":"another"}')
    server = ThreadingHTTPServer(('127.0.0.1', int(os.environ['AYCF_ADMIN_PORT'])), Other)
    server.paths = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    launch = Mock(side_effect=AssertionError('Port already occupied'))
    monkeypatch.setattr(recovery, '_launch', launch)
    try:
        for code in [302, 200, 503]:
            server.code = code
            assert not recovery.ensure()[0]
        assert server.paths == ['/health'] * 3
        launch.assert_not_called()
    finally:
        server.shutdown()
        server.server_close()


def test_admin_probe_validates_port(monkeypatch):
    for invalid in ['0', '-1', '65536', '8079@other']:
        monkeypatch.setenv('AYCF_ADMIN_PORT', invalid)
        assert service_health.admin_probe()[0] == 'blocked'


def test_only_same_origin_local_action_can_bring_back_hub(phone, monkeypatch):
    client = health_app().test_client()
    ensure = Mock(return_value=(True, 'ready'))
    monkeypatch.setattr(recovery, 'ensure', ensure)
    url = '/system/start-hub'
    assert client.get(url).status_code == 405
    assert client.post(url).status_code == 403
    with client.session_transaction() as session:
        session['csrf_token'] = 'real-token'
    data = dict(csrf_token='real-token')
    assert client.post(url, data=data, headers={'Origin': 'https://other.example'}).status_code == 403
    assert client.post(url, data=data, environ_overrides={'REMOTE_ADDR': '192.0.2.1'}).status_code == 403
    ensure.assert_not_called()
    response = client.post(url, data=data)
    assert response.status_code == 303
    assert response.location == 'http://127.0.0.1:' + os.environ['AYCF_ADMIN_PORT'] + '/'
    ensure.assert_called_once_with()
    ensure.return_value = False, 'Port busy'
    assert client.post(url, data=data).location == '/system'


def test_interrupted_deploy_can_resume_managed_hub_without_enabling_planner(phone, monkeypatch):
    service = Path(os.environ['PREFIX']) / 'var/service/aycf-admin'
    service.mkdir(parents=True)
    (service / 'down').touch()
    (phone / 'deploy-pending').write_text('target')
    launch = Mock()
    probe = Mock(side_effect=[('missing', 'offline'), ('ready', 'verified')])
    monkeypatch.setattr(recovery, '_launch', launch)
    monkeypatch.setattr(recovery, 'admin_probe', probe)
    assert recovery.ensure(automatic=True) == (True, 'verified')
    launch.assert_called_once()
    assert (phone / 'planner.down').exists()
    assert (phone / 'deploy-pending').exists()
