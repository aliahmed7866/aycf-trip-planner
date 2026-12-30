from datetime import datetime, timezone
import json
from pathlib import Path
import re
from unittest.mock import Mock

from flask import Flask
import pytest

from termux import admin_hub, health_ui, run_state

NOW = datetime(2026, 9, 17, 12, tzinfo=timezone.utc).timestamp()


@pytest.fixture
def state(monkeypatch):
    scan = {'state': 'rate_limited', 'http_status': 429, 'updated_at': NOW,
            'retry_at': '2026-09-17T12:30:00+00:00', 'cooldown_until': NOW + 1800,
            'effective_request_interval': 4}
    supervisor = {'state': 'rate_limited', 'health_ok': True, 'updated_at': NOW,
                  'cooldown_until': NOW + 1800, 'effective_request_interval': 4}
    shared = {'blocked': True, 'cooldown_until': NOW + 1800, 'effective_request_interval': 4}
    monkeypatch.setattr(health_ui.time, 'time', lambda: NOW)
    monkeypatch.setattr(run_state, 'read_status', lambda: dict(scan))
    monkeypatch.setattr(health_ui, '_json_file', lambda name: dict(supervisor) if name.startswith('supervisor') else
                        {'ok': True, 'state': 'verified', 'updated_at': NOW})
    monkeypatch.setattr(health_ui, '_shared_rate_limit_status', lambda: dict(shared))
    monkeypatch.setattr(health_ui, '_current_logs', lambda: {})
    return scan, supervisor, shared


def test_rate_limited_is_paused_with_deadline_and_pacing_not_expired_auth(state):
    snapshot = health_ui._snapshot()
    assert not snapshot['ok']
    assert snapshot['status_label'] == 'Wizz scan paused'
    assert snapshot['rate_limit']['blocked']
    assert snapshot['rate_limit']['retry_label'] == '17 Sep 2026, 12:30:00 UTC'
    assert snapshot['rate_limit']['effective_request_interval'] == 4
    assert 'at least 4s' in snapshot['guidance']
    assert 'Saved flights remain searchable' in snapshot['guidance']
    assert 'encrypted session is retained' in snapshot['guidance']
    assert snapshot['browser_bridge']['state'] == 'not_needed'
    assert 'expired' not in snapshot['browser_bridge']['detail'].lower()


def test_shared_block_is_visible_while_scan_still_reports_running(state):
    scan, supervisor, shared = state
    scan.clear()
    scan.update(state='running', updated_at=NOW + 1)
    assert health_ui._snapshot()['rate_limit']['blocked']
    assert health_ui._snapshot()['status_label'] == 'Wizz scan paused'


def test_expired_deadline_unblocks_controls_even_if_saved_state_is_unchanged(state, monkeypatch):
    monkeypatch.setattr(health_ui.time, 'time', lambda: NOW + 1801)
    for record in state[:2]:
        record['message'] = 'Requests are paused.'
    snapshot = health_ui._snapshot()
    assert not snapshot['rate_limit']['blocked']
    assert snapshot['status_label'] == 'Cooldown finished'
    assert 'next supervisor wake' in snapshot['guidance']
    assert snapshot['rate_limit']['remaining_seconds'] == 0
    assert 'Requests are paused.' not in health_app().test_client().get('/system').get_data(as_text=True)


def test_new_completed_scan_supersedes_old_pause_notice(state):
    scan, supervisor, shared = state
    scan.clear()
    scan.update(state='complete', updated_at=NOW + 1)
    shared.update(blocked=False, cooldown_until=0)
    snapshot = health_ui._snapshot()
    assert snapshot['ok']
    assert not snapshot['rate_limit']['notice']
    assert snapshot['status_label'] == 'All systems operational'


def test_new_auth_failure_is_not_hidden_by_old_expired_pause(state):
    scan, supervisor, shared = state
    scan.clear()
    scan.update(state='auth_failed', updated_at=NOW + 1)
    shared.update(blocked=False, cooldown_until=0)
    result = health_ui._snapshot()
    assert not result['rate_limit']['notice']
    assert result['status_label'] == 'Attention required'


def test_current_shared_pacing_supersedes_old_scan_interval(state):
    scan, supervisor, shared = state
    scan['effective_request_interval'] = 30
    shared['effective_request_interval'] = 5
    assert health_ui._snapshot()['rate_limit']['effective_request_interval'] == 5


def test_invalid_saved_retry_fields_do_not_crash_or_invent_a_deadline(state):
    scan, supervisor, shared = state
    for record in state:
        record.update(cooldown_until='nan', retry_at='invalid', effective_request_interval='inf')
    shared['blocked'] = False
    result = health_ui._snapshot()['rate_limit']
    assert not result['blocked']
    assert result['retry_at'] is None and result['effective_request_interval'] is None
    assert 'not available' in result['guidance']


def health_app():
    root = Path(__file__).resolve().parents[1]
    app = Flask(__name__, template_folder=str(root / 'templates'), static_folder=str(root / 'static'))
    app.secret_key = 'testing'
    app.jinja_env.globals['csrf_token'] = lambda: 'token'
    app.register_blueprint(health_ui.bp)
    for path, endpoint in [('/', 'index'), ('/flights', 'all_flights'), ('/watches', 'watches.watchlist')]:
        app.add_url_rule(path, endpoint, lambda: '')
    return app


def test_historical_rate_limit_does_not_mask_overdue_500_retry(state):
    scan, supervisor, shared = state
    for record in state:
        record.clear()
    saved = 'Retry after 2026-09-17T11:55:00+00:00 on the next supervisor wake. HTTP 500 for a route.'
    scan.update(state='service_unavailable', message=saved, updated_at=NOW - 1200, retry_at_epoch=NOW - 300)
    supervisor.update(state='scan_retry_pending', message=saved, updated_at=NOW - 400)
    shared.update(blocked=False, cooldown_until=NOW - 82800,
                  last_limit={'observed_at': NOW - 86400, 'operation': 'availability', 'requests_60s': 20,
                              'effective_wait_seconds': 3600, 'deadline_source': 'policy', 'retry_after_kind': 'missing',
                              'response': {'body_preview': '</pre><script>unsafe()</script>'}})
    client = health_app().test_client()
    snapshot = client.get('/system/status.json').json
    assert snapshot['status_label'] == 'Retry due'
    assert 'HTTP 500' in snapshot['guidance'] and '429' not in snapshot['guidance']
    assert 'Ready to retry since 17 Sep 2026, 11:55:00 UTC' in snapshot['guidance']
    assert 'Waiting for the next scheduled wake' in snapshot['guidance']
    assert not snapshot['rate_limit']['notice']
    assert snapshot['scan']['message'] == snapshot['supervisor']['message'] == saved
    html = client.get('/system').get_data(as_text=True)
    assert 'History · no active cooldown' in html and '16 Sep 2026, 12:00:00 UTC' in html
    assert 'Flight search' in html and '60 min cooldown set by AYCF' in html
    assert 'Wizz gave no retry time' in html and '20 requests in the preceding minute' in html
    assert 'Retry after 2026' not in html
    assert '<script>unsafe()' not in html and 'body_preview' in html
    assert 'open' not in html.split('id="wizz-limit-diagnostics"', 1)[1].split('>', 1)[0]


def test_service_retry_displays_future_deadline_and_respects_active_429(state):
    scan, supervisor, shared = state
    scan.clear()
    scan.update(state='service_unavailable', http_status=500, retry_at='2026-09-17T13:30:00+01:00')
    shared['last_rate_limit_at'] = NOW - 120
    snapshot = health_ui._snapshot()
    assert 'HTTP 429' in snapshot['guidance'] and 'HTTP 500' not in snapshot['guidance']
    assert snapshot['rate_limit']['history']['status'] == 'Active cooldown'
    assert snapshot['rate_limit']['history']['observed'] == '17 Sep 2026, 11:58:00 UTC'
    # A saved, expired supervisor pause must not override the latest scan.
    supervisor.update(cooldown_until=NOW - 1)
    shared.update(blocked=False, cooldown_until=NOW - 1)
    snapshot = health_ui._snapshot()
    assert 'HTTP 500' in snapshot['guidance']
    assert 'at or after 17 Sep 2026, 12:30:00 UTC' in snapshot['guidance']
    assert snapshot['status_label'] == 'Waiting to retry'
    assert not snapshot['rate_limit']['notice'] and not snapshot['login_blocked']


def test_unknown_service_failure_and_invalid_dates_do_not_invent_500_or_retry_time(state):
    scan, supervisor, shared = state
    for record in state:
        record.clear()
    scan.update(state='service_unavailable', retry_at='invalid', message='Connection interrupted')
    shared.update(last_limit={'observed_at': 1e30})
    snapshot = health_ui._snapshot()
    assert snapshot['rate_limit']['history']['observed'] == 'Time unavailable'
    assert '500' not in snapshot['guidance'] and 'UTC' not in snapshot['guidance']
    assert 'next scheduled wake' in snapshot['guidance']


def test_system_html_and_json_use_local_status_and_keep_cached_navigation(state, monkeypatch):
    network = Mock(side_effect=AssertionError('Status GET must not contact the network'))
    spawn = Mock(side_effect=AssertionError('Status GET must not launch processes'))
    monkeypatch.setattr('requests.sessions.Session.request', network)
    monkeypatch.setattr(health_ui.subprocess, 'Popen', spawn)
    client = health_app().test_client()
    html = client.get('/system').get_data(as_text=True)
    assert 'Wizz scan paused' in html and '17 Sep 2026, 12:30:00 UTC' in html
    buttons = re.findall(r'<button\b[^>]*data-wizz-network-action[^>]*>', html)
    assert len(buttons) == 3 and all('disabled' in button for button in buttons)
    reset_form = html.split('id="fresh-scan-form"', 1)[1].split('</form>', 1)[0]
    assert 'disabled' not in reset_form and 'data-wizz-network-action' not in reset_form
    assert 'href="/flights"' in html and 'Browse cached flights' in html
    response = client.get('/system/status.json')
    assert response.status_code == 200 and response.headers['Cache-Control'] == 'no-store'
    assert response.json['rate_limit']['blocked']
    network.assert_not_called()
    spawn.assert_not_called()


@pytest.mark.parametrize('path', ['/system/run-scan', '/system/repair-auth', '/system/check-now'])
def test_manual_controls_cannot_restart_wizz_requests_during_cooldown(state, monkeypatch, path):
    spawn = Mock()
    monkeypatch.setattr(health_ui.subprocess, 'Popen', spawn)
    client = health_app().test_client()
    with client.session_transaction() as session:
        session['csrf_token'] = 'token'
    response = client.post(path, data={'csrf_token': 'token'})
    assert response.status_code == 302
    spawn.assert_not_called()


def test_expired_cooldown_reenables_manual_controls(state, monkeypatch):
    monkeypatch.setattr(health_ui.time, 'time', lambda: NOW + 1801)
    client = health_app().test_client()
    html = client.get('/system').get_data(as_text=True)
    buttons = re.findall(r'<button\b[^>]*data-wizz-network-action[^>]*>', html)
    assert len(buttons) == 3 and all('disabled' not in button for button in buttons)


def test_hub_shows_scan_pause_without_marking_running_planner_offline(state, monkeypatch, tmp_path):
    scan, supervisor, _ = state
    (tmp_path / 'scan-status.json').write_text(json.dumps(scan))
    (tmp_path / 'supervisor-status.json').write_text(json.dumps(supervisor))
    monkeypatch.setattr(admin_hub, 'STATE_DIR', tmp_path)
    managed = {'id': 'aycf', 'name': 'AYCF Trip Planner', 'description': 'AYCF', 'icon': 'A',
               'state': 'running', 'available': True, 'port': 8080, 'health_text': 'OK',
               'service_text': 'Running', 'open_url': 'http://127.0.0.1:8080',
               'update_ready': False, 'update_status': {}, 'command_details': {},
               'actions': [{'id': 'morning_scan', 'label': 'Run morning scan', 'command': ['python', 'termux/runtime.py', 'morning']}]}
    monkeypatch.setattr(admin_hub, '_load_registry', lambda: [dict(managed)])
    monkeypatch.setattr(admin_hub, 'app_status', lambda item: item)
    monkeypatch.setattr(admin_hub, '_trusted_local_request', lambda: True)
    monkeypatch.setattr(admin_hub, '_system_status', lambda: {'uptime': '1d', 'storage': '10GB', 'storage_pct': '50%'})
    client = admin_hub.create_app().test_client()
    launcher = client.get('/').get_data(as_text=True)
    assert 'Wizz scan paused' not in launcher
    assert 'http://127.0.0.1:8080' in launcher
    html = client.get('/manage').get_data(as_text=True)
    assert 'Wizz scan paused' in html and '17 Sep 2026, 12:30:00 UTC' in html
    assert 'badge running' in html and 'http://127.0.0.1:8080' in html
    assert re.search(r'<button class="ghost"\s+disabled>Run morning scan', html)
    start = Mock()
    monkeypatch.setattr(admin_hub, '_start_command', start)
    with client.session_transaction() as session:
        token = session['csrf_token']
    response = client.post('/apps/aycf/action/morning_scan', data={'csrf_token': token})
    assert response.status_code == 302
    start.assert_not_called()


def test_sign_in_recovery_deadline_applies_to_each_local_action(monkeypatch):
    monkeypatch.setattr(health_ui, "recovery_status", lambda: {
        "reason": "temporary", "waiting": True, "manual": False, "retry_at": NOW + 1800,
        "message": "Try again at 12:30 UTC."
    })
    launch = Mock()
    monkeypatch.setattr(health_ui.subprocess, "Popen", launch)
    client = health_app().test_client()
    with client.session_transaction() as session:
        session["csrf_token"] = "token"
    for action in ("repair", "browser", "verify-login"):
        response = client.post("/system/repair-auth", data={
            "action": action, "csrf_token": "token", "username": "test", "password": "test"
        })
        assert response.status_code == 302
    launch.assert_not_called()
    assert client.get("/system/status.json").json["login_blocked"]
    assert b"Try again at 12:30 UTC." in client.get("/system").data
