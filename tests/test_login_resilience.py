"""Offline regressions for unattended and interactive Wizz session recovery."""
import importlib
import io
import json
import sys
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
import requests

from termux import auth_recovery as recovery, automated_morning as morning, health_ui
from termux import refresh_wizz_direct as direct, refresh_wizz_from_chrome as chrome
from termux import run_state, supervisor
from tests.test_rate_limit_status_ui import health_app

ROOT_URL = 'https://multipass.wizzair.com/'
FORM = '<form method="post" action="/sign-in"><input name="email"><input type="password" name="password"></form>'
NOW = int(datetime(2026, 1, 7, 6, 7, tzinfo=timezone.utc).timestamp())


@pytest.fixture
def clock(monkeypatch, tmp_path):
    tick = [NOW]
    monkeypatch.setattr(recovery.time, 'time', lambda: tick[0])
    monkeypatch.setenv('AYCF_WIZZ_CREDENTIAL_FILE', str(tmp_path / 'login.enc'))
    monkeypatch.setenv('AYCF_AUTO_REFRESH_WIZZ_SESSION', 'true')
    monkeypatch.setattr(supervisor, 'STATE_DIR', run_state.STATE_DIR)
    monkeypatch.setattr(supervisor, 'SUPERVISOR_FILE', run_state.STATE_DIR / 'supervisor-status.json')
    monkeypatch.setattr(supervisor, 'WIZZ_STATUS_FILE', run_state.STATE_DIR / 'wizz-session-status.json')
    monkeypatch.setattr(health_ui, 'STATE_DIR', run_state.STATE_DIR)
    monkeypatch.setattr(health_ui, 'LOG_DIR', run_state.STATE_DIR / 'logs')
    monkeypatch.setattr(supervisor, '_hours', lambda: {6, 7, 8, 9, 10})
    return tick


def snapshot():
    return json.loads(supervisor.SUPERVISOR_FILE.read_text())


@pytest.mark.parametrize('rc', [10, 12, 13, 14])
def test_repeated_wakes_and_scan_recovery_never_multiply_signins(clock, monkeypatch, rc):
    login = Mock(return_value=rc)
    health = Mock(return_value=False)
    monkeypatch.setattr(supervisor, '_saved_session_health', health)
    monkeypatch.setattr(supervisor, '_run', login)
    for minutes in (0, 30, 60, 76, 91, 106, 135, 165, 194, 480, 1440):
        clock[0] = NOW + minutes * 60
        supervisor.main()
        assert snapshot()['state'] == 'attention_required' and snapshot()['scan_pending']
        assert recovery.recovery_status()['code'] == rc
        assert recovery.recovery_status()['manual']
        importlib.reload(recovery)
    assert not morning._refresh('Expired session')
    assert not morning._refresh_after_server_failures()
    assert login.call_count == health.call_count == 1
    assert recovery._file().stat().st_mode & 0o777 == 0o600
    assert 'credential_version' not in recovery.recovery_status()


def test_verified_manual_session_resumes_once_outside_window(clock, monkeypatch):
    monkeypatch.setattr(supervisor, '_saved_session_health', Mock(return_value=False))
    monkeypatch.setattr(supervisor, '_run', Mock(return_value=14))
    supervisor.main()
    clock[0] += 8 * 3600
    def repaired():
        supervisor.WIZZ_STATUS_FILE.write_text(json.dumps({'ok': True, 'updated_at': clock[0]}))
        return 0
    assert recovery.guarded_repair(repaired, manual=True) == 0
    assert not recovery.recovery_status()
    def scan(command, timeout):
        assert command[-1] == 'morning'
        run_state.write_status('complete', scan_performed=True)
        return 0
    child = Mock(side_effect=scan)
    monkeypatch.setattr(supervisor, '_run', child)
    supervisor.main()
    clock[0] += 901
    supervisor.main()
    assert not snapshot()['scan_pending']
    child.assert_called_once()


def test_changed_local_vault_and_failed_browser_import(clock, tmp_path):
    recovery.guarded_repair(lambda: 14)
    (tmp_path / 'login.enc').write_bytes(b'replacement')
    assert not recovery.recovery_status()
    recovery.guarded_repair(lambda: 12)
    recovery.guarded_repair(lambda: 21, manual=True, browser=True)
    clock[0] += 24 * 3600
    attempt = Mock()
    assert recovery.guarded_repair(attempt) == 21
    attempt.assert_not_called()


def test_connection_failures_back_off_across_processes_and_reset_on_success(clock):
    attempt = Mock(return_value=20)
    for delay in (900, 1800, 3600, 7200, 14400, 21600, 21600):
        recovery.guarded_repair(attempt)
        importlib.reload(recovery)
        status = recovery.recovery_status()
        assert status['retry_at'] == clock[0] + delay
        clock[0] += delay - 1
        assert recovery.guarded_repair(lambda: pytest.fail('early attempt')) == 20
        clock[0] += 1
    assert recovery.guarded_repair(lambda: 0) == 0
    assert not recovery.recovery_status()


def test_one_owner_and_durable_interruption(clock):
    def interrupted():
        assert recovery.guarded_repair(lambda: pytest.fail('overlap'), manual=True) == 75
        raise SystemExit(99)
    with pytest.raises(SystemExit):
        recovery.guarded_repair(interrupted)
    assert recovery.guarded_repair(lambda: pytest.fail('storm')) == 75
    clock[0] += 901
    assert recovery.guarded_repair(lambda: 0) == 0


def test_inconclusive_health_never_submits_a_password(clock, monkeypatch):
    health = Mock(side_effect=[None, None, True])
    worker = Mock(return_value=0)
    monkeypatch.setattr(supervisor, '_saved_session_health', health)
    monkeypatch.setattr(supervisor, '_run', worker)
    for delta in (0, 600, 900, 1800):
        clock[0] = NOW + delta
        supervisor.main()
        assert snapshot()['state'] == 'health_retry_pending'
    worker.assert_not_called()
    assert health.call_count == 2
    clock[0] += 901
    supervisor.main()
    assert worker.call_count == 1 and worker.call_args.args[0][-1] == 'morning'


@pytest.mark.parametrize('exc', [requests.ReadTimeout, requests.ConnectionError])
def test_pdf_timeout_or_dns_failure_is_resumable(clock, monkeypatch, exc):
    monkeypatch.setattr(morning.tiered_morning, 'run', Mock(side_effect=exc('sensitive detail')))
    login = Mock()
    monkeypatch.setattr(morning, '_refresh', login)
    result = morning.run()
    assert result['state'] == 'wizz_service_unavailable'
    assert result['retry_at_epoch'] == NOW + 900
    assert 'sensitive detail' not in result['message']
    login.assert_not_called()


def response(body, code=200, url=ROOT_URL + 'sign-in'):
    item = requests.Response()
    item.status_code = code
    item.url = url
    item._content = body.encode()
    return item


@pytest.fixture
def flow(clock, monkeypatch, tmp_path):
    runtime = tmp_path / 'runtime.json'
    runtime.write_text(json.dumps({'availability_url': ROOT_URL + 'w6/subscriptions/json/availability/sample'}))
    monkeypatch.setattr(direct, 'RUNTIME_FILE', runtime)
    creds, vault = Mock(), Mock()
    creds.load.return_value = dict(username='user', password='example')
    monkeypatch.setattr(direct, 'CredentialVault', lambda: creds)
    monkeypatch.setattr(direct, 'SessionVault', lambda: vault)
    session = Mock(headers={})
    session.get.return_value = response(FORM)
    session.post.return_value = response('Welcome', url=direct.PRIVATE_PAGE)
    monkeypatch.setattr(direct.requests, 'Session', lambda: session)
    monkeypatch.setattr(chrome, 'wait_for_request', lambda seconds: None)
    monkeypatch.setattr(direct, '_cookie_state', lambda s: {'cookies': ['sample']})
    monkeypatch.setattr(direct, '_validate_candidate', Mock(return_value=(Mock(dynamic_url=ROOT_URL), {'response': 'json'})))
    monkeypatch.setattr(direct, '_status', Mock())
    monkeypatch.setattr(direct, '_save_runtime', Mock())
    monkeypatch.setattr('route_directory.capture_from_html', Mock())
    return session, creds, vault


@pytest.mark.parametrize('text', ['Incorrect travel details? Edit your profile.',
                                  '<div hidden>Wrong password</div>',
                                  '<div aria-hidden="true"><i>Invalid email</i></div>',
                                  '<span style="display: none">Invalid password</span>'])
def test_unrelated_or_hidden_text_never_invalidates_a_verified_wallet(flow, text):
    session, creds, vault = flow
    session.post.return_value = response(text, url=direct.PRIVATE_PAGE)
    assert direct.main() == 0
    vault.save.assert_called_once()
    assert session.post.call_count == 1
    assert session.post.call_args.kwargs['allow_redirects'] is False


@pytest.mark.parametrize('body,code,rc', [
    ('Incorrect password', 200, 14), ('Invalid username or password.', 401, 14),
    ('Account is temporarily locked', 200, 14), ('Enter verification code', 200, 12),
    ('Incorrect flight information', 200, 15), ('Invalid password', 503, 20),
    ('Login failed', 200, 14), ('Try again later', 307, 13)])
def test_login_failure_preserves_previous_vault_and_never_replays(flow, body, code, rc):
    session, creds, vault = flow
    session.post.return_value = response(FORM + body, code)
    assert direct.main() == rc
    assert session.post.call_count == session.get.call_count == 1
    vault.save.assert_not_called()
    creds.save.assert_not_called()


@pytest.mark.parametrize('action', ['http://multipass.wizzair.com/login', 'https://example.invalid',
                                    'https://wizzair.com.example.invalid', 'https://example.invalid@wizzair.com'])
def test_login_only_uses_trusted_https_posts(flow, action):
    session, _, _ = flow
    session.get.return_value = response(FORM.replace('/sign-in', action))
    assert direct.main() == 13
    session.post.assert_not_called()


def test_outage_uses_saved_session_before_requesting_password(flow, monkeypatch):
    session, creds, _ = flow
    monkeypatch.setenv('AYCF_CHECK_SAVED_FIRST', 'outage')
    monkeypatch.setattr(direct, '_try_saved_session', Mock(return_value=True))
    assert direct.main() == 18
    creds.load.assert_not_called()
    session.post.assert_not_called()
    monkeypatch.setattr(direct, '_try_saved_session', Mock(side_effect=chrome.SessionCheckUnavailable))
    assert direct.main() == 20
    creds.load.assert_not_called()


@pytest.mark.parametrize('valid', [False, True])
def test_local_replacement_is_not_committed_until_flight_access_verified(flow, monkeypatch, valid, capsys):
    session, creds, vault = flow
    monkeypatch.setenv('AYCF_VERIFY_LOGIN', '1')
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=io.BytesIO(b'{"username":"new","password":"sample secret"}')))
    if not valid:
        direct._validate_candidate.side_effect = RuntimeError('sample secret')
    assert direct.main() == (0 if valid else 17)
    creds.load.assert_not_called()
    assert creds.save.called == vault.save.called == valid
    assert 'sample secret' not in capsys.readouterr().out


def test_status_is_read_only_and_does_not_disclose_credentials(clock, monkeypatch):
    recovery.guarded_repair(lambda: 14)
    health_ui.LOG_DIR.mkdir()
    (health_ui.LOG_DIR / 'auth-repair.log').write_text('user@example.org password=sample-secret')
    client = health_app().test_client()
    body = client.get('/system')
    assert body.status_code == 200
    assert b'Automatic attempts have stopped' in body.data
    assert b'Verify and save' in body.data
    result = client.get('/system/status.json?logs=1')
    assert result.json['login_recovery']['reason'] == 'rejected'
    assert not result.json['ok']
    for page in (body, result):
        assert b'user@example.org' not in page.data
        assert b'sample-secret' not in page.data
    launch = MagicMock()
    monkeypatch.setattr(health_ui.subprocess, 'Popen', launch)
    with client.session_transaction() as store:
        store['csrf_token'] = 'valid'
    form = dict(action='verify-login', username='test', password='test')
    path = '/system/repair-auth'
    client.post(path, data=form)
    form['csrf_token'] = 'valid'
    assert client.post(path, data=form, headers={'Origin': 'https://other.invalid'}).status_code == 403
    assert client.post(path, data=form, environ_base={'REMOTE_ADDR': '192.0.2.3'}).status_code == 403
    launch.assert_not_called()
    assert client.post(path, data=form).status_code == 302
    assert launch.call_count == 1
    assert launch.call_args.args[0][-1] == 'verify-login'
    assert launch.return_value.stdin.__enter__.return_value.write.call_count == 1


def test_updated_cookie_values_are_preserved_only_for_matching_sites_and_paths():
    state = {'cookies': [
        {'name': 'sid', 'domain': '.wizzair.com', 'path': '/', 'value': 'old', 'secure': True},
        {'name': 'sid', 'domain': '.wizzair.com', 'path': '/other', 'value': 'other'}],
        'origins': [{'origin': ROOT_URL}]}
    client = SimpleNamespace(http=requests.Session())
    client.http.cookies.set('sid', 'new', domain='.wizzair.com', path='/')
    client.http.cookies.set('another', 'new', domain='multipass.wizzair.com')
    client.http.cookies.set('external', 'ignore', domain='notwizzair.com')
    merged = chrome._verified_state(state, client)
    assert merged['origins'] == state['origins']
    assert state['cookies'][0]['value'] == 'old'
    assert [row['value'] for row in merged['cookies']] == ['new', 'other', 'new']
    assert merged['cookies'][0]['secure']


def test_inconclusive_signins_are_bounded_and_failed_manual_retry_does_not_unlock(clock):
    assert recovery.guarded_repair(lambda: 15) == 15
    clock[0] += 901
    assert recovery.guarded_repair(lambda: 15) == 15
    assert recovery.recovery_status()['manual']
    assert recovery.guarded_repair(lambda: 20, manual=True) == 20
    clock[0] += 2 * 86400
    assert recovery.guarded_repair(lambda: pytest.fail('unwanted login')) == 15


def test_fare_summary_does_not_repeat_the_last_batch_as_new():
    from termux.feeder_refresh import log_summary
    result = {'last_batch_at': '2026-01-07T04:08:56+00:00', 'last_checked': '2026-01-07T09:21:50+00:00',
              'state': 'complete', 'selected': [{'hub': 'BUD'}], 'checked_count': 2}
    assert log_summary(result)['fares'] == 'waiting'
    assert 'selected' not in log_summary(result)
    assert log_summary(dict(result, last_checked=result['last_batch_at']))['fares'] == 'complete'


def test_login_form_stays_usable_during_status_refresh(clock, monkeypatch):
    import threading
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    recovery.guarded_repair(lambda: 14)
    server = make_server('127.0.0.1', 0, health_app(), threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch()
            page = browser.new_page()
            page.clock.install()
            page.goto(f'http://127.0.0.1:{server.server_port}/system')
            page.get_by_text('Change saved Wizz login').click()
            field = page.locator('#wizz-user')
            field.fill('my draft')
            page.clock.run_for(11000)
            for width in [320, 390, 820, 1280]:
                page.set_viewport_size({'width': width, 'height': 844})
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
                assert field.input_value() == 'my draft'
                assert page.get_by_role('button', name='Verify and save').is_enabled()
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)
