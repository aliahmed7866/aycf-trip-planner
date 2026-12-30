"""A Wizz 500 is neither an empty flight result nor proof of session expiry."""
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import requests

from daily_verification import DailyVerification
from morning_scan import CapturedRequestWizzClient, verify_scan_requests
from scan_service_errors import ServiceFailureTracker, ServicePause
from termux import auth_recovery, automated_morning as worker, run_state
from termux import refresh_wizz_direct as direct
from tests.test_login_resilience import clock, flow, response, FORM
from tests.test_rate_limit_scan_preservation import scan_fixture
from tests.test_scan_service_errors import error, jobs
import tiered_morning
import wizz_rate_limit as limits


def test_early_wallet_probe_needs_three_consecutive_500s():
    for codes in ((500, 500, 500), (500, 503, 500)):
        tracker = ServiceFailureTracker()
        with pytest.raises(ServicePause) as pause:
            for code in codes:
                tracker.failure(error(code))
        assert pause.value.consecutive_500 is (codes[1] == 500)
        tracker.success()  # A late worker cannot change a latched decision.
        with pytest.raises(ServicePause) as again:
            tracker.check()
        assert again.value.consecutive_500 == pause.value.consecutive_500


def test_three_preflight_500s_are_three_requests_and_no_verified_availability(monkeypatch):
    client = CapturedRequestWizzClient({'cookies': []})
    client.dynamic_url = 'https://example.invalid/fixture'
    client.captured_request_template = dict(origin='', destination='', departure='')
    client.resolve_station = lambda name: name
    client.http.request = Mock(return_value=response('Error', 500))
    monkeypatch.setattr(client, '_throttle', lambda: None)
    monkeypatch.setenv('AYCF_HTTP_ATTEMPTS', '5')
    with pytest.raises(ServicePause) as stopped:
        verify_scan_requests(client, jobs(100))
    assert stopped.value.consecutive_500
    assert client.live_requests == client.http.request.call_count == 3
    assert client.verified_probe is None


def test_early_check_shares_hourly_budget_even_after_success(clock, monkeypatch):
    assert auth_recovery.server_session_recovery_due(consecutive_500=True)
    assert not auth_recovery.server_session_recovery_due(success=True)
    clock[0] += 3599
    assert not auth_recovery.server_session_recovery_due(consecutive_500=True)
    assert not auth_recovery.server_session_recovery_due()
    clock[0] += 1
    monkeypatch.setenv('AYCF_AUTO_REFRESH_WIZZ_SESSION', 'false')
    assert not auth_recovery.server_session_recovery_due(consecutive_500=True)
    monkeypatch.setenv('AYCF_AUTO_REFRESH_WIZZ_SESSION', 'true')
    assert auth_recovery.server_session_recovery_due(consecutive_500=True)


@pytest.fixture
def wallet(flow, monkeypatch):
    session, creds, vault = flow
    vault.load.return_value = {'cookies': [{'name': 'session', 'value': 'test'}]}
    monkeypatch.setenv('AYCF_CHECK_SAVED_FIRST', 'wallet')
    return session, creds, vault


@pytest.mark.parametrize('reply,rc', [
    (response('Wallet', url=direct.PRIVATE_PAGE), 18),
    (response(FORM, 500), 19),
    (response('Access denied', 503), 19),
    (response('Security check', 403), 12),
    (requests.Timeout(), 19),
])
def test_wallet_probe_never_submits_credentials_on_uncertainty(wallet, reply, rc):
    session, creds, vault = wallet
    session.get.side_effect = [reply]
    assert direct.main() == rc
    session.get.assert_called_once_with(direct.PRIVATE_PAGE, timeout=25, allow_redirects=False)
    session.post.assert_not_called()
    creds.load.assert_not_called()
    vault.save.assert_not_called()


@pytest.mark.parametrize('code', [401, 403, 302, 200])
def test_definite_wallet_expiry_renews_once_and_validates_flight_access(wallet, code):
    session, creds, vault = wallet
    rejected = response(FORM if code == 200 else '', code, url=direct.PRIVATE_PAGE)
    rejected.headers['Location'] = '/login'
    session.get.side_effect = [rejected, response(FORM)]
    assert direct.main() == 0
    assert session.get.call_count == 2 and session.post.call_count == 1
    creds.load.assert_called_once()
    direct._validate_candidate.assert_called_once()
    vault.save.assert_called_once()


@pytest.mark.parametrize('code,rc', [(429, 6), (418, 5)])
def test_wallet_probe_provider_stop_always_wins(wallet, code, rc):
    session, creds, vault = wallet
    refused = response('Stop', code)
    refused.headers['Retry-After'] = '7200'
    session.get.return_value = refused
    assert direct.main() == rc
    session.post.assert_not_called()
    creds.load.assert_not_called()
    vault.save.assert_not_called()
    if code == 429:
        assert limits.rate_limit_status()['blocked']
        assert limits.rate_limit_status()['cooldown_until'] == auth_recovery.time.time() + 7200


def test_missing_wallet_never_submits_credentials_in_response_to_a_500(wallet):
    session, creds, vault = wallet
    vault.load.return_value = None
    assert direct.main() == 19
    session.get.assert_not_called()
    session.post.assert_not_called()
    creds.load.assert_not_called()


@pytest.mark.parametrize('renewed', [True, False])
def test_resume_after_three_500s_preserves_flights_and_starts_with_other_routes(
        scan_fixture, monkeypatch, renewed):
    state = scan_fixture()
    generated = datetime.combine(state.day, datetime.min.time())
    frame = pd.DataFrame([('Liverpool', name) for name in
                          ('Budapest', 'Rome', 'Tirana', 'Prague', 'Gdansk', 'Sofia')],
                         columns=['departure_from', 'departure_to'])
    monkeypatch.setattr(tiered_morning, 'refresh_direct_snapshot',
                        lambda *args: ('pdf', frame, generated, generated, generated))
    monkeypatch.setenv('AYCF_AUTO_REFRESH_WIZZ_SESSION', 'true')
    monkeypatch.setattr(worker, '_refresh', Mock(side_effect=AssertionError('Unexpected auth retry')))
    def repair(*args, **kwargs):
        assert kwargs['env']['AYCF_CHECK_SAVED_FIRST'] == 'wallet'
        assert len(state.requests) == 3
        state.failing = not renewed
        return SimpleNamespace(returncode=0 if renewed else 18)
    transport = Mock(side_effect=repair)
    monkeypatch.setattr(worker.subprocess, 'run', transport)

    class Client(CapturedRequestWizzClient):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.dynamic_url = 'https://example.invalid/fixture'
            self.captured_request_template = dict(origin='', destination='', departure='')
            self.http.request = self.send

        def resolve_station(self, name):
            return name

        def send(self, method, url, **kwargs):
            payload = kwargs['json']
            state.requests.append((payload['origin'], payload['destination']))
            return response('Error', 500) if state.failing else response('[]')

    monkeypatch.setattr(tiered_morning, 'CapturedRequestWizzClient', Client)
    result = worker._run_once(False, locked_db=state.db)
    transport.assert_called_once()
    if not renewed:
        assert result['state'] == 'wizz_service_unavailable'
        assert run_state.read_status()['http_status'] == 500
        assert len(state.requests) == 3
        assert all(DailyVerification(state.db).get(a, b, state.day) is None for a, b in state.requests)
        state.failing = False
        result = worker._run_once(False, locked_db=state.db)
        transport.assert_called_once()
    assert result['ok'] and result['flights_found'] == 1
    assert result['progress']['completed_groups'] == result['total_route_day_checks']
    assert set(state.requests[:3]).isdisjoint(state.requests[3:6])
    assert set(state.requests[:3]) <= set(state.requests[3:])
    assert ('Budapest', 'Liverpool') not in state.requests
    assert state.db.get_flights('Budapest', 'Liverpool', state.day, result['pdf_run_id'])
