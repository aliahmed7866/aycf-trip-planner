import json
import time
from datetime import date
from unittest.mock import patch

import pytest
import requests

from route_directory import parse_directory, save_directory, load_directory, directory_path
from scan_scope import route_requests, scan_plan, scan_jobs, scope_fingerprint
from morning_scan import CapturedRequestWizzClient
from scanner import WizzAvailabilityUnknown


def row(a, bs):
    return {'departureStation': {'id': a}, 'arrivalStations': [{'id': b} for b in bs]}


def test_directed_london_directory_narrows_requests_and_estimates():
    routes = parse_directory([row('ATH',['LTN']), row('LTN',['ATH']), row('LGW',['BUD']), row('STN',['BUD'])])
    scope = {'origins':['London Luton','London Gatwick','London Stansted'], '_route_directory':{'routes':routes}}
    assert route_requests('Athens','London',scope) == [('Athens','London Luton')]
    assert route_requests('London','Athens',scope) == [('London Luton','Athens')]
    # Unknown origin is not proof of an unsupported route.
    assert len(route_requests('Krakow','London',scope)) == 2
    plan = scan_plan([('London','Athens')],scope,days=1)
    jobs = scan_jobs(plan,scope,[date(2026,9,11)])
    assert all(len(job[6]) == 1 for job in jobs)
    excluded = dict(scope, excluded_airports=['London Luton'])
    assert route_requests('Athens','London',excluded) == []
    changed = dict(scope, _route_directory={'routes':{'ATH':['LGW']}})
    assert scope_fingerprint(scope) != scope_fingerprint(changed)
    assert scope_fingerprint(scope) == scope_fingerprint(dict(scope,_route_directory={'routes':routes,'captured_at':123}))


def test_directory_does_not_invent_reverse_edges():
    scope = {'origins':['London Luton'], '_route_directory':{'routes':{'ATH':['LTN'], 'LTN':['BUD']}}}
    assert route_requests('Athens','London',scope)
    assert not route_requests('London','Athens',scope)


def test_partial_scan_diagnostics_do_not_invent_stansted_from_london():
    scope = {'origins': ['London Gatwick', 'London Luton', 'London Stansted'],
             '_route_directory': {'routes': {
                 'LGW': ['VLC', 'BUD'], 'LTN': ['ATH', 'VLC', 'JMK'],
                 'ATH': ['LTN'], 'JMK': ['LTN']}}}
    assert route_requests('London', 'Athens', scope) == [('London Luton', 'Athens')]
    assert route_requests('London', 'Valencia', scope) == [
        ('London Gatwick', 'Valencia'), ('London Luton', 'Valencia')]
    assert route_requests('London', 'Mykonos', scope) == [('London Luton', 'Mykonos')]
    assert route_requests('Mykonos', 'London', scope) == [('Mykonos', 'London Luton')]
    # Stansted is absent from the captured Wizz airport picker.
    assert route_requests('London Stansted', 'Valencia', scope) == []
    assert len(route_requests('Krakow', 'London', scope)) == 2
    plan = scan_plan([('London', 'Athens')], scope, days=4)
    jobs = scan_jobs(plan, scope, [date(2026, 9, d) for d in range(11, 15)])
    assert len(jobs) == 8  # Four dates in each direction.
    assert all(job[6] == ([('London Luton', 'Athens')] if job[1] == 'London'
                          else [('Athens', 'London Luton')]) for job in jobs)


def test_city_expansion_retains_fallback_without_covered_selected_members():
    scope = {'origins': ['London Gatwick', 'London Luton', 'London Stansted']}
    assert len(route_requests('London', 'Athens', scope)) == 2
    scope['_route_directory'] = {'routes': {'ATH': ['LTN']}}
    assert len(route_requests('London', 'Athens', scope)) == 2
    scope['_route_directory'] = {'routes': {'LTN': ['ATH']}}
    scope['origins'] = ['London Stansted']
    assert route_requests('London', 'Athens', scope) == []


def test_invalid_or_empty_origin_rows_are_not_used_as_negative_evidence():
    assert parse_directory([row('ATH',['LTN']),row('ATH',[])]) == {}
    assert parse_directory([row('ATH',['LTN']),row('ATH',['bad-id'])]) == {}
    assert parse_directory([row('ATH',['LTN']),row('ATH',['LGW'])]) == {'ATH':['LGW','LTN']}


def test_capture_persists_and_failed_capture_preserves_previous_file(tmp_path,monkeypatch):
    monkeypatch.setenv('AYCF_CONFIG_DIR', str(tmp_path))
    assert save_directory([row('ATH',['LTN'])])
    data = load_directory()
    assert data['routes'] == {'ATH':['LTN']}
    previous = directory_path().read_text()
    assert not save_directory(None)
    assert directory_path().read_text() == previous
    assert load_directory(now=data['captured_at'] + 3650 * 86400)['routes'] == {'ATH':['LTN']}
    directory_path().write_text('{')
    assert load_directory() == {}


def test_verified_wallet_does_not_repeat_identical_redirect_immediately():
    client = CapturedRequestWizzClient({'cookies': []})
    client.dynamic_url = 'https://multipass.wizzair.com/example'
    client._wallet_verified = True
    response = requests.Response()
    response.status_code = 302
    response.headers['Location'] = '/en/w6/subscriptions/spa/private-page/wallets'
    with patch.object(client,'_request',return_value=response) as send:
        with pytest.raises(WizzAvailabilityUnknown):
            client._send_and_decode({},'route')
    assert send.call_count == 1


def test_scheduled_directory_refresh_is_maintenance_only_and_retains_last_good_data(tmp_path, monkeypatch):
    from route_directory import refresh_if_due, directory_status, capture_from_html, REFRESH_AFTER_SECONDS
    from unittest.mock import Mock
    monkeypatch.setenv('AYCF_CONFIG_DIR', str(tmp_path))
    assert capture_from_html('window.CVO.routes = ' + json.dumps([row('LTN', ['BUD'])]) + ';')
    client = Mock()
    assert not refresh_if_due(client)
    client._request.assert_not_called()
    saved = load_directory()
    monkeypatch.setattr('route_directory.time.time', lambda: saved['captured_at'] + REFRESH_AFTER_SECONDS + 1)
    assert directory_status()['refresh_due']
    assert directory_status()['active']
    client._request.return_value = type('Response', (), {'status_code': 200,
        'text': 'window.CVO.routes = ' + json.dumps([row('LTN', ['BUD', 'KUT'])]) + ';'})()
    assert refresh_if_due(client)
    assert load_directory()['routes']['LTN'] == ['BUD', 'KUT']
    assert not directory_status()['refresh_due']
    before = directory_path().read_bytes()
    assert not capture_from_html('window.CVO.routes = invalid;')
    assert directory_path().read_bytes() == before


def test_identical_capture_keeps_topology_revision_but_refreshes_timestamp(tmp_path, monkeypatch):
    monkeypatch.setenv('AYCF_CONFIG_DIR', str(tmp_path))
    monkeypatch.setattr('route_directory.time.time', lambda: 1000)
    assert save_directory([row('LTN', ['BUD'])])
    first = load_directory(now=1000)
    monkeypatch.setattr('route_directory.time.time', lambda: 2000)
    assert save_directory([row('LTN', ['BUD'])])
    second = load_directory(now=2000)
    assert second['revision'] == first['revision']
    assert second['fingerprint'] == first['fingerprint']
    assert second['first_captured_at'] == first['first_captured_at']
    assert second['captured_at'] == 2000
    assert save_directory([row('LTN', ['BUD', 'KUT'])])
    assert load_directory(now=2000)['revision'] == first['revision'] + 1


def test_optional_directory_refresh_does_not_swallow_rate_limit(monkeypatch):
    from route_directory import refresh_if_due
    from unittest.mock import Mock
    from wizz_rate_limit import WizzRateLimited
    with pytest.raises(WizzRateLimited):
        refresh_if_due(Mock(_request=Mock(side_effect=WizzRateLimited())))


def _old_directory(monkeypatch):
    now = int(time.time())
    monkeypatch.setattr('route_directory.time.time', lambda: now - 112 * 86400)
    assert save_directory([row('LTN', ['BUD', 'KUT']), row('BUD', ['LTN'])])
    monkeypatch.setattr('route_directory.time.time', lambda: now)
    return now


def _menu_response(rows):
    response = requests.Response()
    response.status_code = 200
    response._content = ('window.CVO.routes = ' + json.dumps(rows) + ';').encode()
    return response


def test_saved_session_refreshes_112_day_old_directory_once(monkeypatch):
    from unittest.mock import Mock
    from session_vault import SessionVault
    from route_directory import refresh_if_due, directory_status
    from scanner import PRIVATE_PAGE, WizzAYCFClient
    from cryptography.fernet import Fernet

    _old_directory(monkeypatch)
    monkeypatch.setenv('AYCF_SESSION_ENCRYPTION_KEY', Fernet.generate_key().decode())
    monkeypatch.setattr(SessionVault, 'load', lambda self: {'cookies': [{'name': 'test', 'value': 'mock'}]})
    provider = Mock(return_value=_menu_response([row('LTN', ['BUD', 'KUT', 'PRG']), row('BUD', ['LTN'])]))
    monkeypatch.setattr(WizzAYCFClient, '_request', provider)
    assert refresh_if_due()
    assert load_directory()['revision'] == 2
    assert load_directory()['routes']['LTN'] == ['BUD', 'KUT', 'PRG']
    assert not directory_status()['refresh_due']
    assert not refresh_if_due()
    assert provider.call_count == 1 and provider.call_args.args == ('GET', PRIVATE_PAGE)
    assert provider.call_args.kwargs['allow_redirects'] is False


def test_health_refresh_stages_changed_routes_until_scan_without_refetching(monkeypatch):
    from unittest.mock import Mock
    from route_directory import refresh_if_due, directory_status
    _old_directory(monkeypatch)
    client = Mock()
    client._request.return_value = _menu_response([row('LTN', ['BUD', 'PRG']), row('BUD', ['LTN'])])
    before = directory_path().read_bytes()
    assert refresh_if_due(client, stage=True)
    assert directory_status()['refresh_pending']
    assert directory_path().read_bytes() == before
    assert not refresh_if_due(client, stage=True)
    assert refresh_if_due()
    assert not directory_status()['refresh_due']
    assert load_directory()['routes']['LTN'] == ['BUD', 'PRG']
    client._request.assert_called_once()


def test_staged_menu_cannot_overwrite_newer_import(monkeypatch):
    from unittest.mock import Mock
    from route_directory import refresh_if_due
    _old_directory(monkeypatch)
    client = Mock()
    client._request.return_value = _menu_response([row('LTN', ['BUD', 'PRG']), row('BUD', ['LTN'])])
    assert refresh_if_due(client, stage=True)
    assert save_directory([row('ATH', ['LTN'])])
    assert not refresh_if_due()
    assert load_directory()['routes'] == {'ATH': ['LTN']}


@pytest.mark.parametrize('bad', ['empty', 'small', 'malformed', 'login', 'redirect', 'timeout', 'http500'])
def test_unusable_menu_retains_coverage_and_retries_next_day(monkeypatch, bad):
    from unittest.mock import Mock
    from route_directory import refresh_if_due, directory_status
    from scanner import WizzAYCFClient
    now = _old_directory(monkeypatch)
    before = directory_path().read_bytes()
    good = _menu_response([row('LTN', ['BUD', 'KUT']), row('BUD', ['LTN'])])
    response = _menu_response([])
    if bad == 'small':
        response = _menu_response([row('LTN', ['BUD'])])
    if bad == 'malformed':
        response = _menu_response([row('LTN', ['BUD', 'KUT']), row('BUD', ['LTN']), row('TIA', [])])
    if bad == 'login':
        response._content = b'<input name="password">' + good.content
    if bad == 'redirect':
        response.status_code = 302
        response._content = good.content
    if bad == 'timeout':
        response = requests.Timeout('private')
    if bad == 'http500':
        response.status_code = 500
    client = WizzAYCFClient({'cookies': []})
    client._throttle = lambda: None
    client.http.request = Mock(side_effect=[response, good])
    assert not refresh_if_due(client)
    assert directory_status()['retry_at_epoch'] == now + 86400
    assert 'private' not in str(directory_status())
    assert not refresh_if_due(client, stage=True)
    assert client.http.request.call_count == 1
    assert directory_path().read_bytes() == before
    monkeypatch.setattr('route_directory.time.time', lambda: now + 86400)
    assert refresh_if_due(client)
    assert load_directory()['revision'] == 1
    assert directory_status()['state'] == 'current'
    assert client.http.request.call_count == 2


@pytest.mark.parametrize('status', [418, 429])
def test_maintenance_honours_provider_stops(monkeypatch, status):
    from unittest.mock import Mock
    from route_directory import refresh_if_due
    from scanner import WizzAYCFClient, WizzRequestRejected
    from wizz_rate_limit import WizzRateLimited
    _old_directory(monkeypatch)
    before = directory_path().read_bytes()
    response = requests.Response()
    response.status_code = status
    client = WizzAYCFClient({'cookies': []})
    client._throttle = lambda: None
    client.http.request = Mock(return_value=response)
    with pytest.raises(WizzRateLimited if status == 429 else WizzRequestRejected):
        refresh_if_due(client)
    assert directory_path().read_bytes() == before
    client.http.request.assert_called_once()


def test_wallet_json_forms_without_script_execution():
    from route_directory import capture_from_html
    rows = [row('LTN', ['BUD'])]
    assert capture_from_html('window.CVO = ' + json.dumps({'routes': rows}) + ';')
    assert capture_from_html('CVO["routes"] = JSON.parse(' + json.dumps(json.dumps(rows)) + ');')
    assert capture_from_html('CVO.routes = []; window.CVO.routes = ' + json.dumps(rows) + ';')
    assert not capture_from_html('window.CVO.routes = JSON.parse(loadFromScript());')


def test_directory_refresh_waits_for_existing_lock_and_cooldown(monkeypatch):
    from unittest.mock import Mock
    from route_directory import refresh_if_due
    from termux.run_state import process_lock
    from wizz_rate_limit import record_rate_limit, WizzRateLimited

    _old_directory(monkeypatch)
    client = Mock()
    with process_lock(directory_path().with_suffix('.lock')) as acquired:
        assert acquired
        assert not refresh_if_due(client)
    record_rate_limit(1800)
    with pytest.raises(WizzRateLimited):
        refresh_if_due(client)
    client._request.assert_not_called()


def test_missing_directory_uses_staged_menu_even_after_a_day(monkeypatch):
    from unittest.mock import Mock
    from route_directory import refresh_if_due, directory_status

    now = int(time.time())
    client = Mock()
    client._request.return_value = _menu_response([row('LTN', ['BUD'])])
    assert refresh_if_due(client, stage=True)
    monkeypatch.setattr('route_directory.time.time', lambda: now + 2 * 86400)
    assert directory_status()['refresh_pending']
    assert not refresh_if_due(client, stage=True)
    assert refresh_if_due()
    assert load_directory()['routes'] == {'LTN': ['BUD']}
    assert directory_status()['age_seconds'] >= 86400
    client._request.assert_called_once()
