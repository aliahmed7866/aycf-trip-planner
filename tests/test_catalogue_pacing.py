"""Exercise catalogue transports and the real shared limiter with a test clock."""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

import direct_pdf
import station_resolver
import wizz_rate_limit as limits
from cache_db import ScanCacheDB
from termux import automated_morning

# The general test fixture stubs this function after test collection.
_wait_for_request = limits.wait_for_request


@pytest.fixture
def clock(monkeypatch, tmp_path):
    stamp = [100000.0]
    monkeypatch.setattr(limits, 'time', SimpleNamespace(
        time=lambda: stamp[0], sleep=lambda seconds: stamp.__setitem__(0, stamp[0] + seconds)))
    monkeypatch.setattr(limits, 'wait_for_request', _wait_for_request)
    monkeypatch.setenv('AYCF_CACHE_DIR', str(tmp_path))
    monkeypatch.setenv('AYCF_PDF_URL', direct_pdf.DEFAULT_PDF_URL)
    monkeypatch.setenv('AYCF_DISABLE_PUBLIC_STATION_MAP', 'false')
    return stamp


def reply(status, body=b'', **headers):
    response = requests.Response()
    response.status_code = status
    response.headers.update(headers)
    response._content = body
    return response


def test_pdf_throttle_reaches_scan_and_blocks_map_and_repeat_download(clock, tmp_path, monkeypatch):
    get = Mock(return_value=reply(429, **{'Retry-After':'7200'}))
    monkeypatch.setattr(direct_pdf.requests, 'get', get)
    session = Mock()
    monkeypatch.setattr(station_resolver.requests, 'Session', lambda: session)
    result = automated_morning._run_once(False, locked_db=ScanCacheDB())
    assert result['state'] == 'rate_limited'
    assert result['cooldown_until'] == clock[0] + 7200
    with pytest.raises(limits.WizzRateLimited):
        direct_pdf.download_pdf(tmp_path)
    with pytest.raises(limits.WizzRateLimited):
        station_resolver.prepare_required_stations(SimpleNamespace(station_ids={}), ['New station'])
    session.get.assert_not_called()
    get.assert_called_once()
    assert not (tmp_path/'direct-pdf/latest.pdf').exists()
    assert [event['operation'] for event in limits.rate_limit_events()] == ['catalogue']


@pytest.mark.parametrize('home_limited', [True, False])
def test_map_429_stops_remaining_candidates(clock, home_limited, monkeypatch):
    session = Mock()
    monkeypatch.setattr(station_resolver.requests, 'Session', lambda: session)
    responses = [] if home_limited else [reply(200, b'be.wizzair.com/23.1.2')]
    session.get.side_effect = [*responses, reply(429)]
    with pytest.raises(limits.WizzRateLimited) as caught:
        station_resolver.prepare_required_stations(SimpleNamespace(station_ids={}), ['New station'])
    assert caught.value.status['last_limit']['operation'] == 'stations'
    assert caught.value.status['cooldown_until'] == clock[0] + limits.BASE_COOLDOWN
    assert session.get.call_count == len(responses) + 1
    with pytest.raises(limits.WizzRateLimited):
        limits.wait_for_request()


def test_redirect_and_station_map_share_spacing_with_availability(clock, tmp_path, monkeypatch):
    start = clock[0]
    limits.wait_for_request()  # A scan worker just started a flight check.
    get = Mock(side_effect=[reply(302, Location='/current.pdf'), reply(200, b'%PDF fixture')])
    monkeypatch.setattr(direct_pdf.requests, 'get', get)
    assert direct_pdf.download_pdf(tmp_path).read_bytes() == b'%PDF fixture'
    assert all(not call.kwargs['allow_redirects'] for call in get.call_args_list)
    assert get.call_args.args[0] == 'https://multipass.wizzair.com/current.pdf'
    session = Mock()
    monkeypatch.setattr(station_resolver.requests, 'Session', lambda: session)
    session.get.side_effect = [reply(200, b'be.wizzair.com/23.1.2'), reply(404),
                               reply(200, b'{"cities":[{"iata":"BUD","name":"New station"}]}')]
    result = station_resolver.prepare_required_stations(SimpleNamespace(station_ids={}), ['New station'])
    assert not result['unresolved']
    assert limits.request_budget_status()['requests_60s'] == 6
    assert clock[0] - start == 5 * limits.BASE_INTERVAL


def test_non_wizz_pdf_mirror_remains_independent(clock, tmp_path, monkeypatch):
    get = Mock(return_value=reply(429))
    monkeypatch.setattr(direct_pdf.requests, 'get', get)
    with pytest.raises(requests.HTTPError):
        direct_pdf.download_pdf(tmp_path, 'https://wizzair.com.example.test/routes.pdf')
    get.assert_called_once()
    assert not limits.rate_limit_status()['blocked']
    assert limits.request_budget_status()['requests_24h'] == 0
