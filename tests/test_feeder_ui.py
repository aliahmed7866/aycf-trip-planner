from datetime import datetime, timedelta, timezone
from pathlib import Path

from flask import Flask, session
import pytest

import feeder_blueprint as web
from feeder_store import FeederStore
from navigation import navigation_context

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def page_app(tmp_path, monkeypatch):
    now = datetime.now(timezone.utc)
    day = (now + timedelta(days=1)).date().isoformat()
    first = day + 'T16:00:00+00:00'
    report = {'opportunities': [{
        'id': 'one', 'hub': 'BUD', 'hub_name': 'Budapest', 'feeder_dates': [day],
        'destination': 'KUT', 'destination_name': 'Kutaisi', 'country': 'Georgia',
        'first_departure': first, 'final_arrival': day + 'T19:00:00+00:00',
        'oldest_checked': now.isoformat(), 'wizz_legs': 1,
        'legs': [{'origin': 'BUD', 'destination': 'KUT', 'origin_name': 'Budapest',
                  'destination_name': 'Kutaisi', 'flight_number': 'W6123',
                  'departure': first, 'arrival': day + 'T19:00:00+00:00',
                  'departure_local': day + 'T18:00:00+02:00',
                  'arrival_local': day + 'T23:00:00+04:00', 'fetched_at': now.isoformat()}],
    }], 'incomplete': False, 'limited': False, 'scan_partial': False,
        'omitted_times': 0, 'stale_flights': 0}
    monkeypatch.setattr(web, 'feeder_opportunities', lambda *a, **kw: report)
    monkeypatch.delenv('AYCF_SERPAPI_KEY', raising=False)
    import feeder_free_store
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', lambda *a, **kw: {'offers': []})
    monkeypatch.setattr('feeder_google.fetch_google', lambda *a, **kw: [])
    store = FeederStore(tmp_path / 'feeders.sqlite3')
    app = Flask(__name__, template_folder=str(ROOT / 'templates'), static_folder=str(ROOT / 'static'))
    app.secret_key = 'test'
    app.config['TESTING'] = True
    app.context_processor(navigation_context)
    app.add_url_rule('/', 'index', lambda: 'planner')
    app.add_url_rule('/short-trips', 'short_trips.page', lambda: 'returns')
    def token():
        session['csrf_token'] = 'valid'
        return 'valid'
    app.jinja_env.globals['csrf_token'] = token
    from flask import request
    app.register_blueprint(web.create_feeder_blueprint(lambda: {'run_id': 'current', 'scope': {}},
                           object(), lambda: request.form.get('csrf_token') == session.get('csrf_token') == 'valid', store))
    app.config.update(FEEDER_TEST_STORE=store, FEEDER_TEST_DAY=day, FEEDER_TEST_REPORT=report)
    return app


def test_get_requires_no_provider_and_discloses_scope(page_app, monkeypatch):
    store = page_app.config['FEEDER_TEST_STORE']
    monkeypatch.setattr(store, 'refresh', lambda *a: pytest.fail('GET must not search'))
    monkeypatch.setattr(web, 'check_serpapi_account', lambda *a: pytest.fail('GET must not check account'))
    result = page_app.test_client().get('/feeder-trips')
    assert result.status_code == 200
    text = result.get_data(as_text=True)
    assert 'One way' in text and 'Short trips with a return' in text
    assert 'SerpApi is not connected' in text and 'Ryanair fare checks' in text
    assert 'Budapest BUD' in text and 'Kutaisi' in text
    assert 'aria-current="page">Manchester connections' in text


def test_account_check_requires_csrf_and_spends_no_fare_allowance(page_app, monkeypatch):
    store = page_app.config['FEEDER_TEST_STORE']
    calls = []
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'private-test-key')
    monkeypatch.setattr(store, 'refresh', lambda *a: pytest.fail('Account check must not search fares'))
    monkeypatch.setattr(web, 'check_serpapi_account', lambda key: calls.append(key) or {
        'state': 'ready', 'message': 'SerpApi key accepted. 218 account searches remaining.'})
    client = page_app.test_client()
    assert 'Test SerpApi connection' in client.get('/feeder-trips').get_data(as_text=True)
    assert calls == []
    assert client.post('/feeder-trips', data={'action': 'test_connection'}).status_code == 400
    assert calls == []
    response = client.post('/feeder-trips', data={'action': 'test_connection', 'csrf_token': 'valid'}, follow_redirects=True)
    assert response.status_code == 200 and calls == ['private-test-key']
    text = response.get_data(as_text=True)
    assert '218 account searches remaining' in text and 'private-test-key' not in text
    assert store.usage()['usage_24h'] == 0 and store.list_offers() == []


@pytest.mark.parametrize('failure,expected', [
    (web.ProviderError('invalid_key'), 'key'),
    (RuntimeError('private-key-in-url'), 'The account check could not complete.'),
])
def test_account_check_errors_are_safe_in_page(page_app, monkeypatch, failure, expected):
    def fail(key):
        raise failure
    monkeypatch.setattr(web, 'check_serpapi_account', fail)
    client = page_app.test_client()
    client.get('/feeder-trips')
    response = client.post('/feeder-trips', data={'action': 'test_connection', 'csrf_token': 'valid'}, follow_redirects=True)
    assert response.status_code == 200
    assert expected in response.get_data(as_text=True)
    assert 'private-key-in-url' not in response.get_data(as_text=True)


def test_refresh_requires_csrf_key_and_current_candidate(page_app, monkeypatch):
    client = page_app.test_client()
    client.get('/feeder-trips')
    store = page_app.config['FEEDER_TEST_STORE']
    calls = []
    monkeypatch.setattr(store, 'refresh', lambda *a: calls.append(a) or {'message': 'checked'})
    form = dict(action='refresh', hub='BUD', date=page_app.config['FEEDER_TEST_DAY'])
    assert client.post('/feeder-trips', data=form).status_code == 400
    form['csrf_token'] = 'valid'
    assert client.post('/feeder-trips', data=form).status_code == 400
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'private-test-key')
    assert client.post('/feeder-trips', data=dict(form, hub='WMI')).status_code == 400
    assert calls == []
    response = client.post('/feeder-trips', data=form)
    assert response.status_code == 302 and len(calls) == 1
    assert 'private-test-key' not in client.get('/feeder-trips').get_data(as_text=True)


def test_automatic_controls_persist_and_require_csrf_without_provider_calls(page_app, monkeypatch):
    from feeder_automation import automation_status
    store = page_app.config['FEEDER_TEST_STORE']
    monkeypatch.setattr(store, 'refresh', lambda *a: pytest.fail('Settings must not search'))
    client = page_app.test_client()
    client.get('/feeder-trips')
    assert automation_status(store)['enabled']
    assert client.post('/feeder-trips', data={'action': 'auto_pause'}).status_code == 400
    assert automation_status(store)['enabled']
    paused = client.post('/feeder-trips', data={'action': 'auto_pause', 'csrf_token': 'valid'}, follow_redirects=True)
    assert paused.status_code == 200
    assert 'Resume automatic checks' in paused.get_data(as_text=True)
    assert not automation_status(FeederStore(store.path))['enabled']
    resumed = client.post('/feeder-trips', data={'action': 'auto_resume', 'csrf_token': 'valid'}, follow_redirects=True)
    assert resumed.status_code == 200
    assert 'Pause automatic checks' in resumed.get_data(as_text=True)
    assert automation_status(store)['enabled']


def manual_form(day):
    return dict(action='add', csrf_token='valid', hub='BUD', airline='Ryanair', flight_number='FR1234',
                departure=day+'T07:00', arrival=day+'T11:00', price_gbp='29.99', checked_now='yes')


def test_manual_fare_forms_priced_trip_and_delete_is_protected(page_app):
    client = page_app.test_client()
    client.get('/feeder-trips')
    response = client.post('/feeder-trips', data=manual_form(page_app.config['FEEDER_TEST_DAY']), follow_redirects=True)
    assert response.status_code == 200
    text = response.get_data(as_text=True)
    assert '1 priced connection' in text and '£29.99' in text and 'Manually checked' in text
    assert 'airport local times' in text
    store = page_app.config['FEEDER_TEST_STORE']
    offer = store.list_offers()[0]
    assert client.post('/feeder-trips', data=dict(action='delete', offer_id=offer['id'])).status_code == 400
    assert len(store.list_offers()) == 1
    assert client.post('/feeder-trips', data=dict(action='delete', offer_id=offer['id'], csrf_token='valid')).status_code == 302
    assert store.list_offers() == []


@pytest.mark.parametrize('change', [{'checked_now': ''}, {'price_gbp': 'NaN'}, {'arrival': 'broken'},
                                    {'departure': '2020-01-01T07:00'}, {'hub': 'WMI'}])
def test_bad_manual_quotes_do_not_write(page_app, change):
    client = page_app.test_client()
    client.get('/feeder-trips')
    assert client.post('/feeder-trips', data=manual_form(page_app.config['FEEDER_TEST_DAY']) | change).status_code == 400
    assert page_app.config['FEEDER_TEST_STORE'].list_offers() == []


@pytest.mark.parametrize('width', [320, 390, 1280])
def test_feeder_browser(page_app, width, tmp_path, monkeypatch):
    playwright = pytest.importorskip('playwright.sync_api')
    import os
    import threading
    from werkzeug.serving import make_server
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'browser-test-key')
    monkeypatch.setattr(web, 'check_serpapi_account', lambda key: {
        'state': 'ready', 'message': 'SerpApi key accepted. 218 account searches remaining.'})
    server = make_server('127.0.0.1', 0, page_app)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        with playwright.sync_playwright() as p:
            browser = p.chromium.launch()
            try:
                page = browser.new_page(viewport={'width': width, 'height': 1000})
                page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips')
                page.locator('#fare-settings > summary').click()
                page.locator('#serpapi-source summary').click()
                page.get_by_role('button', name='Test SerpApi connection', exact=True).click()
                playwright.expect(page.get_by_text('SerpApi key accepted. 218 account searches remaining.', exact=True)).to_be_visible()
                page.locator('#fare-settings > summary').click()
                page.locator('#serpapi-source summary').click()
                page.get_by_role('button', name='Pause automatic checks', exact=True).click()
                page.locator('#fare-settings > summary').click()
                page.locator('#serpapi-source summary').click()
                playwright.expect(page.get_by_role('button', name='Resume automatic checks', exact=True)).to_be_visible()
                page.get_by_role('button', name='Resume automatic checks', exact=True).click()
                page.get_by_text('Save a fare you have checked', exact=True).click()
                page.get_by_label('Flight number', exact=True).fill('FR1234')
                page.get_by_label('Departure · Manchester local time', exact=True).fill(page_app.config['FEEDER_TEST_DAY']+'T07:00')
                page.get_by_label('Arrival · hub local time', exact=True).fill(page_app.config['FEEDER_TEST_DAY']+'T11:00')
                page.get_by_label('Fare in GBP · less than £40', exact=True).fill('29.99')
                page.get_by_text('I have just checked this fare and these flight times.', exact=True).click()
                page.get_by_role('button', name='Save fare and match', exact=True).click()
                playwright.expect(page.get_by_role('heading', name='1 priced connection', exact=True)).to_be_visible()
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
                if os.environ.get('BROWSER_ARTIFACT_DIR'):
                    path = Path(os.environ['BROWSER_ARTIFACT_DIR'])
                    path.mkdir(exist_ok=True, parents=True)
                    page.evaluate("window.scrollTo({top:0,behavior:'instant'})")
                    page.screenshot(path=str(path / f'feeder-connections-{width}.png'), full_page=True)
            finally:
                browser.close()
    finally:
        server.shutdown()
        worker.join(timeout=5)


def test_keyless_flow_csrf_preferences_and_existing_serpapi_credentials(page_app, monkeypatch):
    from feeder_free_store import FreeFareFeed
    import feeder_free_store
    calls=[]
    day=page_app.config['FEEDER_TEST_DAY']
    store=page_app.config['FEEDER_TEST_STORE']
    def free_provider(requested,now=None):
        calls.append(requested)
        return {'offers':[{'origin':'MAN','destination':'BUD','airline':'Ryanair','flight_number':'FR42',
            'departure':day+'T07:00:00+00:00','arrival':day+'T10:00:00+01:00',
            'price_gbp':'25.00','observed_at':now.isoformat()}]}
    monkeypatch.setattr(feeder_free_store,'fetch_ryanair_day',free_provider)
    monkeypatch.setenv('AYCF_SERPAPI_KEY','saved-private-key')
    client=page_app.test_client()
    assert client.get('/feeder-trips').status_code==200 and calls==[]
    assert client.post('/feeder-trips',data={'action':'refresh_free'}).status_code==400 and calls==[]
    result=client.post('/feeder-trips',data={'action':'refresh_free','csrf_token':'valid'},follow_redirects=True)
    assert result.status_code==200 and '1 priced connection' in result.text
    assert calls==[day] and store.usage()['usage_24h']==0
    assert 'saved-private-key' not in result.text
    result=client.get('/feeder-trips?sort=duration&leave_on='+day)
    assert '1 priced connection' in result.text
    assert client.get('/feeder-trips?leave_on=2020-01-01').status_code==200
    result=client.post('/feeder-trips?leave_on=2020-01-01',data={'action':'refresh_free','csrf_token':'valid'})
    assert result.status_code==400 and calls==[day]
    assert FreeFareFeed(store).status()['enabled']
    assert client.post('/feeder-trips',data={'action':'free_pause'}).status_code==400
    client.post('/feeder-trips',data={'action':'free_resume','csrf_token':'valid'})
    assert FreeFareFeed(store).status()['enabled']
    client.post('/feeder-trips',data={'action':'free_pause','csrf_token':'valid'})
    assert not FreeFareFeed(store).status()['enabled']
    assert calls==[day]


def test_automatic_endpoint_is_read_only_until_csrf_post_and_respects_pause(page_app, monkeypatch):
    import feeder_free_store
    calls = []
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day',
                        lambda day, now=None: calls.append(day) or {'offers': []})
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'keep-private-existing-key')
    client = page_app.test_client()
    client.get('/feeder-trips')
    status = client.get('/feeder-trips/ryanair')
    assert status.status_code == 200 and status.json['plan']['state'] == 'due'
    assert status.headers['Cache-Control'] == 'no-store'
    assert calls == []
    assert client.post('/feeder-trips/ryanair').status_code == 400
    assert client.post('/feeder-trips/ryanair?country=invalid', data={'csrf_token': 'valid'}).status_code == 400
    client.post('/feeder-trips', data={'action': 'free_pause', 'csrf_token': 'valid'})
    paused = client.post('/feeder-trips/ryanair', data={'csrf_token': 'valid'})
    assert paused.json['plan']['state'] == 'paused' and calls == []
    client.post('/feeder-trips', data={'action': 'free_resume', 'csrf_token': 'valid'})
    # Request bodies cannot inject arbitrary dates; current AYCF targets are authoritative.
    checked = client.post('/feeder-trips/ryanair', data={'csrf_token': 'valid', 'date': '2027-01-01'})
    assert checked.json['changed'] and checked.json['plan']['state'] == 'ready'
    assert calls == [page_app.config['FEEDER_TEST_DAY']]
    assert 'keep-private-existing-key' not in checked.text
    assert page_app.config['FEEDER_TEST_STORE'].usage()['usage_24h'] == 0
    again = client.post('/feeder-trips/ryanair', data={'csrf_token': 'valid'})
    assert not again.json['changed'] and len(calls) == 1


def test_automatic_endpoint_waits_for_useful_dates_and_reports_cooldown(page_app, monkeypatch):
    import feeder_free_store
    calls = []
    def unavailable(day, now=None):
        calls.append(day)
        raise RuntimeError('private-provider-diagnostic')
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', unavailable)
    client = page_app.test_client()
    client.get('/feeder-trips')
    waiting = client.post('/feeder-trips/ryanair?leave_on=2020-01-01', data={'csrf_token': 'valid'})
    assert waiting.json['plan']['state'] == 'waiting' and not calls
    failed = client.post('/feeder-trips/ryanair', data={'csrf_token': 'valid'})
    assert failed.json['plan']['state'] == 'cooling'
    assert failed.json['plan']['next_due'] and not failed.json['plan']['due_dates']
    assert 'private-provider-diagnostic' not in failed.text
    client.post('/feeder-trips/ryanair', data={'csrf_token': 'valid'})
    assert len(calls) == 1


def test_keyless_browser_updates_without_click_reload_or_losing_input(page_app, monkeypatch):
    import feeder_free_store
    import threading
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    calls, started, finish = [], threading.Event(), threading.Event()
    def check(day, now=None):
        calls.append(day)
        started.set()
        assert finish.wait(20), 'Browser must release the fixture provider'
        return {'offers': [{'origin': 'MAN', 'destination': 'BUD', 'airline': 'Ryanair', 'flight_number': 'FR1234',
            'departure': day+'T07:00:00+00:00', 'arrival': day+'T10:00:00+01:00',
            'price_gbp': '29.99', 'observed_at': now.isoformat(), 'booking_url': 'https://www.ryanair.com/'}]}
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', check)
    server = make_server('127.0.0.1', 0, page_app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try:
        with playwright.sync_playwright() as p:
            browser = p.chromium.launch()
            page = browser.new_page(viewport={'width': 390, 'height': 844})
            errors = []; page.on('pageerror', lambda e: errors.append(str(e)))
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips')
            page.evaluate('window.noReloadMarker = 42')
            playwright.expect(page.locator('[data-auto-message]')).to_contain_text('background')
            assert started.wait(2) and calls == [page_app.config['FEEDER_TEST_DAY']]
            page.get_by_text('Save a fare you have checked', exact=True).click()
            page.get_by_label('Flight number', exact=True).fill('FR5678')
            # A second tab observes the shared lease and does not duplicate the request.
            second = browser.new_page()
            second.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips')
            playwright.expect(second.locator('[data-auto-message]')).to_contain_text('background')
            assert len(calls) == 1
            finish.set()
            playwright.expect(page.get_by_role('heading', name='1 priced connection', exact=True)).to_be_attached()
            assert page.evaluate('window.noReloadMarker') == 42
            assert page.get_by_label('Flight number', exact=True).input_value() == 'FR5678'
            assert page.locator('#manual-fare').evaluate('(node) => node.open')
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            assert not errors and len(calls) == 1
            # A new onward scan must rematch even with unchanged Ryanair dates.
            page_app.config['FEEDER_TEST_REPORT']['opportunities'][0]['legs'][0]['flight_number'] = 'W6999'
            page.bring_to_front()
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            playwright.expect(page.get_by_text('W6999 · airport local times', exact=True)).to_be_attached()
            assert page.evaluate('window.noReloadMarker') == 42 and len(calls) == 1
            page.locator('#fare-settings > summary').click()
            page.get_by_role('button', name='Pause free checks', exact=True).click()
            playwright.expect(page.get_by_role('button', name='Resume free checks', exact=True)).to_be_visible()
            page.reload()
            playwright.expect(page.locator('[data-auto-message]')).to_contain_text('paused')
            assert len(calls) == 1
            browser.close()
    finally:
        finish.set(); server.shutdown(); thread.join(5)


def test_snapshot_revision_changes_when_a_saved_fare_expires(page_app, monkeypatch):
    import feeder_trips
    client = page_app.test_client()
    client.get('/feeder-trips')
    client.post('/feeder-trips', data=manual_form(page_app.config['FEEDER_TEST_DAY']))
    before = client.get('/feeder-trips/ryanair').json['plan']
    future = datetime.now(timezone.utc) + timedelta(hours=7)
    monkeypatch.setattr(feeder_trips, '_now', lambda now=None: future)
    after = client.get('/feeder-trips/ryanair').json['plan']
    assert after['revision'] != before['revision']
    assert after['due_dates'] == before['due_dates']
    assert '0 priced connections' in client.get('/feeder-trips').text


def test_free_google_and_combined_checks_require_current_exact_targets(page_app, monkeypatch):
    from unittest.mock import Mock
    from copy import deepcopy
    from feeder_google import PageError
    lookup = Mock(side_effect=PageError('blocked'))
    monkeypatch.setattr('feeder_google.fetch_google', lookup)
    client = page_app.test_client()
    day = page_app.config['FEEDER_TEST_DAY']
    form = dict(action='google_page', hub='BUD', date=day)
    client.get('/feeder-trips')
    assert client.post('/feeder-trips', data=form).status_code == 400
    form['csrf_token'] = 'valid'
    assert client.post('/feeder-trips', data=dict(form, hub='WMI')).status_code == 400
    assert client.post('/feeder-trips', data=dict(form, date='2025-01-01')).status_code == 400
    lookup.assert_not_called()
    result = client.post('/feeder-trips', data=form, follow_redirects=True)
    assert 'Google needs a browser' in result.text and 'skyscanner.net/transport/flights/man/bud' in result.text
    assert 'Check Google · free' not in result.text
    lookup.assert_called_once()
    store = page_app.config['FEEDER_TEST_STORE']
    assert store.usage()['usage_24h'] == 0
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'hidden-secret')
    refresh = Mock(return_value=dict(message='checked'))
    monkeypatch.setattr(store, 'refresh', refresh)
    form.update(action='compare', airports=['BUD', 'WAW'])
    assert client.post('/feeder-trips', data=form).status_code == 400
    refresh.assert_not_called()
    options = page_app.config['FEEDER_TEST_REPORT']['opportunities']
    second = deepcopy(options[0])
    second.update(id='two', hub='WAW', hub_name='Warsaw')
    second['legs'][0]['origin'] = 'WAW'
    options.append(second)
    result = client.get('/feeder-trips')
    assert 'Compare 2 airports' in result.text and 'hidden-secret' not in result.text
    assert client.post('/feeder-trips', data=form).status_code == 302
    refresh.assert_called_once_with(('BUD','WAW'), day, 'hidden-secret')


def test_manchester_phone_paste_confirms_and_matches_without_retyping_date(page_app, monkeypatch):
    import threading
    from werkzeug.serving import make_server
    from feeder_free_store import FreeFareFeed
    playwright = pytest.importorskip('playwright.sync_api')
    store = page_app.config['FEEDER_TEST_STORE']
    FreeFareFeed(store).set_enabled(False)
    server = make_server('127.0.0.1', 0, page_app, threaded=True)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    day = page_app.config['FEEDER_TEST_DAY']
    try:
        with playwright.sync_playwright() as p:
            browser = p.chromium.launch()
            page = browser.new_page(viewport={'width':320, 'height':750})
            page.set_default_timeout(6000)
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips')
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            page.locator('[data-enter-hub]').click()
            text = page.locator('#fare-text')
            read = page.locator('#fare-read')
            text.fill('MAN → WMI 07:00 – 11:30 Ryanair FR1234 £30')
            read.click()
            assert 'do not match' in page.locator('#fare-help').inner_text()
            text.fill('MAN → BUD 07:00 – 11:30 Ryanair FR1234 £40')
            read.click()
            assert 'outside' in page.locator('#fare-help').inner_text()
            text.fill('MAN → BUD 9:30 PM – 1:05 AM +1 easyJet U2123 £30.50')
            read.click()
            tomorrow = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
            assert page.locator('#fare-arrival').input_value() == tomorrow+'T01:05'
            text.fill('MAN → BUD · 07:00 – 10:30 · easyJet U2 1234 · £33.95')
            read.click()
            assert page.locator('#fare-hub').input_value() == 'BUD'
            assert page.locator('#fare-airline').input_value() == 'easyJet'
            assert page.locator('#fare-number').input_value() == 'U21234'
            assert page.locator('#fare-departure').input_value() == day+'T07:00'
            assert page.locator('#fare-price').input_value() == '33.95'
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            assert not store.list_offers()
            page.get_by_role('checkbox').check()
            page.get_by_role('button', name='Save fare and match').click()
            playwright.expect(page.get_by_role('heading', name='1 priced connection')).to_be_visible()
            assert len(store.list_offers()) == 1
            assert 'MAN → BUD → KUT' in page.locator('#connections').inner_text()
            browser.close()
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=5)


def test_four_days_including_empty_dates_and_google_pause_persist(page_app, monkeypatch):
    import feeder_free_store
    from short_trips import UK_ZONE
    from unittest.mock import Mock
    report = page_app.config['FEEDER_TEST_REPORT']
    today = datetime.now(UK_ZONE).date()
    days = [(today+timedelta(days=i)).isoformat() for i in range(4)]
    report.update(window_start=days[0], window_end=days[-1], opportunities=[], scan_partial=True)
    client = page_app.test_client()
    provider = Mock(return_value={'offers':[]})
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', provider)
    assert 'class="fare-list" hidden' in client.get('/feeder-trips').text
    assert client.get('/feeder-trips/ryanair').json['plan']['due_dates'] == days
    provider.assert_not_called()
    assert client.post('/feeder-trips', data={'action':'google_pause'}).status_code == 400
    client.post('/feeder-trips', data={'action':'google_pause','csrf_token':'valid'})
    assert not feeder_free_store.FreeFareFeed(page_app.config['FEEDER_TEST_STORE']).status()['google_enabled']
    result = client.post('/feeder-trips/ryanair?leave_on='+days[-1], data={'csrf_token':'valid'})
    assert result.json['plan']['checked_count'] == 4
    assert [call.args[0] for call in provider.call_args_list] == days
    rendered = client.get('/feeder-trips').text
    assert 'No recent onward flights yet' in rendered and '4/4' in rendered
    assert 'Enable Google fallback' in rendered and 'No current prices returned' in rendered
    client.post('/feeder-trips', data={'action':'google_resume','csrf_token':'valid'})
    assert feeder_free_store.FreeFareFeed(page_app.config['FEEDER_TEST_STORE']).status()['google_enabled']


def test_phone_four_date_prices_filtering_and_over_budget_explanation(page_app, monkeypatch):
    import feeder_free_store
    import threading
    from short_trips import UK_ZONE
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    start = datetime.now(UK_ZONE).date()
    days = [(start+timedelta(days=i)).isoformat() for i in range(4)]
    report = page_app.config['FEEDER_TEST_REPORT']
    report.update(window_start=days[0], window_end=days[-1])
    # This fixture should use a full local day, including at 23:00 UTC in summer.
    option = report['opportunities'][0]
    option.update(feeder_dates=[days[1]], first_departure=days[1]+'T16:00Z', final_arrival=days[1]+'T19:00Z')
    calls = []
    def fetch(day, now=None):
        calls.append(day)
        if day == days[0]:
            return {'offers':[]}
        return {'offers':[dict(origin='MAN', destination='BUD', airline='Ryanair', flight_number='FR123',
                    departure=day+'T07:00Z', arrival=day+'T09:30Z',
                    observed_at=now.isoformat(), price_gbp='47.50' if day == days[1] else '28.99')]}
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', fetch)
    server = make_server('127.0.0.1', 0, page_app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as p:
            browser = p.chromium.launch()
            page = browser.new_page(viewport={'width':320,'height':800})
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips?sort=duration')
            cards = page.locator('.fare-days a')
            playwright.expect(cards).to_have_count(4)
            playwright.expect(cards.nth(0)).to_contain_text('No fares')
            playwright.expect(cards.nth(1)).to_contain_text('£47.50')
            playwright.expect(cards.nth(3)).to_contain_text('£28.99')
            assert calls == days
            cards.nth(1).click()
            playwright.expect(page.locator('.fare-days a[aria-current=date]')).to_have_attribute('data-day', days[1])
            assert 'sort=duration' in page.url
            playwright.expect(page.locator('.fare-miss')).to_contain_text('Over budget')
            playwright.expect(page.locator('#matches-title')).to_have_text('0 priced connections')
            page.locator('.fare-list summary').click()
            playwright.expect(page.locator('.fare-line')).to_have_count(1)
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            page.locator('.fare-reset').click()
            playwright.expect(page.locator('.fare-day')).to_have_count(3)
            playwright.expect(cards).to_have_count(4)
            assert calls == days
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_single_day_updates_use_fallback_only_for_gaps_and_always_respect_pause(page_app, monkeypatch):
    from feeder_free_store import FreeFareFeed
    from unittest.mock import Mock
    day = page_app.config['FEEDER_TEST_DAY']
    store = page_app.config['FEEDER_TEST_STORE']
    feed = FreeFareFeed(store)
    client = page_app.test_client()
    finder = Mock(return_value={'offers': []})
    fallback = Mock(return_value=[])
    monkeypatch.setattr('feeder_free_store.fetch_ryanair_day', finder)
    monkeypatch.setattr('feeder_google.fetch_google', fallback)
    endpoint = '/feeder-trips/ryanair'
    client.get('/feeder-trips')
    request = dict(step='fallback', csrf_token='valid', hub='WMI', date='2025-01-01')
    assert client.post(endpoint, data={'step': 'fallback'}).status_code == 400
    assert not client.get(endpoint).json['plan']['fallback_dates']
    assert not client.post(endpoint, data=request).json['changed']
    finder.assert_not_called()
    fallback.assert_not_called()
    assert client.post(endpoint, data=dict(request, step='next')).json['plan']['fallback_dates'] == [day]
    assert finder.call_count == 1
    feed.set_google_enabled(False)
    assert not client.post(endpoint, data=request).json['changed']
    feed.set_google_enabled(True)
    feed.set_enabled(False)
    assert not client.post(endpoint, data=request).json['changed']
    fallback.assert_not_called()
    feed.set_enabled(True)
    assert client.post(endpoint, data=request).json['changed']
    assert not client.post(endpoint, data=request).json['changed']
    assert fallback.call_count == 1 and fallback.call_args.args == ('BUD', day)
    assert store.usage()['usage_24h'] == 0


def test_phone_shows_fares_as_they_arrive_and_keeps_filter_and_matching_times(page_app, monkeypatch):
    import threading
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    day = page_app.config['FEEDER_TEST_DAY']
    arrived, release = threading.Event(), threading.Event()
    sources, steps = [], []

    @page_app.before_request
    def record_steps():
        from flask import request
        if request.path == "/feeder-trips/ryanair":
            steps.append((request.method, request.form.get("step")))

    def quote(now, number, price, hour):
        return dict(origin='MAN', destination='BUD', airline='easyJet' if number.startswith('U2') else 'Ryanair',
                    flight_number=number, price_gbp=price, departure=f'{day}T{hour:02d}:00Z',
                    arrival=f'{day}T{hour+2:02d}:00Z', observed_at=now.isoformat())

    def finder(date, now=None):
        sources.append(('Ryanair', date))
        # Cheap flights arrive too late for the 16:00 UTC AYCF departure.
        return {'offers': [quote(now, 'FR100', '11.99', 13), quote(now, 'FR101', '14.50', 14)],
                'over_budget': [quote(now, 'FR103', '55.00', 6)]}

    def fallback(hub, date, now=None):
        sources.append((hub, date))
        arrived.set()
        assert release.wait(15)
        return [quote(now, 'U21234', '27.05', 7) | {'source': 'Google Flights (indicative)'}]

    monkeypatch.setattr('feeder_free_store.fetch_ryanair_day', finder)
    monkeypatch.setattr('feeder_google.fetch_google', fallback)
    server = make_server('127.0.0.1', 0, page_app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as p:
            browser = p.chromium.launch()
            page = browser.new_page(viewport={'width': 320, 'height': 730})
            page.set_default_timeout(7000)
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips?leave_on={day}&sort=duration')
            page.evaluate('window.samePage = true')
            assert arrived.wait(7)
            assert steps == [("POST", "next"), ("POST", "fallback")]
            expect = playwright.expect
            expect(page.locator('#matches-title')).to_have_text('0 priced connections')
            expect(page.locator('.fare-line:visible')).to_have_count(3)
            expect(page.locator('.higher-fares')).to_contain_text('1 more connection')
            page.locator('#fare-filter').fill('easyJet')
            expect(page.locator('[data-filter-count]')).to_contain_text('No matching')
            release.set()
            expect(page.locator('#matches-title')).to_have_text('1 priced connection')
            expect(page.locator('#fare-filter')).to_have_value('easyJet')
            expect(page.locator('.fare-line:visible')).to_have_count(1)
            expect(page.locator('.fare-line:visible')).to_contain_text('£27.05')
            expect(page.locator('.fare-line:visible')).to_contain_text('Fits AYCF')
            expect(page.locator('.manchester-trip')).to_contain_text('MAN → BUD → KUT')
            expect(page.locator('.manchester-trip')).to_contain_text('7h 00m at BUD')
            expect(page.locator('.manchester-trip')).to_contain_text('€9.99 AYCF')
            expect(page.locator('.fare-days')).to_contain_text('£27.05')
            assert page.evaluate('window.samePage')
            page.locator('#fare-filter').fill('')
            page.locator('[data-show-fares]').click()
            expect(page.locator('.fare-line:visible')).to_have_count(4)
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            page.get_by_role('link', name='All prices', exact=True).click()
            expect(page.locator('#matches-title')).to_have_text('2 priced connections')
            expect(page.locator('#connections')).to_contain_text('£55.00')
            assert 'sort=duration' in page.url and f'leave_on={day}' in page.url
            assert sources == [('Ryanair', day), ('BUD', day)]
            assert not errors
            browser.close()
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join(5)


def test_two_aycf_legs_show_each_wait_and_both_fees_in_the_journey(page_app):
    day = page_app.config['FEEDER_TEST_DAY']
    option = page_app.config['FEEDER_TEST_REPORT']['opportunities'][0]
    first = option['legs'][0]
    second = dict(first, flight_number='W6333', origin='WAW', origin_name='Warsaw Chopin',
                  departure=day+'T21:00Z', arrival=day+'T23:00Z',
                  departure_local=day+'T22:00+01:00', arrival_local=day+'T23:00Z')
    first.update(destination='WAW', destination_name='Warsaw Chopin',
                 arrival=day+'T17:30Z', arrival_local=day+'T18:30+01:00')
    option.update(wizz_legs=2, final_arrival=second['arrival'], legs=[first, second])
    client = page_app.test_client()
    client.get('/feeder-trips')
    response = client.post('/feeder-trips', data=manual_form(day), follow_redirects=True)
    assert response.status_code == 200
    assert 'MAN → BUD → WAW → KUT' in response.text
    assert '3h 30m at WAW' in response.text
    assert '£29.99' in response.text and '€19.98 AYCF' in response.text


def test_cash_lookup_without_scan_is_explicit_exact_and_requires_csrf(page_app,monkeypatch):
    from feeder_kiwi import lookup_days
    from feeder_trips import KIWI_SOURCE
    from unittest.mock import Mock
    page_app.config['FEEDER_TEST_REPORT']['opportunities'] = []
    day = lookup_days()[1]
    quote = dict(origin='MAN',destination='BCN',airline='Vueling',flight_number='VY123',
                 price_gbp=45, departure=day+'T07:30Z',arrival=day+'T09:50Z',
                 observed_at=datetime.now(timezone.utc).isoformat(),source=KIWI_SOURCE)
    client = page_app.test_client()
    provider = Mock(return_value=([quote], False))
    monkeypatch.setattr('feeder_kiwi.fetch_kiwi', provider)
    assert 'Find fares · free' in client.get('/feeder-trips').text
    form = dict(action='lookup', hub='Barcelona', date='all')
    assert client.post('/feeder-trips',data=form).status_code == 400
    form['csrf_token']='valid'
    for change in [dict(hub='MIL'),dict(hub='MAN'),dict(hub='LON'),dict(hub='BCN,BUD'),
                   dict(hub='https://invalid'),dict(date='2039-08-31')]:
        assert client.post('/feeder-trips',data=dict(form, **change)).status_code == 400
    provider.assert_not_called()
    result = client.post('/feeder-trips', data=form, follow_redirects=True)
    assert result.status_code == 200
    assert 'MAN → BCN · Barcelona' in result.text and 'VY123' in result.text
    assert '£45.00' in result.text and 'No onward match' in result.text
    assert '0 priced connections' in result.text
    client.get('/feeder-trips?via=BCN&budget=all')
    client.get('/feeder-trips/ryanair?via=BCN')
    client.post('/feeder-trips', data=form, follow_redirects=True)
    assert provider.call_count == 1 and provider.call_args.args == ('BCN',lookup_days())
    assert not page_app.config['FEEDER_TEST_STORE'].usage()['usage_24h']


def test_airline_lookup_on_phone_connects_and_filters_without_extra_search(page_app,monkeypatch):
    import threading
    from werkzeug.serving import make_server
    from feeder_free_store import FreeFareFeed
    from feeder_trips import KIWI_SOURCE
    playwright = pytest.importorskip('playwright.sync_api')
    day = page_app.config['FEEDER_TEST_DAY']
    store = page_app.config['FEEDER_TEST_STORE']
    FreeFareFeed(store).set_enabled(False)
    calls = []
    started, release = threading.Event(), threading.Event()
    def lookup(hub, days, now):
        calls.append((hub,days))
        started.set()
        assert release.wait(15)
        def flight(name,number,price,hour):
            return dict(origin='MAN',destination='BUD',airline=name,flight_number=number,
                        price_gbp=price,departure=f'{day}T{hour:02d}:00Z',arrival=f'{day}T{hour+2:02d}:00Z',
                        observed_at=now.isoformat(),source=KIWI_SOURCE)
        return [flight('easyJet','U21001',22,13),flight('Vueling','VY101',29,7),
                flight('Jet2','LS100',42,6)],False
    monkeypatch.setattr('feeder_kiwi.fetch_kiwi',lookup)
    store.save_offer(dict(origin='MAN',destination='BUD',airline='Vueling',flight_number='VY101',
                          price_gbp=30,departure=day+'T07:00Z',arrival=day+'T09:00Z',
                          observed_at=datetime.now(timezone.utc).isoformat(),source='Manually checked'))
    server = make_server('127.0.0.1',0,page_app,threaded=True)
    thread = threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as p:
            browser=p.chromium.launch()
            page=browser.new_page(viewport={'width':320,'height':760})
            page.set_default_timeout(7000)
            errors=[]
            page.on('pageerror',lambda e:errors.append(str(e)))
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips')
            assert not calls
            page.locator('.hub-list > summary').click()
            page.get_by_role('button',name='Compare airlines · free').click()
            expect=playwright.expect
            assert started.wait(5)
            preview = page.locator('#lookup-progress')
            expect(preview).to_be_visible()
            expect(preview).to_contain_text('Checking MAN → BUD')
            expect(preview).to_contain_text('Saved · ' + day)
            expect(preview).to_contain_text('£30.00')
            expect(page.get_by_role('button', name='Find fares · free')).to_be_disabled()
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            assert calls == [('BUD', [day])]
            release.set()
            expect(page.locator('#lookup-airport')).to_have_value('BUD')
            expect(page.locator('#lookup-date')).to_have_value(day)
            expect(page.locator('#matches-title')).to_have_text('1 priced connection')
            expect(page.locator('#connections')).to_contain_text('VY101')
            expect(page.locator('#fare-results')).to_contain_text('£30.00')
            expect(page.locator('#fare-results')).to_contain_text('2h short')
            expect(page.locator('#fare-results')).to_contain_text('Over budget · fits AYCF')
            page.locator('#fare-filter').fill('easy jet')
            expect(page.locator('.fare-line:visible')).to_have_count(1)
            expect(page.locator('[data-alternative]')).to_be_hidden()
            page.get_by_role('link',name='All prices',exact=True).click()
            expect(page.locator('#matches-title')).to_have_text('2 priced connections')
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            page.locator('.hub-list > summary').click()
            page.locator('[data-enter-hub]').click()
            page.locator('#fare-text').fill('MAN → BUD · 07:00 – 10:30 · Vueling VY 123 · £31')
            page.locator('#fare-read').click()
            expect(page.locator('#fare-airline')).to_have_value('Vueling')
            expect(page.locator('#fare-number')).to_have_value('VY123')
            page.locator('#fare-text').fill('MAN → BUD · 07:00 – 10:30 · easyJet EZY1234 · £53.95')
            page.locator('#fare-read').click()
            expect(page.locator('#fare-airline')).to_have_value('easyJet')
            expect(page.locator('#fare-number')).to_have_value('U21234')
            expect(page.locator('#fare-price')).to_have_value('53.95')
            page.locator('#fare-text').fill('MAN → BUD · 07:00 – 10:30 · Ryanair VY 123 · £31')
            page.locator('#fare-read').click()
            expect(page.locator('#fare-help')).to_contain_text('Check the airline')
            assert calls == [('BUD',[day])] and not errors and not store.usage()['usage_24h']
            browser.close()
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_manual_all_prices_opt_in_and_airline_number_validation(page_app):
    client = page_app.test_client()
    client.get('/feeder-trips')
    form = dict(manual_form(page_app.config['FEEDER_TEST_DAY']), airline='Vueling',
                flight_number='VLG 123', price_gbp='40')
    assert client.post('/feeder-trips', data=form).status_code == 400
    assert client.post('/feeder-trips?budget=all',data=dict(form,airline='Jet2')).status_code == 400
    response = client.post('/feeder-trips?budget=all',data=form,follow_redirects=True)
    assert '1 priced connection' in response.text and 'VY123' in response.text
    assert '0 priced connections' in client.get('/feeder-trips').text


def test_inline_lookup_validates_before_search_and_does_not_replay_planner(page_app, monkeypatch):
    from unittest.mock import Mock
    from urllib.parse import parse_qs, urlsplit
    from feeder_kiwi import lookup_days

    client = page_app.test_client()
    client.get('/feeder-trips')
    provider = Mock(return_value=([], False))
    monkeypatch.setattr('feeder_kiwi.fetch_kiwi', provider)
    monkeypatch.setattr(web, 'feeder_opportunities', lambda *a, **kw: pytest.fail('Unexpected scan read'))
    day = lookup_days()[1]
    form = dict(action='lookup', inline='1', hub='Barcelona', date=day, csrf_token='valid')
    for change in [dict(csrf_token=''), dict(hub='MIL'), dict(date='2030-01-01')]:
        result = client.post('/feeder-trips', data=dict(form, **change))
        assert result.status_code == 400 and result.json['message']
    provider.assert_not_called()
    result = client.post('/feeder-trips?budget=all', data=form)
    assert result.status_code == 200 and 'no matching direct fares' in result.json['message']
    url = urlsplit(result.json['url'])
    assert not url.netloc and url.path == '/feeder-trips' and url.fragment == 'lookup-results'
    query = parse_qs(url.query)
    assert query['via'] == ['BCN'] and query['leave_on'] == [day] and query['budget'] == ['all']
    assert client.post('/feeder-trips?budget=all', data=form).json == result.json
    assert provider.call_count == 1 and provider.call_args.args == ('BCN', [day])
    for action in ('free_pause', 'google_resume', 'auto_pause'):
        assert client.post('/feeder-trips', data=dict(action=action, csrf_token='valid')).status_code == 302


@pytest.mark.parametrize('price,covered', [('29.99', True), ('40.00', False)])
def test_status_uses_one_fare_snapshot_for_all_hubs_and_strict_fallback(page_app, monkeypatch, price, covered):
    from unittest.mock import Mock
    import feeder_trips

    client = page_app.test_client()
    client.get('/feeder-trips')
    day = page_app.config['FEEDER_TEST_DAY']
    form = dict(manual_form(day), price_gbp=price)
    assert client.post('/feeder-trips?budget=all', data=form).status_code == 302
    store = page_app.config['FEEDER_TEST_STORE']
    with store._connection() as db:
        db.execute('''INSERT INTO free_fare_searches(day, state, checked, message)
                      VALUES(?, 'complete', ?, 'Checked')''', (day, datetime.now(timezone.utc).timestamp()))
    get_offers = Mock(wraps=store.list_offers)
    normalize = Mock(wraps=feeder_trips.normalize_offer)
    monkeypatch.setattr(store, 'list_offers', get_offers)
    monkeypatch.setattr(feeder_trips, 'normalize_offer', normalize)
    # The selected airport must not hide an existing BUD connection from
    # automatic checks. £40 never counts as under-budget coverage.
    result = client.get('/feeder-trips/ryanair?via=BCN&budget=all')
    assert result.json['plan']['fallback_dates'] == ([] if covered else [day])
    assert get_offers.call_count == normalize.call_count == 1


def test_saved_observations_page_newest_first_without_limiting_matches(page_app):
    from copy import deepcopy
    import html
    import re
    from urllib.parse import parse_qs, urlsplit

    day = page_app.config['FEEDER_TEST_DAY']
    options = page_app.config['FEEDER_TEST_REPORT']['opportunities']
    for hub in ('WAW', 'SOF', 'OTP', 'BLQ', 'TIA', 'CLJ'):
        item = deepcopy(options[0])
        item.update(id=hub, hub=hub, hub_name=hub)
        item['legs'][0]['origin'] = hub
        options.append(item)
    store = page_app.config['FEEDER_TEST_STORE']
    now = datetime.now(timezone.utc)
    base = dict(origin='MAN', destination='BCN', airline='Ryanair', price_gbp='24.99',
                departure=day+'T07:00Z', arrival=day+'T09:00Z', observed_at=now.isoformat())
    saved = []
    for i in range(26):
        saved.append(store.save_offer(dict(base, destination='BUD' if i == 25 else 'BCN',
                                           flight_number=f'FR{100+i}',
                                           observed_at=(now - timedelta(minutes=i)).isoformat())))
    previous = (now - timedelta(days=3)).date().isoformat()
    past = store.save_offer(dict(base, flight_number='FR999', departure=previous+'T07:00Z',
                                 arrival=previous+'T09:00Z', observed_at=previous+'T06:00Z'))
    client = page_app.test_client()
    first = client.get('/feeder-trips', query_string=dict(page=2, sort='duration', country='Georgia',
                                                        budget='all', leave_on=day))
    assert '1 priced connection' in first.text
    section = first.text.split('id="fare-observations"')[1]
    assert '27 saved fare observations' in section and 'Page 1 of 2' in section
    assert re.findall('name="offer_id" value="([^"]+)"', section) == [item['id'] for item in saved[:25]]
    href = html.unescape(re.search('href="([^"]+)">Older fares', section)[1])
    url = urlsplit(href)
    assert url.fragment == 'fare-observations'
    params = parse_qs(url.query)
    assert params['page'] == params['observations'] == ['2']
    assert params['country'] == ['Georgia'] and params['sort'] == ['duration']
    assert params['budget'] == ['all'] and params['leave_on'] == [day]
    second = client.get(href)
    assert '1 priced connection' in second.text
    section = second.text.split('id="fare-observations"')[1]
    assert ' open>' in section and 'Newer fares' in section and 'Older fares' not in section
    assert re.findall('name="offer_id" value="([^"]+)"', section) == [saved[-1]['id'], past['id']]
    removed = client.post(href, data=dict(action='delete', csrf_token='valid', offer_id=past['id']))
    assert removed.status_code == 302 and removed.location.endswith('#fare-observations')
    assert parse_qs(urlsplit(removed.location).query) == params
    after = client.get(removed.location)
    assert '26 saved fare observations' in after.text and past['id'] not in after.text


def test_phone_keeps_the_same_journey_open_as_cheaper_fares_arrive(page_app):
    import threading
    from werkzeug.serving import make_server
    from feeder_free_store import FreeFareFeed
    playwright = pytest.importorskip('playwright.sync_api')
    day = page_app.config['FEEDER_TEST_DAY']
    store = page_app.config['FEEDER_TEST_STORE']
    FreeFareFeed(store).set_enabled(False)

    def save_flight(number):
        store.save_offer(dict(origin='MAN', destination='BUD', airline='Ryanair',
                              flight_number=f'FR10{number}', price_gbp=20+number,
                              departure=f'{day}T0{5+number}:00Z', arrival=f'{day}T{7+number:02d}:00Z',
                              observed_at=datetime.now(timezone.utc).isoformat(), source='Manually checked'))

    for number in range(1, 5):
        save_flight(number)
    server = make_server('127.0.0.1', 0, page_app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as p:
            browser = p.chromium.launch()
            page = browser.new_page(viewport={'width':355, 'height':770})
            page.set_default_timeout(7000)
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips?country=Georgia&budget=all')
            expect = playwright.expect
            cards = page.locator('.manchester-trip')
            expect(cards).to_have_count(4)
            expect(cards.first.locator('.manchester-price')).to_be_in_viewport()
            expect(cards.first.locator('.manchester-price')).to_contain_text('€9.99')
            expect(cards.first.locator('.journey-wait')).to_be_visible()
            page.locator('#airport-lookup > summary').click()
            page.locator('#lookup-airport').fill('Budapest')
            cards.last.locator('.manchester-steps summary').click()
            expect(page.locator('.manchester-steps[open]')).to_contain_text('FR104')
            summary = page.locator('.manchester-steps[open] summary')
            expect(summary).to_be_focused()
            before = summary.bounding_box()['y']

            save_flight(0)
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            expect(cards).to_have_count(5)
            expect(page.locator('.more-connections[open]')).to_have_count(1)
            expanded = page.locator('.manchester-steps[open]')
            expect(expanded).to_have_count(1)
            expect(expanded).to_contain_text('FR104')
            expect(summary).to_be_focused()
            assert summary.bounding_box()['y'] == pytest.approx(before, abs=2)
            expect(page.locator('#lookup-airport')).to_have_value('Budapest')
            page.locator('.active-limits a').click()
            expect(page.locator('#country')).to_have_value('')
            expect(page.locator('.fare-switch [aria-current]')).to_have_text('All prices')
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.fixture
def hub_network(page_app, tmp_path, monkeypatch):
    """A last-day Wizz departure needs an earlier Manchester flight."""
    from cache_db import ScanCacheDB
    from feeder_free_store import FreeFareFeed
    from feeder_trips import feeder_opportunities
    from scanner import Flight

    dates = web.lookup_days()
    day, previous = dates[-1], dates[-2]
    db = ScanCacheDB(str(tmp_path / 'hub-airports.sqlite3'))
    db.upsert_pdf_run('current', dates[0], dates[0], day, 9)
    routes = [('Prague', 'Tirana'), ('Budapest', 'Tirana'), ('Budapest', 'Athens'),
              ('Budapest', 'Barcelona'), ('Katowice', 'Athens'), ('Gdansk', 'Tirana'),
              ('Warsaw Chopin', 'Athens'), ('Milan Malpensa', 'Tirana')]
    for i, (hub, destination) in enumerate(routes):
        dep = datetime.fromisoformat(day + ('T11:00' if i == 0 else 'T17:00'))
        db.replace_route_check('current', hub, destination, dep.date(), [
            Flight(hub, destination, f'W6{i:03d}', dep, dep + timedelta(hours=3), '', '')])

    def discover(_, run, scope, **kw):
        return feeder_opportunities(db, run, scope, **kw)

    monkeypatch.setattr(web, 'feeder_opportunities', discover)
    store = page_app.config['FEEDER_TEST_STORE']
    FreeFareFeed(store).set_enabled(False)
    for number, date, dep, arr in [('FR102', day, '07:00', '10:00'),
                                   ('FR101', previous, '19:00', '22:00')]:
        store.save_offer(dict(origin='MAN', destination='PRG', airline='Ryanair',
                              flight_number=number, departure=date+'T'+dep, arrival=date+'T'+arr,
                              price_gbp='22.00', observed_at=datetime.now(timezone.utc).isoformat(),
                              source='Manually checked'))
    return page_app, day, previous


def test_selected_manchester_day_ranks_hubs_and_rechecks_only_the_suggested_batch(hub_network, monkeypatch):
    from feeder_google import GooglePageChecks
    from feeder_trips import normalize_offer
    import re

    app, day, previous = hub_network
    store = app.config['FEEDER_TEST_STORE']
    calls = []

    def lookup(hubs, date, *, now):
        calls.append((hubs, date))
        return [normalize_offer(dict(origin='MAN', destination='BUD', airline='Ryanair',
                                     flight_number='FR888', departure=date+'T07:00', arrival=date+'T11:00',
                                     price_gbp='32.00', observed_at=now.isoformat(), source='Google Flights'))]
    monkeypatch.setattr('feeder_google.fetch_google', lookup)
    client = app.test_client()
    url = '/feeder-trips?budget=all&leave_on=' + day
    page = client.get(url).text
    assert '0 priced connections' in page and '2h short' in page
    assert '6 possible hubs' in page and '3 destinations' in page
    assert f'Leave MAN {datetime.fromisoformat(previous):%d %b} · £22.00 via PRG' in page
    assert 'MAN → PRG → TIA' not in page and 'Check 5 hubs · free' in page
    batch = re.findall(r'name="airports" value="(\w+)"', page)
    assert len(batch) == 5 and batch[0] == 'BUD' and len(set(batch)) == 5
    form = dict(action='google_hubs', date=day, airports=batch, csrf_token='valid')
    assert client.post(url, data=dict(form, csrf_token='bad')).status_code == 400
    assert client.post(url, data=dict(form, airports=['LHR'])).status_code == 400
    assert client.post(url, data=dict(form, date=previous)).status_code == 400
    assert calls == []
    result = client.post(url, data=form, follow_redirects=True)
    assert calls == [(tuple(batch), day)]
    assert '3 priced connections' in result.text and 'MAN → BUD → TIA' in result.text
    assert '£32.00' in result.text
    assert client.post(url, data=form).status_code == 400 and len(calls) == 1
    assert GooglePageChecks(store).status()['usage'] == 1
    assert client.get(url + '&country=priority').text.count('class="manchester-trip surface-flat"') == 0
    assert '1 priced connection' in client.get(url + '&country=Albania').text
    assert '0 priced connections' in client.get(url + '&wizz_on=' + previous).text


def test_wizz_day_finds_overnight_from_manchester_in_phone_browser(hub_network):
    import threading
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    app, day, previous = hub_network
    server = make_server('127.0.0.1', 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={'width': 355, 'height': 770})
            posts, errors = [], []
            page.on('request', lambda r: posts.append(r.url) if r.method == 'POST' else None)
            page.on('pageerror', lambda e: errors.append(str(e)))
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips?budget=all&leave_on={day}')
            expect = playwright.expect
            expect(page.locator('#matches-title')).to_have_text('0 priced connections')
            expect(page.locator('.hub-shortlist a').first).to_contain_text('BUD')
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            page.locator('.wizz-choice').click()
            expect(page.locator('#matches-title')).to_have_text('1 priced connection')
            expect(page.locator('#wizz-on')).to_have_value(day)
            expect(page.locator('#leave-on')).to_have_value('')
            expect(page.locator('.manchester-trip')).to_contain_text('MAN → PRG → TIA')
            expect(page.locator('.manchester-trip')).to_contain_text('Overnight at hub')
            expect(page.locator('.manchester-trip')).to_contain_text('£22.00')
            expect(page.locator('.date-switch [aria-current]')).to_have_text('First Wizz flight')
            expect(page.locator(f'.fare-days a[data-day="{day}"]')).to_contain_text('1 trip')
            expect(page.locator('.journey-times')).to_contain_text(datetime.fromisoformat(previous).strftime('%d %b'))
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            assert not posts and not errors
            browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_connection_pages_retain_all_matches_and_filters_beyond_one_hundred(page_app):
    from copy import deepcopy
    from html import unescape
    import re
    day = page_app.config['FEEDER_TEST_DAY']
    options = page_app.config['FEEDER_TEST_REPORT']['opportunities']
    for index in range(100):
        extra = deepcopy(options[0])
        extra['id'] = str(index)
        extra['legs'][0]['flight_number'] = f'W9{index:03d}'
        options.append(extra)
    store = page_app.config['FEEDER_TEST_STORE']
    store.save_offer(dict(origin='MAN', destination='BUD', airline='Ryanair',
                          flight_number='FR101', price_gbp=48,
                          departure=day+'T06:00Z', arrival=day+'T08:00Z',
                          observed_at=datetime.now(timezone.utc).isoformat()))
    client = page_app.test_client()
    url = f'/feeder-trips?budget=all&wizz_on={day}&country=Georgia'
    for i in range(1, 14):
        page = client.get(url).text
        assert '101 priced connections' in page and f'Page {i} of 13' in page
        assert page.count('class="manchester-trip surface-flat"') == (8 if i < 13 else 5)
        if i < 13:
            url = unescape(re.search('href="([^"]+)">Next trips', page)[1])
            assert 'budget=all' in url and f'wizz_on={day}' in url and 'country=Georgia' in url
    assert 'W9099 · airport local times' in page


def test_past_manchester_route_evidence_never_becomes_a_current_fare(page_app):
    store = page_app.config['FEEDER_TEST_STORE']
    now = datetime.now(timezone.utc)
    for code, days in [('BUD', 7), ('BCN', 31)]:
        day = (now - timedelta(days=days)).date().isoformat()
        store.save_offer(dict(origin='MAN', destination=code, airline='Ryanair',
                              flight_number='FR111', price_gbp=20,
                              departure=day+'T07:00Z', arrival=day+'T09:00Z',
                              observed_at=day+'T05:00Z'))
    assert store.recent_manchester_hubs(now) == ['BUD']
    assert '0 priced connections' in page_app.test_client().get('/feeder-trips').text
