"""Exercise the phone planner against local stores with all providers paused."""
from datetime import datetime, timedelta, timezone
from html import unescape
import json
from pathlib import Path
import re
import threading
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

from flask import Flask, render_template
import pytest

from cache_db import ScanCacheDB
import feeder_blueprint as web
from feeder_free_store import FreeFareFeed
from feeder_store import FeederStore
from navigation import navigation_context
from notebook_blueprint import create_notebook_blueprint
from scanner import Flight
from short_trips import UK_ZONE, released_short_trips
from short_trips_blueprint import create_short_trips_blueprint
from trip_notebook import list_trips

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def planner(tmp_path, monkeypatch):
    monkeypatch.setenv('AYCF_STATE_DIR', str(tmp_path))
    monkeypatch.delenv('AYCF_SERPAPI_KEY', raising=False)
    db = ScanCacheDB(str(tmp_path / 'scan.sqlite3'))
    store = FeederStore(tmp_path / 'cash.sqlite3')
    FreeFareFeed(store).set_enabled(False)
    today = datetime.now(UK_ZONE).date()
    day = today + timedelta(days=2)
    db.upsert_pdf_run('current', today.isoformat(), today.isoformat(),
                      (today+timedelta(days=3)).isoformat(), 2)
    for hub in ('Budapest', 'Sofia'):
        dep = datetime.combine(day, datetime.min.time()).replace(hour=15)
        db.replace_route_check('current', hub, 'Tirana', day, [
            Flight(hub, 'Tirana', 'W6100', dep, dep + timedelta(hours=2), '', '')])

    scope = {'origins': ['Liverpool', 'London Luton']}
    app = Flask(__name__, template_folder=str(ROOT / 'templates'), static_folder=str(ROOT / 'static'))
    app.config.update(TESTING=True, SECRET_KEY='dummy')
    app.context_processor(navigation_context)
    app.jinja_env.globals['csrf_token'] = lambda: 'valid'
    for endpoint in ('scan', 'run_morning_now', 'scan_settings.page'):
        app.add_url_rule('/'+endpoint, endpoint, lambda: '')

    def ctx():
        return dict(run_id='current', run=db.get_pdf_run('current'), scope=scope, origins=scope['origins'],
                    pairs=[('Budapest', 'Tirana'), ('Tirana', 'Liverpool')], usable=True)

    @app.get('/')
    def index():
        return render_template('index.html', scope_ctx=ctx(), cache_stats={})

    app.register_blueprint(create_short_trips_blueprint(ctx, db, lambda: True, store))
    app.register_blueprint(web.create_feeder_blueprint(ctx, db, lambda: True, store))
    app.register_blueprint(create_notebook_blueprint(lambda: True, store))

    def fare(number, price, *, hub='BUD', offset=0, hour=7):
        departure = datetime.combine(day + timedelta(days=offset), datetime.min.time(), tzinfo=UK_ZONE).replace(hour=hour)
        return store.save_offer(dict(origin='MAN', destination=hub, airline='Ryanair', flight_number=number,
                                     price_gbp=price, departure=departure.isoformat(),
                                     arrival=(departure+timedelta(hours=2)).isoformat(),
                                     observed_at=datetime.now(timezone.utc).isoformat()))

    return app, db, store, scope, day.isoformat(), fare


def test_idle_poll_invalidates_on_new_fare_scope_and_scan(planner, monkeypatch):
    app, db, store, scope, day, fare = planner
    report = Mock(wraps=web.feeder_opportunities)
    monkeypatch.setattr(web, 'feeder_opportunities', report)
    client = app.test_client()
    url = '/feeder-trips/ryanair'
    client.get('/feeder-trips')
    old = client.get(url).json['plan']
    assert client.get(url).json['plan'] == old
    assert report.call_count == 1
    fare('FR101', 18)
    new = client.get(url).json['plan']
    assert old['revision'] != new['revision'] and report.call_count == 2
    assert client.get(url).json['plan'] == new and report.call_count == 2
    scope['excluded_airports'] = ['Budapest']
    client.get(url)
    assert report.call_count == 3
    db.replace_route_check('current', 'Sofia', 'Tirana', datetime.fromisoformat(day).date(), [])
    client.get(url)
    assert report.call_count == 4
    client.get(url + '?wizz_on=' + day)
    assert report.call_count == 5


def test_exact_flight_local_search_over_cap_and_outbound_copy(planner, monkeypatch):
    app, db, store, scope, day, fare = planner
    client = app.test_client()
    for n in range(24):
        fare(f'FR{101+n}', 19+n)
    url = '/feeder-trips?via=BUD&leave_on='+day
    page = client.get(url).text
    rows = page.split('id="fare-results"')[1].split('id="connections"')[0]
    assert '24 priced departures' in rows and rows.count('data-flight=') == 3
    assert 'FR122' not in rows
    assert 'FR122' in client.get(url+'&fare_day='+day+'&fare_page=2').text
    with monkeypatch.context() as m:
        m.setattr(web, 'feeder_opportunities', lambda *a, **kw: pytest.fail('Filter rebuilt unchanged journeys'))
        result = client.get(url+'&fare_q=fr%20122&fragment=fares').text
    assert result.count('data-flight=') == 1
    assert 'must cost less than £40' in result
    link = unescape(re.search(r'href="([^"]+)" aria-label="See journeys for FR122', result)[1])
    assert 'budget=all' in link and 'flight=' in link and 'leave_on='+day in link
    selected = client.get(link).text
    assert '1 priced connection' in selected and 'Save outbound' in selected
    snapshot = unescape(re.search(r'name="snapshot" value="([^"]+)"', selected)[1])
    saved = json.loads(snapshot)
    assert [leg['flight_code'] for leg in saved['legs']] == ['FR122', 'W6100']
    assert all(leg['checked_utc'] for leg in saved['legs'])
    assert saved['aycf_total_eur'] == '9.99' and saved['price_gbp'] == '40.00'
    assert 'after=' in selected and 'origin=TIA' in selected
    assert client.post('/saved-trips', data=dict(snapshot=snapshot), headers={'Accept':'application/json'}).status_code == 200
    fare('FR122', 45)
    assert list_trips()[0]['price_gbp'] == '40.00'
    assert '45.00' in client.get('/saved-trips').text


def test_home_reuses_exact_matching_price_without_building_routes(planner, monkeypatch):
    app, db, store, scope, day, fare = planner
    fare('FR123', 12, hub='IAS')
    fare('FR101', 19)
    client = app.test_client()
    initial = client.get('/').text
    assert 'Onward connection unconfirmed' in initial and 'via=IAS' in initial
    client.get('/feeder-trips')
    with monkeypatch.context() as m:
        m.setattr(web, 'feeder_opportunities', lambda *a, **kw: pytest.fail('Home ran a search'))
        home = client.get('/').text
    assert '£19.00 · MAN → BUD' in home and 'onward to TIA' in home
    href = unescape(re.search(r'href="([^"]*via=BUD[^"]*)"', home)[1])
    assert 'flight=' in href and 'leave_on='+day in href
    assert 'MAN → BUD → TIA' in client.get(href).text


def test_phone_date_controls_manual_correction_and_large_type(planner):
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    app, db, store, scope, day, fare = planner
    fare('FR123', 19, offset=-1, hour=16)
    fare('FR124', 29)
    server = make_server('127.0.0.1', 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={'width':390, 'height':844})
            page.set_default_timeout(5000)
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips?leave_on={day}')
            expect = playwright.expect
            expect(page.locator('#matches-title')).to_have_text('1 priced connection')
            page.locator('.date-switch').get_by_text('First Wizz flight').click()
            expect(page.locator('#matches-title')).to_have_text('2 priced connections')
            expect(page.locator('.fare-days [aria-current=date]')).to_contain_text('2 trips')
            assert parse_qs(urlsplit(page.url).query)['wizz_on'] == [day]
            first = page.locator('.manchester-trip').first
            first.locator('.manchester-steps summary').click()
            find_return = first.locator('.find-return')
            find_return.scroll_into_view_if_needed()
            top = find_return.bounding_box()['y']
            find_return.click()
            page.wait_for_url('**/?origin=TIA&after=**')
            page.go_back()
            expect(first.locator('.manchester-steps[open]')).to_have_count(1)
            expect(find_return).to_be_focused()
            assert find_return.bounding_box()['y'] == pytest.approx(top, abs=3)
            page.evaluate("document.documentElement.style.fontSize = '200%'")
            page.locator('#airport-lookup > summary').click()
            page.locator('#lookup-date').select_option(day)
            for width in [320, 360, 390]:
                page.set_viewport_size(dict(width=width, height=800))
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
                assert page.locator('#lookup-date').bounding_box()['width'] >= 210
                assert page.locator('.fare-days a').first.bounding_box()['width'] > width * .38
            page.evaluate("document.documentElement.style.fontSize = '100%'")
            page.locator('#manual-fare summary').click()
            page.locator('#fare-hub').select_option('BUD')
            page.locator('#fare-airline').select_option('Ryanair')
            page.locator('#fare-number').fill('VY1234')
            page.locator('#fare-departure').fill(day+'T06:00')
            page.locator('#fare-arrival').fill(day+'T11:00')
            page.locator('#fare-price').fill('22.25')
            page.locator('[name=checked_now]').check()
            page.get_by_text('Save fare and match', exact=True).click()
            expect(page.locator('#manual-error')).to_contain_text('matching flight number')
            expect(page.locator('#fare-number')).to_be_focused()
            expect(page.locator('#fare-number')).to_have_value('VY1234')
            expect(page.locator('#fare-hub')).to_have_value('BUD')
            expect(page.locator('#fare-price')).to_have_value('22.25')
            expect(page.locator('[name=checked_now]')).not_to_be_checked()
            assert len(store.list_offers()) == 2
            browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)


def test_compare_cash_fare_with_total_time_and_keep_all_dates_on_reset(planner):
    app, db, store, scope, day, fare = planner
    for delta in [0, 1]:
        departure = datetime.fromisoformat(day+'T15:00') + timedelta(days=delta)
        db.replace_route_check('current', 'Budapest', 'Tirana', departure.date(), [
            Flight('Budapest', 'Tirana', 'W6200', departure, departure + timedelta(hours=3), '', '')])
    fare('FR123', 19, hour=13)
    fare('FR124', 29, hour=7)
    client = app.test_client()
    url = '/feeder-trips?leave_on='+day
    result = client.get(url).text
    assert '£10 more saves 18h' in result
    assert '28h · £19.00 + €9.99' in result and '10h · £29.00 + €9.99' in result
    result = client.get(url+'&wizz_on='+day+'&sort=duration&country=Albania').text
    href = unescape(re.search(r'href="([^"]+)">Reset destination', result)[1])
    query = parse_qs(urlsplit(href).query)
    assert query['leave_on'] == query['wizz_on'] == [day]
    assert 'sort' not in query and 'country' not in query


def test_cache_boundaries_include_fare_age_wizz_opening_and_closing():
    from manchester_status import _expiry
    now = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)
    for hours in (3, 72):
        leg = dict(departure=(now + timedelta(hours=hours, minutes=2)).isoformat(),
                   fetched_at=now.isoformat())
        report = dict(min_transfer_minutes=180, opportunities=[dict(legs=[leg])])
        assert _expiry(report, [], now) == now + timedelta(minutes=2)
        fare = dict(departure=(now + timedelta(hours=2)).isoformat(),
                    observed_at=(now - timedelta(minutes=14)).isoformat(), source='Kiwi.com')
        assert _expiry(report, [fare], now) == now + timedelta(minutes=1)


def test_exact_flight_change_day_and_compare_to_the_right_destination(planner):
    """One exact MAN flight has both a quicker Rome route and the chosen Tirana journey."""
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    app, db, store, scope, day, fare = planner
    when = datetime.fromisoformat(day+'T15:00')
    previous = (when.date() - timedelta(days=1)).isoformat()
    for delta in (0, 1):
        departure = when + timedelta(days=delta)
        db.replace_route_check('current', 'Budapest', 'Tirana', departure.date(), [
            Flight('Budapest', 'Tirana', 'W6200', departure, departure+timedelta(hours=3), '', '')])
    db.replace_route_check('current', 'Budapest', 'Rome Fiumicino', when.date(), [
        Flight('Budapest', 'Rome Fiumicino', 'W6400', when-timedelta(hours=1), when+timedelta(hours=1), '', '')])
    fare('FR123', 19, hour=13)
    fare('FR122', 14, offset=-1, hour=16)
    fare('FR124', 29)
    for index in range(8):
        fare(f'FR20{index}', 31+index, hour=6)
    server = make_server('127.0.0.1', 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={'width':390, 'height':844})
            page.set_default_timeout(5000)
            page.goto(f'http://127.0.0.1:{server.server_port}/feeder-trips?via=BUD&leave_on={day}')
            expect = playwright.expect
            assert page.locator('#connection-tools').bounding_box()['y'] < 550
            expect(page.locator('.lookup-links a[href="#connections"]')).to_be_in_viewport()
            page.get_by_role('region', name='Compare journeys to Tirana').get_by_text('Quickest').click()
            exact = page.url
            assert 'flight=' in exact and 'journey=' in exact
            expect(page.locator('.manchester-trip').first).to_contain_text('MAN → BUD → TIA')
            expect(page.locator('.manchester-trip').last).to_contain_text('MAN → BUD → FCO')
            tile = page.locator(f'.fare-days [data-day="{previous}"]')
            expect(tile).to_contain_text('£14.00')
            expect(tile).to_contain_text('2 trips')
            tile.click()
            expect(page.locator('#matches-title')).to_have_text('2 priced connections')
            assert 'flight' not in parse_qs(urlsplit(page.url).query)
            page.goto(exact)
            page.locator('#trip-preferences summary').click()
            page.locator('#leave-on').select_option(previous)
            page.get_by_role('button', name='Apply filters').click()
            expect(page.locator('#matches-title')).to_have_text('2 priced connections')
            expect(page.locator('#connections')).to_contain_text('FR122')
            expect(page.locator('#connections')).not_to_contain_text('no longer current')
            page.goto(exact)
            page.locator('.fare-reset').click()
            expect(page.locator('#matches-title')).to_have_text('21 priced connections')
            db.replace_route_check('current', 'Budapest', 'Tirana', when.date(), [])
            page.goto(exact)
            expect(page.locator('#connections')).to_contain_text('selected onward journey no longer matches')
            browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)


def test_repeat_pages_share_only_validated_read_data(planner, monkeypatch):
    app, db, store, scope, day, fare = planner
    for n in range(12):
        fare(f'FR{n+101}', 21+n, hour=6 + n % 2)
    # Keep the arrival window in one clock minute for repeatable paging.
    now = datetime.now(timezone.utc)
    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return now.astimezone(tz)
    monkeypatch.setattr(web, 'datetime', Clock)
    report = Mock(wraps=web.feeder_opportunities)
    monkeypatch.setattr(web, 'feeder_opportunities', report)
    client = app.test_client()
    url = '/feeder-trips?leave_on='+day
    first = client.get(url).text
    assert '12 priced connections' in first
    second = client.get(url+'&trips=2').text
    assert 'Page 2 of 2' in second
    assert second.count('class="manchester-trip surface-flat"') == 4
    sorted_page = client.get(url+'&sort=duration').text
    def first_card(text):
        return text.split('class="manchester-trip surface-flat"')[1].split('</article>')[0]
    assert 'FR101' in first_card(first) and 'FR102' in first_card(sorted_page)
    assert first_card(client.get(url).text) == first_card(first)
    assert report.call_count == 1
    # Saving must always recompute the server-side choices, even when invalid.
    assert client.post(url, data=dict(action='add')).status_code == 400
    assert report.call_count == 2
    fare('FR880', 10)
    assert 'FR880' in first_card(client.get(url).text)
    assert report.call_count == 3
    scope['excluded_airports'] = ['Budapest']
    assert '0 priced connections' in client.get(url).text
    assert report.call_count == 4
    now += timedelta(minutes=1)
    client.get(url)
    assert report.call_count == 5


def test_manchester_home_page_prices_both_directions_and_exports(planner):
    from trip_notebook import itinerary_text, calendar_text
    app, db, store, scope, day, fare = planner
    fare('FR101', 27)
    client = app.test_client()
    page = client.get('/feeder-trips?via=BUD&leave_on='+day).text
    outbound = unescape(re.search(r'name="snapshot" value="([^"]+)"', page)[1])
    dep = datetime.fromisoformat(day+'T18:00') + timedelta(days=1)
    db.replace_route_check('current', 'Tirana', 'London Luton', dep.date(),
                           [Flight('Tirana', 'London Luton', 'W6221', dep, dep + timedelta(hours=2), '', '')])
    endpoint = '/feeder-trips/home'
    page = client.post(endpoint, data=dict(snapshot=outbound)).text
    assert 'Round trip £27.00 + €19.98' in page
    data = dict(snapshot=outbound, action='manual', airline='Ryanair', number='FR245', fare='34',
                dep=dep.isoformat(), arr=(dep+timedelta(hours=2)).isoformat(), home_airport='MAN')
    page = client.post(endpoint, data=data).text
    assert 'Round trip £61.00 + €9.99' in page
    saved = unescape(re.findall(r'name="snapshot" value="([^"]+)"', page)[-1])
    assert client.post('/saved-trips', data=dict(snapshot=saved), headers={'Accept':'application/json'}).status_code == 200
    trip, = list_trips()
    from trip_alerts import _fares_ok
    now = datetime.now(timezone.utc)
    assert _fares_ok(trip, store, now)
    assert not _fares_ok(trip, store, now + timedelta(hours=7))
    fare('FR101', 28)
    assert not _fares_ok(trip, store, datetime.now(timezone.utc))
    assert trip['total_gbp'] == '61.00' and trip['return_gbp'] == '34.00' and trip['has_return']
    assert 'FR245' in itinerary_text(trip) and 'No return included' not in itinerary_text(trip)
    assert calendar_text(trip).count('BEGIN:VEVENT') == 3
    assert 'No return included' not in client.get('/saved-trips').text
    observed = unescape(re.search(r'name="manual_checked" value="([^"]+)"', page)[1])
    edited = dict(data, action='filter', manual_checked=observed, extras='1')
    refreshed = client.post(endpoint, data=edited).text
    assert observed in refreshed and 'Round trip £62.00' in refreshed
    assert 'Round trip £' not in client.post(endpoint, data=dict(edited, action='clear')).text
    assert 'Round trip £' not in client.post(endpoint, data=dict(data, cap='33.99')).text
    deadline = (dep+timedelta(hours=3)).isoformat()
    assert 'Round trip £' not in client.post(endpoint, data=dict(data, ground='61', deadline=deadline)).text
    assert 'Round trip £71.50' in client.post(endpoint, data=dict(data, extras='10.50', ground='60', deadline=deadline)).text


def _leg(db, day, origin, dest, hour, code, duration=2):
    dep = datetime.fromisoformat(day).replace(hour=hour)
    db.replace_route_check('current', origin, dest, dep.date(), [
        Flight(origin, dest, code, dep, dep + timedelta(hours=duration), '', '')])


def test_manchester_short_trip_checks_fares_uk_filters_and_exact_hubs(planner, monkeypatch):
    app, db, store, scope, day, fare = planner
    tomorrow = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
    _leg(db, tomorrow, 'Tirana', 'Liverpool', 19, 'W6200')
    _leg(db, day, 'Liverpool', 'Tirana', 7, 'W6300')
    fare('FR100', 39.99)
    fare('FR101', 40)
    fare('FR102', 12, hour=12)  # Too late to connect.
    fare('FR103', 10, hub='WMI')
    offers = store.list_offers()
    stale = dict(offers[0], flight_number='FR104', source='Kiwi.com',
                 observed_at=(datetime.now(timezone.utc)-timedelta(minutes=16)).isoformat())

    def search(**kwargs):
        return released_short_trips(db, 'current', scope, ['Liverpool'], ['Liverpool'],
            manchester=dict(offers=offers + [stale], budget=kwargs.pop('budget', 'under40'),
                            wizz_on=kwargs.pop('wizz_on', '')), **kwargs)

    result = search()
    trip, = result['trips']
    assert trip['outbound'][0]['flight_code'] == 'FR100'
    assert trip['fare']['price_gbp'] == '39.99' and trip['aycf_total_eur'] == '19.98'
    assert trip['transfer_minutes'] == 300 and trip['stay_hours'] == 26
    assert trip['travel_hours'] == 12 and trip['stops'] == 1 and not trip['needs_recheck']
    assert search(budget='all')['total'] == 2
    assert not search(depart_band='12')['total']
    assert not search(wizz_on=tomorrow)['total']
    assert not search(avoid_via='Budapest')['total']
    assert not search(leave_until=datetime.fromisoformat(day).date()-timedelta(days=1))['total']
    assert not search(max_journey_minutes=480)['total']
    assert not search(return_by=datetime.fromisoformat(tomorrow+'T20:00').replace(tzinfo=UK_ZONE))['total']
    assert not search(min_transfer_minutes=360)['total']
    assert not search(country='Italy')['total']
    scope['excluded_routes'] = [('MAN','BUD')]
    assert not search()['total']
    # An optional fare store must never be read for ordinary AYCF trips.
    monkeypatch.setattr(store, 'list_offers', lambda **kw: pytest.fail('Read Manchester fares'))
    response = app.test_client().post('/short-trips', data=dict(origins='Liverpool', returns='Liverpool'))
    assert '1 complete trip found' in response.text and 'FR100' not in response.text


def test_manchester_short_trip_return_connections_saved_and_watched(planner):
    from trip_notebook import calendar_text, normalize_snapshot
    app, db, store, scope, day, fare = planner
    scope['connection_hubs'] = ['Budapest']
    fare('FR100', 28)
    tomorrow = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
    _leg(db, tomorrow, 'Tirana', 'Budapest', 17, 'W6200')
    _leg(db, tomorrow, 'Budapest', 'Liverpool', 22, 'W6300', duration=1)
    client = app.test_client()
    form = dict(mode='manchester', returns='Liverpool', min_stay_hours='night1')
    assert 'No complete trip fits these choices yet.' in client.post('/short-trips', data=form).text
    result = client.post('/short-trips', data=dict(form, max_stops='1'))
    assert '1 complete trip found' in result.text and '£28.00 Ryanair + €29.97 AYCF' in result.text
    snapshot = unescape(re.search(r'name="snapshot" value="([^"]+)"', result.text)[1])
    assert client.post('/saved-trips', data=dict(snapshot=snapshot, watch='1'),
                       headers={'Accept':'application/json'}).status_code == 200
    saved, = list_trips()
    assert saved['watching'] and saved['kind'] == 'manchester'
    assert saved['title'] == 'Tirana return trip from Manchester'
    assert saved['stay_hours'] == 24 and saved['outbound_count'] == 2
    assert saved['total_gbp'] == '28.00' and saved['aycf_total_eur'] == '29.97'
    assert calendar_text(saved).count('BEGIN:VEVENT') == 4
    with pytest.raises(ValueError):
        normalize_snapshot(dict(saved, return_gbp='15'))
    saved['legs'][-1]['origin'] = 'Sofia'
    with pytest.raises(ValueError):
        normalize_snapshot(saved)


def test_manchester_short_trip_phone_handoff_and_retry(planner, tmp_path):
    import os
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    app, db, store, scope, day, fare = planner
    tomorrow = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
    _leg(db, tomorrow, 'Tirana', 'Liverpool', 19, 'W6200')
    fare('FR101', 42)
    fare('FR102', 45)
    server = make_server('127.0.0.1', 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={'width':390, 'height':844})
            page.set_default_timeout(5000)
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            expect = playwright.expect
            root = f'http://127.0.0.1:{server.server_port}'
            artifacts = Path(os.environ.get('BROWSER_ARTIFACT_DIR', str(tmp_path)))
            artifacts.mkdir(parents=True, exist_ok=True)
            page.goto(root + '/feeder-trips?budget=all')
            page.screenshot(path=str(artifacts/'man-connections.png'))
            page.goto(root + '/feeder-trips?via=BUD&budget=all&leave_on='+day+'&wizz_on='+day)
            page.locator('#manchester-short-trips').click()
            expect(page.get_by_role('radio', name='From Manchester')).to_be_checked()
            expect(page.locator('#budget')).to_have_value('all')
            expect(page.locator('#via')).to_have_value('BUD')
            expect(page.locator('#leave-until')).to_have_value(day)
            expect(page.locator('#wizz-on')).to_have_value(day)
            expect(page.locator('#trip-sort')).to_have_value('fare')
            page.screenshot(path=str(artifacts/'man-search.png'))
            page.locator('#trip-airports summary').click()
            expect(page.locator('[name="origins"]').first).to_be_hidden()
            page.locator('#budget').select_option('under40')
            find = page.get_by_role('button', name='Find complete trips')
            find.click()
            expect(page.get_by_text('No current Manchester fares', exact=False)).to_be_visible()
            page.get_by_role('button', name='Try all prices').click()
            card = page.locator('.short-trip-result')
            expect(card).to_have_count(1)
            expect(card).to_contain_text('£42.00 Ryanair + €19.98 AYCF')
            page.screenshot(path=str(artifacts/'man-result.png'))
            card.get_by_role('button', name='See 2 options for Tirana').click()
            expect(card).to_have_count(2)
            card.first.locator('summary').click()
            expect(card.first).to_contain_text('FR101')
            for width in [320, 390, 820]:
                page.set_viewport_size(dict(width=width, height=800))
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            page.goto(root + '/short-trips')
            expect(page.get_by_role('radio', name='AYCF only')).to_be_checked()
            page.get_by_text('From Manchester', exact=True).click()
            expect(page.locator('#airport-summary')).to_contain_text('Under £40')
            assert not errors
            browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)


def test_two_onward_flights_and_a_same_day_return_count_only_pass_legs(planner):
    from manchester_preview import flight_id
    from trip_notebook import snapshot_for_result
    app, db, store, scope, day, fare = planner
    # One paid flight and three pass flights on the same local date.
    fare('FR101', 19, hour=0)
    fare('FR102', 15, hour=0)
    _leg(db, day, 'Budapest', 'Tirana', 6, 'W6100', duration=1)
    _leg(db, day, 'Tirana', 'Rome Fiumicino', 10, 'W6200', duration=1)
    _leg(db, day, 'Rome Fiumicino', 'Liverpool', 19, 'W6300')
    offers = store.list_offers()
    pin = flight_id(next(f for f in offers if f['flight_number'] == 'FR101'))
    settings = dict(offers=offers, via='BUD', flight=pin, wizz_on=day)
    def search(**filters):
        return released_short_trips(db, 'current', scope, [], ['Liverpool'],
            manchester=settings, max_stops=1, nights=0, min_daytime_hours=4, **filters)
    scope['connection_hubs'] = []
    scope['connection_budget'] = 0
    assert not search()['total']
    scope['connection_hubs'] = ['Tirana']
    trip, = search()['trips']
    assert trip['fare']['price_gbp'] == '19.00'
    assert trip['aycf_total_eur'] == '29.97'
    assert snapshot_for_result(trip, 'roundtrip')['outbound_count'] == 3
    assert not search(avoid_via='Tirana')['total']
    settings['via'] = 'SOF'
    assert not search()['total']
    settings['via'] = 'BUD'
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET fetched_at=? WHERE flight_code='W6200'",
                     ((datetime.now(timezone.utc) - timedelta(hours=25)).isoformat(),))
    assert not search()['total']


def test_non_manchester_return_skips_paid_checks_and_budget(planner, monkeypatch):
    app, db, store, scope, day, fare = planner
    fare('FR101', 27)
    client = app.test_client()
    page = client.get('/feeder-trips?via=BUD&leave_on=' + day).text
    outbound = unescape(re.search(r'name="snapshot" value="([^"]+)"', page)[1])
    tomorrow = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
    _leg(db, tomorrow, 'Tirana', 'Liverpool', 19, 'W6200')
    for method in ('check', 'home_fares'):
        monkeypatch.setattr(web.KiwiChecks, method, lambda *a, **kw: pytest.fail('Unexpected fare lookup'))
    endpoint = '/feeder-trips/home'
    data = dict(snapshot=outbound, home_airport='LPL', cap='invalid', manual_checked='invalid',
                day=tomorrow, action='filter')
    result = client.post(endpoint, data=data).text
    assert 'Round trip £27.00 + €19.98' in result and 'W6200' in result
    assert 'Added £0' not in result and 'data-paid-return hidden' in result
    for action in ('manual', 'kiwi'):
        result = client.post(endpoint, data=dict(data, action=action)).text
        assert 'Choose Manchester or Any UK airport' in result


def test_manchester_empty_states_and_conflicting_filters(planner, monkeypatch):
    app, db, store, scope, day, fare = planner
    client = app.test_client()
    empty = client.get('/feeder-trips?via=BUD').text
    assert 'class="fare-day"' not in empty and 'id="fare-filter"' not in empty
    assert 'class="fare-days"' in empty and 'id="airport-lookup"' in empty
    form = dict(mode='manchester', returns='Liverpool', via='BUD')
    response = client.post('/short-trips', data=form)
    assert 'No current Manchester fares' in response.text and 'Try all prices' not in response.text
    assert '0 complete trips' not in response.text
    daylight = client.post('/short-trips', data=dict(form, min_stay_hours='day', min_daytime_hours='16'))
    assert daylight.status_code == 400 and 'up to 12 useful daytime hours' in daylight.text
    conflict = client.post('/short-trips', data=dict(form, avoid_via='Budapest'))
    assert conflict.status_code == 400 and 'remove the airport to avoid' in conflict.text
    country = client.post('/short-trips', data=dict(form, destination='Tirana', country='Hungary'))
    assert country.status_code == 400 and 'Any country or change the destination' in country.text
    # A cheap departure misses the onward flight. A more expensive one is still an option.
    fare('FR101', 12, hour=12)
    fare('FR102', 40)
    tomorrow = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
    _leg(db, tomorrow, 'Tirana', 'Liverpool', 19, 'W6200')
    assert 'Try all prices' in client.post('/short-trips', data=form).text
    valid = client.post('/short-trips', data=dict(form, try_all_prices='1')).text
    assert '1 complete trip found' in valid and 'FR102' in valid
    assert 'id="trip-filter"' not in valid and valid.count('id="trip-coverage"') == 1
    assert 'Try all prices' not in client.post('/short-trips', data=dict(form, depart_band='12')).text
    monkeypatch.setattr(store, 'list_offers', Mock(side_effect=OSError('unavailable')))
    failed = client.post('/short-trips', data=form)
    assert 'Saved Manchester fares are unavailable' in failed.text
    assert 'No complete trip' not in failed.text and 'Try all prices' not in failed.text


def test_phone_settings_and_actions_match_the_trip(planner):
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    app, db, store, scope, day, fare = planner
    tomorrow = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
    _leg(db, tomorrow, 'Tirana', 'Liverpool', 19, 'W6200')
    fare('FR101', 27)
    server = make_server('127.0.0.1', 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={'width': 320, 'height': 740})
            page.set_default_timeout(5000)
            expect = playwright.expect
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            root = f'http://127.0.0.1:{server.server_port}'
            page.goto(root + '/short-trips')
            page.locator('#trip-limits > summary').click()
            for summary in page.locator('#trip-limits details > summary').all():
                summary.click()
            expect(page.locator('#max_journey_minutes')).to_be_visible()
            for key in ['#min_transfer_minutes', '#max_layover_minutes', '#avoid_via', '#change_minutes', '#change-cost']:
                expect(page.locator(key)).to_be_hidden()
            page.locator('#stops').select_option('1')
            expect(page.locator('#avoid_via')).to_be_visible()
            page.locator('#min_transfer_minutes').select_option('120')
            page.locator('#nearby_km').select_option('50')
            expect(page.locator('#change-cost')).to_be_hidden()
            page.locator('#change_minutes').select_option('120')
            expect(page.locator('#change-cost')).to_be_visible()
            page.get_by_text('From Manchester', exact=True).click()
            expect(page.locator('#min_transfer_minutes')).to_have_value('180')
            expect(page.locator('#change-cost')).to_be_disabled()
            expect(page.locator('#change_minutes')).to_be_hidden()
            page.get_by_text('AYCF only', exact=True).click()
            expect(page.locator('#min_transfer_minutes')).to_have_value('120')
            expect(page.locator('#change-cost')).to_be_visible()
            page.goto(root + '/feeder-trips?via=BUD&leave_on=' + day)
            expect(page.locator('#fare-filter')).to_have_count(0)
            expect(page.locator('.hub-list')).not_to_have_attribute('open', '')
            page.get_by_role('button', name='Plan the journey home').click()
            airport = page.locator('[name=home_airport]')
            page.get_by_text('Ground travel and budget', exact=False).click()
            expect(page.locator('[name=cap]')).to_be_visible()
            airport.select_option('LPL')
            expect(page.locator('[name=cap]')).to_be_hidden()
            expect(page.locator('details[data-paid-return]')).to_be_hidden()
            airport.select_option('MAN')
            expect(page.locator('details[data-paid-return]')).to_be_visible()
            airport.select_option('LPL')
            page.get_by_role('button', name='Show direct returns').click()
            expect(page.locator('[data-saved-link]')).to_be_hidden()
            page.get_by_role('button', name='Save round trip').click()
            page.locator('[data-saved-link]').click()
            expect(page.locator('.saved-trip-card')).to_have_count(1)
            expect(page.locator('#compare-trips-form, input[name=compare]')).to_have_count(0)
            expect(page.get_by_role('button', name='Plan the journey home')).to_have_count(0)
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            assert not errors
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)
