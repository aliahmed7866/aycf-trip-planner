from datetime import datetime, timezone
from pathlib import Path

import pytest
from flask import Flask

from cache_db import ScanCacheDB
from scanner import Flight
from short_trips import released_short_trips, local_datetime, UK_ZONE
from short_trips_blueprint import create_short_trips_blueprint

NOW = datetime(2026, 9, 11, 0, tzinfo=timezone.utc)


@pytest.fixture
def db(tmp_path):
    cache = ScanCacheDB(str(tmp_path / 'flights.sqlite3'))
    cache.upsert_pdf_run('current', '2026-09-11T00:00:00', '2026-09-11', '2026-09-14', 20)
    cache.mark_pdf_scanned('current')
    return cache


def add(db, origin, destination, departure, arrival, code='W1', run='current', logical=None, texts=None):
    dep, arr = datetime.fromisoformat(departure), datetime.fromisoformat(arrival)
    db.replace_route_check(run, *(logical or (origin, destination)), dep.date(), [
        Flight(origin, destination, code, dep, arr, *(texts or ('', '')))])


def outward(db, destination='Budapest', arrival='2026-09-11T11:00:00'):
    add(db, 'London Luton', destination, '2026-09-11T08:00:00', arrival, logical=('London', destination))


def home(db, departure='2026-09-12T15:00:00', arrival='2026-09-12T17:00:00', destination='Budapest', airport='Liverpool'):
    add(db, destination, airport, departure, arrival, 'W2')


def search(db, **kwargs):
    kwargs.setdefault('scope', {})
    return released_short_trips(db, 'current', origins=['London Luton'], returns=['Liverpool'], now=NOW, **kwargs)


def test_complete_trip_pairs_different_uk_airports(db):
    outward(db)
    home(db)
    result = search(db)
    trip = result['trips'][0]
    assert trip['stay_hours'] == 28
    assert trip['daytime_hours'] == 12.5
    assert trip['different_airports']
    assert trip['outbound'][0]['origin'] == 'London Luton'
    assert trip['return_airport'] == 'Liverpool'
    assert result['total'] == 1


def test_excluded_connection_airport_blocks_transit_until_exclusion_removed(db):
    outward(db)
    add(db, 'Budapest', 'Bilbao', '2026-09-12T15:00:00', '2026-09-12T18:00:00')
    add(db, 'Bilbao', 'Liverpool', '2026-09-12T21:00:00', '2026-09-12T22:00:00')
    scope = {'excluded_airports': ['Bilbao'], 'connection_airports': ['Bilbao']}
    assert search(db, scope=scope, max_stops=1)['total'] == 0
    result = search(db, scope=dict(scope, excluded_airports=[]), max_stops=1)
    assert result['total'] == 1
    assert result['trips'][0]['destination'] == 'Budapest'
    assert search(db, scope=dict(scope, excluded_countries=['Spain']), max_stops=1)['total'] == 0
    assert search(db, scope={'excluded_airports': ['Bilbao']}, max_stops=1)['total'] == 0


@pytest.mark.parametrize('departure,arrival', [
    ('2026-09-12T07:00:00', '2026-09-12T09:00:00'),
    ('2026-09-12T11:00:00', '2026-09-12T13:00:00'),
])
def test_overnight_and_exactly_24h_rejected(db, departure, arrival):
    outward(db)
    home(db, departure, arrival)
    assert search(db)['trips'] == []


def test_more_than_24_not_rounded_down(db):
    outward(db)
    home(db, '2026-09-12T11:01:00', '2026-09-12T13:01:00')
    assert search(db)['total'] == 1
    assert search(db, min_stay_hours=30)['total'] == 0


def test_daytime_filter_is_distinct_from_stay(db):
    outward(db, arrival='2026-09-11T23:00:00')
    home(db, '2026-09-13T00:30:00', '2026-09-13T02:00:00')
    assert search(db)['trips'][0]['daytime_hours'] == 12
    assert search(db, min_daytime_hours=16)['total'] == 0


def test_monday_morning_deadline_and_any_weekday(db):
    outward(db)
    home(db, '2026-09-14T06:00:00', '2026-09-14T08:00:00')
    assert search(db, return_by=local_datetime('2026-09-14T08:00', UK_ZONE))['total'] == 1
    assert search(db, return_by=local_datetime('2026-09-14T07:59', UK_ZONE))['total'] == 0
    assert search(db, leave_after=local_datetime('2026-09-11T08:01', UK_ZONE))['total'] == 0


def test_only_current_released_verified_flights_including_partial_scan(db):
    outward(db)
    db.upsert_pdf_run('old', '2026-09-10', '2026-09-10', '2026-09-14', 2)
    db.mark_pdf_scanned('old')
    add(db, 'Budapest', 'Liverpool', '2026-09-12T15:00', '2026-09-12T17:00', run='old')
    assert search(db)['total'] == 0
    home(db, '2026-09-15T15:00', '2026-09-15T17:00')
    assert search(db)['total'] == 0
    home(db)
    with db.connect() as conn:
        conn.execute("UPDATE pdf_runs SET scanned_at=NULL WHERE run_id='current'")
        conn.execute("UPDATE route_checks SET complete=0 WHERE origin='London'")
    assert search(db)['total'] == 1
    assert search(db)['scan_partial']


def test_past_flights_and_unchecked_rows_excluded(db):
    outward(db)
    home(db)
    assert search(db, leave_after=local_datetime('2026-09-11T09:00', UK_ZONE))['total'] == 0
    with db.connect() as conn:
        conn.execute("DELETE FROM route_checks WHERE origin='Budapest'")
    assert search(db)['total'] == 0


@pytest.mark.parametrize('scope', [
    {'excluded_countries': ['Hungary']}, {'excluded_airports': ['BUD']},
    {'excluded_routes': [['Budapest', 'Liverpool']]},
    {'destination_mode': 'exclude', 'destinations': ['Budapest']},
])
def test_exclusions_apply_to_every_leg(db, scope):
    outward(db)
    home(db)
    assert search(db, scope=scope)['total'] == 0


def test_exact_airport_selection_and_ambiguous_london(db):
    add(db, 'London Gatwick', 'Budapest', '2026-09-11T08:00', '2026-09-11T11:00', logical=('London', 'Budapest'))
    home(db)
    assert search(db)['total'] == 0
    add(db, 'London', 'Budapest', '2026-09-11T08:00', '2026-09-11T11:00')
    assert search(db)['total'] == 0
    assert search(db)['omitted_times'] == 1


def test_connections_with_same_airport_and_approved_hubs(db):
    outward(db)
    add(db, 'Budapest', 'Rome', '2026-09-11T14:00', '2026-09-11T16:00', 'W3')
    home(db, destination='Rome', departure='2026-09-13T17:00', arrival='2026-09-13T19:00')
    assert search(db, destinations=['Rome'])['total'] == 0
    assert search(db, destinations=['Rome'], max_stops=1)['total'] == 0
    result = search(db, destinations=['Rome'], max_stops=1, scope={'connection_hubs': ['Budapest']})
    assert result['trips'][0]['stops'] == 1
    assert result['trips'][0]['stay_hours'] == 49
    assert not search(db, country='Italy', max_stops=1, scope={'connection_hubs': ['Budapest']},
                      avoid_via='Budapest')['total']
    assert search(db, destinations=['Rome'], max_stops=1, scope={'connection_hubs': ['Budapest']}, max_layover_minutes=150)['total'] == 0
    assert search(db, destinations=['Rome'], max_stops=1, scope={'connection_hubs': ['Budapest']}, max_journey_minutes=300)['total'] == 0


def test_return_connection_and_cross_airport_rejected(db):
    outward(db, 'Rome', '2026-09-11T12:00')
    add(db, 'Rome', 'Bucharest Otopeni', '2026-09-13T12:30', '2026-09-13T15:30', 'W3')
    home(db, destination='Bucharest Otopeni', departure='2026-09-13T18:00', arrival='2026-09-13T20:00')
    assert search(db, max_stops=1, scope={'connection_hubs': ['Bucharest']})['total'] == 1
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET physical_origin='Bucharest Baneasa' WHERE origin='Bucharest Otopeni'")
    assert search(db, max_stops=1, scope={'connection_hubs': ['Bucharest']})['total'] == 0


def test_preferred_sort_and_no_limit_before_pairing(db):
    outward(db)
    home(db)
    outward(db, 'Rome', '2026-09-11T12:00')
    home(db, destination='Rome')
    result = search(db, scope={'preferred_destinations': ['Rome']}, limit=1)
    assert result['total'] == 2
    assert result['limited']
    assert result['trips'][0]['destination'] == 'Rome'
    assert search(db, work_limit=1)['incomplete']


def test_offset_timestamps_recovered_and_unknown_zone_omitted(db):
    add(db, 'London Luton', 'Budapest', '2026-09-11T07:00', '2026-09-11T09:00',
        texts=('2026-09-11T08:00:00+01:00', '2026-09-11T11:00:00+02:00'))
    home(db)
    assert search(db)['trips'][0]['stay_hours'] == 28
    assert '08:00' in search(db)['trips'][0]['outbound'][0]['departure']
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET physical_destination='ZZZ' WHERE origin='London Luton'")
    assert search(db)['total'] == 0
    assert search(db)['omitted_times'] == 1


def test_dst_clock_change_is_real_elapsed_time(db):
    with db.connect() as conn:
        conn.execute("UPDATE pdf_runs SET departure_start='2026-10-23', departure_end='2026-10-26'")
    add(db, 'London Luton', 'Budapest', '2026-10-24T08:00', '2026-10-24T11:00')
    add(db, 'Budapest', 'Liverpool', '2026-10-25T11:00', '2026-10-25T13:00')
    assert search(db)['trips'][0]['stay_hours'] == 25
    with pytest.raises(ValueError):
        local_datetime('2026-10-25T01:30', UK_ZONE)


@pytest.fixture
def web(db, monkeypatch):
    monkeypatch.setattr("flight_eligibility.now_utc", lambda: NOW)
    root = Path(__file__).resolve().parents[1]
    app = Flask(__name__, template_folder=str(root / 'templates'), static_folder=str(root / 'static'))
    app.secret_key = 'test'
    app.add_url_rule('/', 'index', lambda: 'planner')
    app.add_url_rule('/flights', 'all_flights', lambda: 'flights')
    app.jinja_env.globals['csrf_token'] = lambda: 'csrf'
    ctx = {'origins': ['London Luton', 'Liverpool'], 'pairs': [('London', 'Budapest'), ('Budapest', 'Liverpool')],
           'ready': True, 'run_id': 'current', 'scope': {'origins': ['London Luton', 'Liverpool']}}
    from notebook_blueprint import create_notebook_blueprint
    app.register_blueprint(create_notebook_blueprint(lambda: request_token()))
    app.register_blueprint(create_short_trips_blueprint(lambda: ctx, db, lambda: request_token()))
    def request_token():
        from flask import request
        return request.form.get('csrf_token') == 'csrf'
    return app, ctx


def test_form_get_validation_and_rendered_results(web, db, monkeypatch):
    import short_trips_blueprint as module
    real = module.released_short_trips
    monkeypatch.setattr(module, 'released_short_trips', lambda *a, **kw: real(*a, now=NOW, **kw))
    app, ctx = web
    outward(db)
    home(db)
    with app.test_client() as client:
        response = client.get('/short-trips')
        assert response.status_code == 200
        assert b'Land in the UK by' in response.data
        assert client.post('/short-trips').status_code == 400
        response = client.post('/short-trips', data={'csrf_token': 'csrf', 'origins': 'London Luton', 'returns': 'Liverpool'})
        assert response.status_code == 200
        assert b'1 complete trip found' in response.data
        # Save the actual rendered snapshot, including the resolved airport offsets.
        import html, re
        from trip_notebook import list_trips
        payload = html.unescape(re.search(r'name="snapshot" value="([^"]+)"', response.text).group(1))
        assert client.post('/saved-trips', data={'csrf_token':'csrf', 'snapshot':payload}).status_code == 302
        saved = list_trips()[0]
        assert saved['kind'] == 'roundtrip' and saved['calendar_ready']
        assert '2026' in saved['legs'][0]['departure']
        exported = client.get(f'/saved-trips/{saved["id"]}/download.ics')
        assert exported.status_code == 200 and exported.data.count(b'BEGIN:VEVENT') == 2
        assert b'28h 0m at destination' in response.data
        assert b'Different UK return airport' in response.data
        assert 'Est. AYCF fees €19.98' in response.text
        assert saved['aycf_total_eur'] == '19.98'
        assert 'Est. AYCF fees €19.98' in client.get('/saved-trips').text
        assert 'Est. AYCF fees €19.98' in client.get(f'/saved-trips/{saved["id"]}/download.txt').text
        for extra in ({'origins': 'Budapest'}, {'destination': 'Fake'}, {'max_stops': 'nan'}, {'min_stay_hours': '12'}, {'return_by': 'bad'}):
            assert client.post('/short-trips', data={'csrf_token': 'csrf', 'origins': 'London Luton', 'returns': 'Liverpool', **extra}).status_code == 400
        ctx['ready'] = False
        with db.connect() as conn:
            conn.execute("UPDATE pdf_runs SET scanned_at=NULL WHERE run_id='current'")
        partial = client.post('/short-trips', data={'csrf_token': 'csrf', 'origins': 'London Luton', 'returns': 'Liverpool'})
        assert partial.status_code == 200
        assert b'Scan coverage is incomplete' in partial.data
        ctx['run_id'] = 'not-scanned'
        assert client.post('/short-trips', data={'csrf_token': 'csrf', 'origins': 'London Luton', 'returns': 'Liverpool'}).status_code == 400


def test_two_stops_each_way_remain_complete_trips(db):
    outward(db)
    add(db, 'Budapest', 'Rome', '2026-09-11T14:00', '2026-09-11T16:00', 'W3')
    add(db, 'Rome', 'Athens', '2026-09-11T19:00', '2026-09-11T22:00', 'W4')
    add(db, 'Athens', 'Rome', '2026-09-13T09:00', '2026-09-13T10:00', 'W5')
    add(db, 'Rome', 'Budapest', '2026-09-13T13:00', '2026-09-13T15:00', 'W6')
    home(db, '2026-09-13T18:00', '2026-09-13T20:00')
    result = search(db, destinations=['Athens'], max_stops=2, scope={'connection_hubs': ['Budapest', 'Rome']})
    assert result['total'] == 1
    assert result['trips'][0]['stops'] == 4
    assert result['trips'][0]['aycf_total_eur'] == '59.94'
    assert result['trips'][0]['stay_hours'] == 35
    assert search(db, destinations=['Athens'], max_stops=1, scope={'connection_hubs': ['Budapest', 'Rome']})['total'] == 0


@pytest.mark.parametrize('width', [390, 1280])
def test_short_trip_browser(web, db, monkeypatch, tmp_path, width):
    playwright = pytest.importorskip('playwright.sync_api')
    import threading
    import os
    from werkzeug.serving import make_server
    import short_trips_blueprint as module
    real = module.released_short_trips
    monkeypatch.setattr(module, 'released_short_trips', lambda *a, **kw: real(*a, now=NOW, **kw))
    outward(db)
    home(db)
    app, ctx = web
    server = make_server('127.0.0.1', 0, app)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch()
            page = browser.new_page(viewport={'width': width, 'height': 844})
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.goto(f'http://127.0.0.1:{server.server_port}/short-trips')
            preset = page.get_by_role('button', name='This weekend', exact=True)
            preset.click()
            assert page.locator('#leave-after').input_value() == preset.get_attribute('data-leave')
            assert page.locator('#return-by').input_value() == preset.get_attribute('data-return')
            page.get_by_role('button', name='Clear dates').click()
            assert not page.locator('#return-by').input_value()
            page.locator('#trip-airports summary').click()
            page.locator('[name="origins"][value="Liverpool"]').uncheck()
            page.locator('[name="returns"][value="London Luton"]').uncheck()
            page.get_by_role('button', name='Find complete trips').click()
            playwright.expect(page.get_by_role('heading', name='1 complete trip found')).to_be_visible()
            playwright.expect(page.get_by_text('28h 0m at destination')).to_be_visible()
            assert page.locator('[name="origins"][value="London Luton"]').is_checked()
            assert not page.locator('[name="returns"][value="London Luton"]').is_checked()
            assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
            link = page.get_by_role('link', name='Check in Wizz')
            page.mouse.move(0, 0)
            resting_color = link.evaluate('node => getComputedStyle(node).color')
            link.hover()
            playwright.expect(link).to_have_css('color', resting_color)
            artifacts = Path(os.environ.get('BROWSER_ARTIFACT_DIR', str(tmp_path)))
            artifacts.mkdir(parents=True, exist_ok=True)
            page.screenshot(path=str(artifacts / f'short-trips-{width}.png'), full_page=True)
            card = page.locator('.short-trip-result').first
            assert card.locator('summary').inner_text() == 'Flight details · 2 flights'
            card.locator('summary').click()
            playwright.expect(card.get_by_role('heading', name='Return to UK')).to_be_visible()
            card.locator('summary').click()
            # A phone can deny clipboard access. The itinerary must still be copyable.
            if width == 390:
                page.evaluate("Object.defineProperty(navigator, 'clipboard', {value: undefined})")
            else:
                page.context.grant_permissions(['clipboard-read', 'clipboard-write'])
            card.get_by_role('button', name='Copy itinerary').click()
            if width == 390:
                field = card.get_by_role('textbox', name='Itinerary to copy')
                playwright.expect(field).to_be_visible()
                text = field.input_value()
            else:
                playwright.expect(card.get_by_text('Itinerary copied.')).to_be_visible()
                text = page.evaluate('navigator.clipboard.readText()')
            assert 'London Luton' in text and 'Liverpool' in text and 'Return to UK' in text
            assert 'Booking window open' in text and 'Check each seat' in text
            assert 'Est. AYCF fees €19.98' in text
            page.get_by_text('Change search', exact=True).click()
            page.locator('#min-stay').select_option('36')
            page.get_by_role('button', name='Find complete trips').click()
            playwright.expect(page.get_by_role('heading', name='No complete trip fits these choices yet.')).to_be_visible()
            # Retry a date range without silently changing the destination.
            page.get_by_text('Change search', exact=True).click()
            page.locator('#destination').select_option(label='Budapest')
            page.get_by_role('button', name='Next weekend').click()
            page.get_by_role('button', name='Find complete trips').click()
            page.get_by_role('link', name='Use scanned dates').click()
            playwright.expect(page.locator('#destination')).to_have_value('Budapest')
            assert page.locator('#min-stay').input_value() == '36'
            assert not page.locator('#leave-after').input_value()
            assert not page.locator('#return-by').input_value()
            assert not page.locator('[name="returns"][value="London Luton"]').is_checked()
            # Two dates can be ordered correctly but still be in the past.
            page.locator('#trip-dates summary').click()
            page.locator('#leave-after').fill('2001-01-01T12:00')
            page.locator('#return-by').fill('2001-01-03T09:00')
            page.get_by_role('button', name='Find complete trips').click()
            playwright.expect(page.locator('#return-by')).to_be_focused()
            playwright.expect(page.locator('#return-by-error')).to_contain_text('future UK arrival')
            assert not page.locator('#trip-airports').evaluate('e => e.open')
            assert not page.locator('#trip-limits').evaluate('e => e.open')
            page.get_by_role('button', name='Clear dates').click()
            assert not page.locator('#return-by-error').count()
            assert page.locator('#destination').input_value() == 'Budapest'
            assert not errors
            browser.close()
    finally:
        server.shutdown()
        worker.join(timeout=5)


def test_reported_early_returns_cannot_make_a_24_hour_trip(db):
    add(db, 'London Luton', 'Timisoara', '2026-09-11T08:10', '2026-09-11T13:00')
    add(db, 'Timisoara', 'London Luton', '2026-09-11T06:35', '2026-09-11T07:30', 'W2')
    add(db, 'London Luton', 'Yerevan', '2026-09-11T14:20', '2026-09-11T22:35', 'W3')
    add(db, 'Yerevan', 'London Luton', '2026-09-11T23:10', '2026-09-12T01:40', 'W4')
    result = released_short_trips(db, 'current', {}, ['London Luton'], ['London Luton'], now=NOW)
    assert result['uk_departures'] == result['uk_returns'] == 2
    assert result['total'] == 0
    # A later available return must first be checked and cached by the scanner.
    add(db, 'Timisoara', 'London Luton', '2026-09-13T06:35', '2026-09-13T07:30', 'W5')
    result = released_short_trips(db, 'current', {}, ['London Luton'], ['London Luton'], now=NOW)
    assert result['total'] == 1
    assert result['trips'][0]['stay_label'] == '41h 35m'


@pytest.mark.parametrize('offset, expected', [
    (3 * 3600 - 1, 'closed'), (3 * 3600, 'open'), (3 * 3600 + 1, 'open'),
    (72 * 3600 - 1, 'open'), (72 * 3600, 'open'), (72 * 3600 + 1, 'later'),
])
def test_booking_boundaries_in_elapsed_seconds(offset, expected):
    from datetime import timedelta
    from short_trips import leg_evidence
    assert leg_evidence(NOW + timedelta(seconds=offset), NOW.isoformat(), NOW)['window'] == expected


def test_closed_outbound_cannot_form_trip(db):
    add(db, 'London Luton', 'Budapest', '2026-09-11T03:00', '2026-09-11T06:00')
    home(db)
    result = search(db)
    assert result['closed_legs'] == 1 and result['total'] == 0


def test_conditional_return_and_old_observation_are_independent(web, db, monkeypatch):
    import short_trips_blueprint as module
    real = module.released_short_trips
    monkeypatch.setattr(module, 'released_short_trips', lambda *a, **kw: real(*a, now=NOW, **kw))
    outward(db)
    home(db, '2026-09-14T08:00', '2026-09-14T10:00')
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET fetched_at='2026-09-08T23:00:00'")
        conn.execute("UPDATE route_flights SET fetched_at='2026-09-11T01:00:00+01:00' WHERE flight_code='W1'")
    trip = search(db)['trips'][0]
    assert trip['needs_recheck'] and trip['opens_later']
    assert trip['outbound'][0]['freshness'] == 'recent'
    assert trip['return_legs'][0]['freshness'] == 'stale'
    assert trip['return_legs'][0]['opens_at'] == 'Fri 11 Sep 07:00 UK'
    app, _ = web
    with app.test_client() as client:
        response = client.post('/short-trips', data={'csrf_token': 'csrf', 'origins': 'London Luton',
                               'returns': 'Liverpool', 'destination': 'Budapest'})
        assert response.status_code == 200
        card = response.get_data(as_text=True).split('short-trip-result"', 1)[1].split('</article>', 1)[0]
        for label in ('Part of this trip opens later', 'Recheck availability', 'Over 24 hours old',
                      'Opens Fri 11 Sep 07:00 UK', 'Seen 2026-09-11 00:00 UTC'):
            assert label in card
        form = client.get('/short-trips').get_data(as_text=True)
        assert 'name="returns" value="Liverpool" checked' in form
        assert 'name="returns" value="London Luton" checked' not in form
        assert '<option selected>Budapest</option>' not in form


def test_fresh_open_trip_ranks_first_and_stale_candidates_remain(db):
    outward(db)
    home(db)
    outward(db, 'Rome', '2026-09-11T12:00')
    home(db, destination='Rome')
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET fetched_at='2026-09-10T00:00:00'")
        conn.execute("UPDATE route_flights SET fetched_at='bad' WHERE origin='Rome'")
    report = search(db, scope={'preferred_destinations': ['Rome']})
    first, second = report['trips']
    assert first['destination'] == 'Budapest' and not first['needs_recheck']
    assert second['destination'] == 'Rome' and second['needs_recheck']
    assert second['return_legs'][0]['freshness'] == 'unknown'


def test_duplicate_physical_flight_uses_latest_observation(db):
    outward(db)
    add(db, 'London Luton', 'Budapest', '2026-09-11T08:00', '2026-09-11T11:00')
    home(db)
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET fetched_at='2026-09-10T23:00:00'")
        conn.execute("UPDATE route_flights SET fetched_at='2026-09-08T23:00:00' WHERE origin='London'")
    report = search(db)
    assert report['total'] == 1
    assert not report['trips'][0]['needs_recheck']


def test_dated_westbound_arrival_uses_provider_date_and_overnight_offset_clock_rolls():
    from short_trips import flight_local_times
    row = dict(travel_date='2026-11-14', departure='2026-11-14T13:00',
               arrival='2026-11-15T12:55', departure_text='2026-11-14T13:00',
               arrival_text='2026-11-14T12:55')
    dep, arr = flight_local_times(row, 'Budapest', 'Liverpool')
    assert arr.astimezone(timezone.utc) > dep.astimezone(timezone.utc)
    assert arr.date() == dep.date()
    row.update(departure_text='23:30+01:00', arrival_text='01:30Z')
    _, arr = flight_local_times(row, 'Budapest', 'Liverpool')
    assert arr.isoformat() == '2026-11-15T01:30:00+00:00'


def test_sort_by_travel_time_applies_before_the_display_limit(db):
    outward(db)
    home(db, '2026-09-13T20:00', '2026-09-13T23:00')
    outward(db, 'Rome', '2026-09-11T10:15')
    home(db, '2026-09-12T14:00', '2026-09-12T15:00', destination='Rome')
    assert search(db, limit=1)['trips'][0]['destination'] == 'Budapest'
    assert search(db, limit=1, sort_by='travel')['trips'][0]['destination'] == 'Rome'


def test_unresolved_legacy_group_cannot_prove_return(db):
    outward(db, 'Warsaw')
    home(db, destination='Warsaw')
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET physical_destination='' WHERE destination='Warsaw'")
    report = search(db)
    assert not report['trips'] and report['omitted_times'] == 1


def test_weekend_beyond_inventory_skips_pairing_and_offers_scanned_dates(web, db, monkeypatch):
    from datetime import timedelta
    import short_trips_blueprint as module
    outward(db)
    app, ctx = web
    after = datetime.now(UK_ZONE).date() + timedelta(days=14)
    monkeypatch.setattr(module, 'released_short_trips', lambda *a, **kw: pytest.fail('Uncovered dates'))
    response = app.test_client().post('/short-trips', data={
        'csrf_token': 'csrf', 'origins': 'London Luton', 'returns': 'Liverpool',
        'leave_after': f'{after}T16:00', 'return_by': f'{after + timedelta(days=3)}T09:00'})
    assert '0 of 4 days covered' in response.text and 'Use scanned dates' in response.text
    assert 'No complete trip' not in response.text


def test_invalid_deadlines_are_explained_without_search_or_preferences(web, db, monkeypatch):
    from datetime import timedelta
    import short_trips_blueprint as module
    app, _ = web
    outward(db)
    monkeypatch.setattr(module, 'released_short_trips', lambda *a, **kw: pytest.fail('Invalid times'))
    monkeypatch.setattr(module, 'save_trip_preferences', lambda *a, **kw: pytest.fail('Invalid search'))
    after = datetime.now(UK_ZONE).date() + timedelta(days=5)
    for leave, back, field, message in (
        ('2000-01-01T15:00', '2000-01-02T15:00', 'return-by', 'future UK arrival'),
        (f'{after}T15:00', f'{after}T13:00', 'return-by', 'after your departure'),
        ('2027-03-28T01:10', '', 'leave-after', 'unambiguous'),
    ):
        response = app.test_client().post('/short-trips', data={
            'csrf_token': 'csrf', 'origins': 'London Luton', 'returns': 'Liverpool',
            'leave_after': leave, 'return_by': back})
        assert response.status_code == 400
        assert f'id="{field}-error"' in response.text and message in response.text
        assert 'aria-invalid="true" autofocus' in response.text


def test_day_trip_and_local_time_bands_keep_longer_default(db):
    outward(db, arrival='2026-09-11T09:30')
    home(db, departure='2026-09-11T21:30', arrival='2026-09-11T23:00')
    assert not search(db)['total']
    trip, = search(db, nights=0, depart_band='6', arrive_band='18')['trips']
    assert (trip['stay_hours'], trip['daytime_hours'], trip['nights']) == (12, 8.5, 0)
    assert not search(db, nights=1)['total']
    assert search(db, nights=0, country='Hungary')['total'] == 1
    assert not search(db, nights=0, country='Italy')['total']
    assert not search(db, nights=0, overnight_mode='only')['total']
    assert not search(db, nights=0, arrive_band='12')['total']
    assert not search(db, nights=0, min_daytime_hours=10)['total']


@pytest.mark.parametrize('day,nights', [(12, 1), (13, 2), (14, 3)])
def test_count_local_nights(db, day, nights):
    outward(db)
    home(db, departure=f'2026-09-{day}T07:00', arrival=f'2026-09-{day}T09:00')
    assert search(db, nights=nights)['total'] == 1
    assert not search(db, nights=0)['total']


def test_one_leader_per_destination_before_limit_and_full_expansion(db):
    for origin, dest, stamp in [('London Luton', 'Budapest', '2026-09-11T06:00'),
                                ('Budapest', 'Liverpool', '2026-09-13T15:00')]:
        from datetime import timedelta
        dep = datetime.fromisoformat(stamp)
        db.replace_route_check('current', origin, dest, dep.date(), [
            Flight(origin, dest, f'W6{i:03}', dep + timedelta(minutes=i),
                   dep + timedelta(hours=3, minutes=i), '', '') for i in range(10)])
    outward(db, destination='Warsaw Chopin')
    home(db, destination='Warsaw Chopin')
    report = search(db, grouped=True)
    assert report['total'] == 101
    assert {t['destination']: t['choices'] for t in report['trips']} == {'Budapest': 100, 'Warsaw Chopin': 1}
    assert len(search(db, focus='Budapest')['trips']) == 100
    assert len({t['destination'] for t in search(db)['trips']}) == 2


def test_different_foreign_airport_requires_distance_and_ground_time(db):
    from trip_notebook import snapshot_for_result
    outward(db, destination='Warsaw Modlin')
    home(db, destination='Warsaw Chopin')
    assert not search(db, nearby_km=50)['total']
    assert not search(db, change_minutes=120)['total']
    trip, = search(db, nearby_km=50, change_minutes=120, change_cost='17.80')['trips']
    assert trip['change_km'] < 50 and trip['change_minutes'] == 120
    note = snapshot_for_result(trip, 'roundtrip')['change_note']
    assert 'Warsaw Chopin' in note and '£17.80' in note
    assert not search(db, nearby_km=50, change_minutes=240)['total']


def test_trip_alert_needs_all_exact_open_observations_and_deduplicates(db, monkeypatch):
    import watch_service
    from trip_notebook import save_trip, snapshot_for_result, list_trips, remove_trip
    from unittest.mock import Mock
    monkeypatch.setattr('flight_eligibility.now_utc', lambda: NOW)
    monkeypatch.setattr('trip_alerts.now_utc', lambda: NOW)
    monkeypatch.setattr(watch_service, 'load_scope', lambda: {})
    send = Mock(return_value=(True, ''))
    monkeypatch.setattr(watch_service, '_run_notification', send)
    outward(db)
    home(db)
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET fetched_at=?", (NOW.isoformat(),))
        conn.execute("UPDATE route_checks SET complete=1")
    plan = snapshot_for_result(search(db)['trips'][0], 'roundtrip')
    identity, _ = save_trip(plan, watch=True)
    assert list_trips()[0]['watching']
    with db.connect() as conn:
        conn.execute("UPDATE route_checks SET complete=0 WHERE destination='Liverpool'")
    assert not watch_service.check_watches(db)['notifications']
    with db.connect() as conn:
        conn.execute("UPDATE route_checks SET complete=1")
        conn.execute("UPDATE route_flights SET flight_code='W9' WHERE destination='Liverpool'")
    assert not watch_service.check_watches(db)['notifications']
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET flight_code='W2' WHERE destination='Liverpool'")
    assert watch_service.check_watches(db, notify=False)['new_matches'] == 1
    assert watch_service.check_watches(db)['notifications'] == 1
    save_trip(plan)
    assert not watch_service.check_watches(db)['notifications']
    assert send.call_count == 1
    remove_trip(identity)
    save_trip(plan)
    assert not list_trips()[0]['watching']
