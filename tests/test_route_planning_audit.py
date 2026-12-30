"""Audit regressions exercised through the local Termux form and real SQLite cache."""
from datetime import date, datetime, time, timedelta, timezone
from html import unescape
import json
import re

import pytest

import flight_eligibility
from app import create_app
from cache_db import ScanCacheDB
from scanner import Flight
from termux.multi_search import bp
from tests.test_planner_home import _serve_home, browser
from trip_notebook import list_trips, pair_routes, save_trip


@pytest.fixture
def routes(tmp_path, monkeypatch):
    day = date.today()
    now = datetime.combine(day, time(14), tzinfo=timezone.utc)
    monkeypatch.setattr(flight_eligibility, 'now_utc', lambda: now)
    monkeypatch.setenv('AYCF_CACHE_DIR', str(tmp_path))
    direct = tmp_path / 'direct-data'
    direct.mkdir()
    (direct / 'routes.csv').write_text(
        'departure_from,departure_to,data_generated\n' +
        ''.join(f'{a},{b},{day}T07:00:00\n' for a, b in [
            ('Liverpool', 'Budapest'), ('Budapest', 'Liverpool'), ('Liverpool', 'Tirana'),
            ('Tirana', 'Liverpool'), ('Iasi', 'Liverpool')]))
    app = create_app(local_catalogue=True)
    app.register_blueprint(bp)
    app.jinja_env.globals['multi_search_enabled'] = True
    app.testing = True
    client = app.test_client()
    client.get('/')
    with client.session_transaction() as session:
        token = session['csrf_token']
    db = ScanCacheDB()
    run = db.latest_pdf_run()['run_id']
    tomorrow = day + timedelta(days=1)

    def add(start, end, when, times, age=1):
        flights = []
        for hour, landing in times:
            dep = datetime.combine(when, time(hour))
            arr = datetime.combine(when, time(landing))
            flights.append(Flight(start, end, f'W{hour:02d}00', dep, arr, '', ''))
        db.replace_route_check(run, start, end, when, flights, observed_at=(now-timedelta(hours=age)).isoformat())
    add('Liverpool', 'Budapest', day, [(8, 11), (16, 19), (20, 23)])
    add('Liverpool', 'Budapest', tomorrow, [(9, 12)])
    add('Budapest', 'Liverpool', tomorrow, [(7, 9), (18, 20)])
    add('Liverpool', 'Tirana', tomorrow, [(10, 14)], age=49)
    add('Tirana', 'Liverpool', tomorrow, [])
    add('Iasi', 'Liverpool', tomorrow, [])
    form = dict(csrf_token=token, origins='Liverpool', destinations='Budapest', destination='Budapest',
                max_stops='0', start_date=day.isoformat(), days=1)
    return app, client, form, now, tomorrow


def snapshot(response):
    return json.loads(unescape(re.search(r'name="snapshot" value="([^"]+)"', response.text)[1]))


@pytest.mark.parametrize('path', ['/scan', '/multi-scan'])
def test_only_eligible_departures_can_be_saved_and_stale_evidence_survives(routes, path, monkeypatch):
    _, client, form, now, tomorrow = routes
    response = client.post(path, data=form)
    assert response.status_code == 200
    assert 'W2000' in response.text and 'W0800' not in response.text and 'W1600' not in response.text
    plan = snapshot(response)
    assert plan['legs'][0]['checked_utc'] == (now-timedelta(hours=1)).isoformat()
    save_trip(plan)
    stale = client.post(path, data=dict(form, start_date=tomorrow, destinations='Tirana', destination='Tirana'))
    assert 'Recheck needed' in stale.text and 'Checked' in stale.text
    stale_id, _ = save_trip(snapshot(stale))
    saved = {item['id']: item for item in list_trips()}
    assert 'Recheck needed' in saved[stale_id]['status']
    monkeypatch.setattr(flight_eligibility, 'now_utc', lambda: now + timedelta(hours=4))
    assert 'Booking closed' in client.get('/saved-trips').text
    with pytest.raises(ValueError, match='closed'):
        save_trip(plan)
    assert len(list_trips()) == 2


@pytest.mark.parametrize('path', ['/scan', '/multi-scan'])
def test_empty_partial_outside_and_pending_are_distinct(routes, path):
    _, client, form, now, tomorrow = routes
    last = now.date() + timedelta(days=3)
    later = last + timedelta(days=2)
    def search(**params):
        return client.post(path, data=dict(form, **params)).text
    assert '1 of 4 days covered' in search(start_date=last, days=4)
    outside = search(start_date=later)
    assert 'Outbound outside this scan' in outside and 'No outbound match' not in outside
    assert 'Try ' in outside and 'Departures through' in outside
    back = search(start_date=tomorrow, return_trip='on', return_start_date=later)
    assert 'W0900' in back and 'Return outside this scan' in back and 'No return match' not in back
    empty = search(start_date=tomorrow, origins='Tirana', destinations='Liverpool', destination='Liverpool')
    assert 'return_start_date=' + last.isoformat() in back and 'start_date=' + tomorrow.isoformat() in back
    impossible = search(start_date=later, after=str(later) + 'T12:00:00+01:00')
    assert 'Try ' not in impossible and 'after=' in impossible
    assert 'No seats found in the completed checks' in empty
    assert 'availability unknown' in search(start_date=tomorrow + timedelta(days=1))


def test_man_return_cutoff_applies_to_exact_departure_before_limiting(routes, monkeypatch):
    _, client, form, now, tomorrow = routes
    monkeypatch.setenv('AYCF_MAX_RESULTS', '1')
    response = client.post('/multi-scan', data=dict(form, origins='Budapest', destinations='Liverpool',
                           start_date=tomorrow, after=f'{tomorrow}T12:00:00+01:00'))
    assert 'W1800' in response.text and 'W0700' not in response.text
    assert 'Earliest departure' in response.text and 'after=' in response.text


def test_pair_rejects_early_return_wrong_airport_and_unknown_instant(routes):
    _, client, form, now, tomorrow = routes
    outbound = snapshot(client.post('/multi-scan', data=dict(form, start_date=tomorrow)))
    inbound = snapshot(client.post('/multi-scan', data=dict(form, start_date=tomorrow,
                                                             origins='Budapest', destinations='Liverpool')))
    with pytest.raises(ValueError, match='at least'):
        pair_routes(outbound, inbound)
    inbound['legs'][0]['destination'] = 'London Luton'
    with pytest.raises(ValueError, match='same airports'):
        pair_routes(outbound, inbound)
    inbound['legs'][0].update(departure_iso=None, arrival_iso=None)
    with pytest.raises(ValueError, match='Confirm'):
        pair_routes(outbound, inbound)


def test_edit_return_then_save_only_compatible_pair(routes, browser):
    from playwright.sync_api import expect
    app, client, form, now, tomorrow = routes
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 360, 'height': 800})
        page.set_default_timeout(5000)
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        base = f'http://127.0.0.1:{port}'
        page.goto(base + f'/?origin=BUD&after={tomorrow}T12:00:00%2B01:00')
        expect(page.locator('#origin-summary')).to_have_text('Budapest')
        expect(page.locator('#return-context')).to_contain_text('12:00')
        page.locator('#destination-search').fill('Liverpool')
        page.locator('#find-routes').click()
        expect(page.locator('#outbound-results article')).to_have_count(1)
        expect(page.locator('#outbound-results')).to_contain_text('W1800')
        page.get_by_role('link', name='Edit search').first.click()
        expect(page.locator('#return-context')).to_contain_text('12:00')
        page.goto(base)
        page.locator('#origin-picker summary').click()
        origin = page.locator('#origin-filter')
        origin.fill('MAN')
        origin.press('Enter')
        expect(page.locator('#manchester-connect')).to_be_focused()
        assert page.locator('.origin-choice:checked').count() == 0
        origin.fill('Romania')
        expect(page.locator('.origin-choice:visible')).to_have_count(1)
        origin.fill('LPL')
        origin.press('Enter')
        page.locator('#origin-done').click()
        dest = page.locator('#destination-search')
        dest.fill('Tirana')
        page.locator('#start-date').fill(tomorrow.isoformat())
        page.locator('#search-days').select_option('1')
        page.locator('#journey-options summary').click()
        page.locator('#return_trip').check()
        page.locator('#return-start').fill(tomorrow.isoformat())
        page.locator('#journey-options summary').click()
        dest.fill('B')
        dest.fill('Budapest')
        expect(page.locator('#return_trip')).to_be_checked()
        expect(page.locator('#return-start')).to_have_value(tomorrow.isoformat())
        page.locator('#find-routes').click()
        expect(page.locator('#return-visible')).to_have_text('2')
        page.locator('#filter-text').fill('W0900')
        expect(page.locator('#return-visible')).to_have_text('0')
        choose = page.get_by_role('button', name='Choose outbound')
        choose.click()
        expect(page.locator('#return-visible')).to_have_text('1')
        expect(page.locator('#return-results article:visible')).to_contain_text('W1800')
        expect(page.locator('#return-results article:visible')).to_contain_text('6h at destination · Est. €19.98')
        page.locator('#clear-outbound').click()
        expect(page.locator('#filter-text')).to_have_value('W0900')
        page.locator('#filter-text').fill('')
        expect(page.locator('#return-visible')).to_have_text('2')
        choose.click()
        page.locator('#more-filters').click()
        page.locator('#filter-duration').select_option('240')
        page.locator('#filter-text').fill('W0900')
        expect(page.locator('#pair-summary')).to_contain_text('Filters hide 1 compatible return')
        page.locator('#show-compatible').click()
        expect(page.locator('#return-visible')).to_have_text('1')
        page.get_by_role('button', name='Save round trip').click()
        expect(page.locator('#return-results article:visible [data-save-status]')).to_contain_text('Trip saved')
        [plan] = list_trips()
        assert plan['kind'] == 'roundtrip' and plan['stay_hours'] == 6
        assert [leg['flight_code'] for leg in plan['legs']] == ['W0900', 'W1800']
        page.goto(base + '/saved-trips')
        expect(page.locator('main')).to_contain_text('6.0h at destination')
        assert 'Noneh' not in page.locator('main').inner_text()
        assert not errors
        page.close()


def test_rollover_after_manchester_arrival_uses_local_day_and_absolute_hours():
    from journey_coverage import arrival_cutoff
    # Budapest skips the 02:00 hour in March and repeats it in October.
    assert arrival_cutoff('2026-03-29T01:30:00+01:00', ['BUD']).isoformat() == '2026-03-29T04:30:00+02:00'
    assert arrival_cutoff('2026-10-25T01:30:00+02:00', ['Budapest']).isoformat() == '2026-10-25T02:30:00+01:00'


def test_early_guidance_retains_dates_airports_and_rejects_same_city(routes, browser):
    from playwright.sync_api import expect
    from watch_blueprint import create_watch_blueprint
    app, client, form, now, tomorrow = routes
    # Register the optional UI on a fresh app, sharing this fixture's isolated scan.
    app = create_app(local_catalogue=True)
    app.register_blueprint(bp)
    app.register_blueprint(create_watch_blueprint(ScanCacheDB()))
    app.jinja_env.globals['multi_search_enabled'] = True
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 320, 'height': 640})
        page.set_default_timeout(5000)
        base = f'http://127.0.0.1:{port}'
        page.goto(base)
        page.evaluate('document.fonts.ready')
        btn = page.locator('#find-routes')
        box = btn.bounding_box()
        assert box['y'] + box['height'] < page.locator('.bottom-nav').bounding_box()['y'] - 8
        page.locator('#origin-picker summary').click()
        page.locator('.origin-choice[value=Liverpool]').check()
        page.locator('#origin-done').click()
        destination = page.locator('#destination-search')
        destination.fill('Liverpool')
        btn.click()
        expect(page.locator('#destination-mode-text')).to_contain_text('different destination')
        expect(page.locator('#destination-selected button')).to_have_count(0)
        destination.fill('Budapset')
        btn.click()
        expect(page.locator('#suggest-airport')).to_be_visible()
        page.locator('#suggest-airport').click()
        expect(destination).to_have_value('Budapest')
        page.locator('#start-date').fill(tomorrow.isoformat())
        page.locator('#journey-options summary').click()
        page.locator('#return_trip').check()
        page.locator('#return-start').fill((tomorrow+timedelta(days=6)).isoformat())
        page.locator('#journey-options summary').click()
        expect(page.locator('#date-guide')).to_contain_text('3 of 4 days covered')
        expect(page.locator('#date-guide')).to_contain_text('Return outside this scan')
        page.locator('#date-guide button').click()
        expect(page.locator('#start-date')).to_have_value(tomorrow.isoformat())
        expect(page.locator('#return-start')).to_have_value((tomorrow+timedelta(days=2)).isoformat())
        expect(page.locator('#search-days')).to_have_value('1')
        expect(page.locator('#date-guide')).to_be_hidden()
        expect(destination).to_have_value('Budapest')
        expect(page.locator('#return_trip')).to_be_checked()
        for width in [320, 360, 390]:
            page.set_viewport_size(dict(width=width, height=800))
            page.evaluate("document.documentElement.style.fontSize='200%'")
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        late = f'&after={tomorrow}T23:30:00%2B01:00'
        page.goto(base+'/?origin=BUD'+late)
        earliest = (tomorrow+timedelta(days=1)).isoformat()
        expect(page.locator('#start-date')).to_have_value(earliest)
        expect(page.locator('#start-date')).to_have_attribute('min', earliest)
        page.locator('#return-context button').click()
        expect(page.locator('#start-date')).to_have_attribute('min', now.date().isoformat())
        page.goto(base+'/?origin=SOF'+late)
        page.locator('#watch-return').click()
        expect(page.locator('#origin')).to_have_value('SOF')
        expect(page.locator('#date_from')).to_have_value(earliest)
        page.close()


def test_open_and_recently_checked_filter_keeps_draft_plans_browsable(routes, browser):
    from playwright.sync_api import expect
    app, _, _, _, tomorrow = routes
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 360, 'height': 800})
        page.set_default_timeout(5000)
        page.goto(f'http://127.0.0.1:{port}/?edit=route&origins=Liverpool&start_date={tomorrow}&days=1&max_stops=0&min_transfer_minutes=120')
        page.locator('#find-routes').click()
        expect(page.locator('#outbound-visible')).to_have_text('2')
        page.locator('#more-filters').click()
        page.locator('#filter-window').select_option('open')
        expect(page.locator('#outbound-visible')).to_have_text('1')
        expect(page.locator('#outbound-results article:visible')).to_contain_text('Budapest')
        page.locator('#reset-filters').click()
        expect(page.locator('#outbound-visible')).to_have_text('2')
        expect(page.locator('#outbound-results')).to_contain_text('Recheck needed')
        page.close()


@pytest.mark.parametrize('path', ['/scan', '/multi-scan'])
def test_limited_return_list_reserves_room_for_a_flight_after_arrival(routes, monkeypatch, path):
    _, client, form, _, tomorrow = routes
    monkeypatch.setenv('AYCF_MAX_RESULTS', '1')
    response = client.post(path, data=dict(form, start_date=tomorrow, return_trip='on',
                                          return_start_date=tomorrow))
    assert 'W0900' in response.text
    assert 'W1800' in response.text and 'W0700' not in response.text
