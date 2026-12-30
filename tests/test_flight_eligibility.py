"""Controlled clock, SQLite observations and stubbed phone notifications."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

from flask import Flask
from werkzeug.datastructures import MultiDict
import pytest

from cache_db import ScanCacheDB
import flight_eligibility
from flight_board import flight_board
from itinerary_search import cached_scan_itineraries
from scanner import Flight
from search_cache import SearchCache
from search_support import decorate_itineraries
import watch_service as watches

NOW = datetime(2026, 12, 30, 14, tzinfo=timezone.utc)
GRAPH = SimpleNamespace(edges_for_day=lambda day: set())


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setattr(flight_eligibility, 'now_utc', lambda: NOW)
    db = ScanCacheDB()
    db.upsert_pdf_run('current', NOW.isoformat(), str(NOW.date()), '2027-01-02', 3)
    return db


def flight(hour, code='W123', origin='Liverpool', destination='Budapest', *, minute=0):
    dep = datetime(2026, 12, 30) + timedelta(hours=hour, minutes=minute)
    arr = dep + timedelta(hours=3)
    return Flight(origin, destination, code, dep, arr, dep.strftime('%H:%M'), arr.strftime('%H:%M'))


def save(db, *flights, age=1, complete=True, pair=('Liverpool', 'Budapest'), pairs=None):
    day = flights[0].departure.date() if flights else NOW.date()
    db.replace_route_check('current', *pair, day, list(flights), complete=complete,
                           checked_pairs=pairs, observed_at=(NOW - timedelta(hours=age)).isoformat())


def search(db, destination='Budapest', day=NOW.date(), **kwargs):
    return cached_scan_itineraries(GRAPH, db, 'Liverpool', destination, day, days=1,
                                   pdf_run_id='current', **kwargs)[0]


def test_flights_plan_and_search_agree_before_limits(db):
    save(db, flight(8, 'W100'), flight(16, 'W200'), flight(20, 'W300'))
    app = Flask(__name__)
    with app.test_request_context('/'):
        board = flight_board(db, dict(usable=True, scope={}, run_id='current'), NOW.date(), MultiDict())
    assert board['total'] == 1
    assert board['flights'][0]['flight_code'] == 'W300'
    rows = search(db, limit=1, max_paths_per_day=1)
    assert len(rows) == 1
    leg = rows[0]['legs'][0]
    assert leg['flight_code'] == 'W300' and leg['status'] == 'Available when checked'
    assert leg['checked_utc'] == (NOW - timedelta(hours=1)).isoformat()
    assert leg['departure_iso'] == '2026-12-30T20:00:00+00:00'
    assert leg['arrival_iso'] == '2026-12-30T23:00:00+01:00'
    assert decorate_itineraries(rows)[0]['total_minutes'] == 120
    assert len(db.get_flights('Liverpool', 'Budapest', NOW.date(), 'current')) == 3


def test_real_clocks_apply_on_each_connection_and_departure_cutoff(db):
    save(db, flight(16, 'Closed'), flight(18, 'Early'), flight(20, 'Late'))
    save(db, flight(25, 'W789', 'Budapest', 'Tirana'), pair=('Budapest', 'Tirana'))
    rows = search(db, 'Tirana', earliest_departure=NOW + timedelta(hours=6), limit=1)
    assert [leg['flight_code'] for leg in rows[0]['legs']] == ['Late', 'W789']
    assert rows[0]['connection_minutes_list'] == [120]
    save(db, flight(16, 'Closed'))
    assert search(db, 'Tirana') == []
    assert search(db, 'Budapest') == []


def test_per_flight_time_survives_partial_refresh_and_coverage_reuse(db):
    save(db, flight(20, 'Older'), age=49)
    assert search(db)[0]['legs'][0]['status'] == 'Recheck needed'
    save(db, flight(19, 'Newer'), complete=False)
    cache = SearchCache(db, 'current')
    rows = search(cache)
    assert [row['legs'][0]['freshness'] for row in rows] == ['recent', 'stale']
    assert {row['legs'][0]['status'] for row in rows} == {'Awaiting refresh'}
    assert list(cache.consulted.values()) == [None]
    cache.consulted.clear()
    assert search(cache) == rows
    assert list(cache.consulted.values()) == [None]


@pytest.mark.parametrize('hour,minute,age,eligible', [
    (9, 0, 1, False), (16, 59, 1, False), (17, 0, 1, True),
    (86, 0, 1, True), (86, 1, 1, False), (32, 0, 49, False),
    (32, 0, -1, False), (32, 0, 24, True), (32, 0, 24.01, False)])
def test_watches_require_current_complete_physical_flight(db, monkeypatch, hour, minute, age, eligible):
    f = flight(hour, minute=minute)
    save(db, f, age=age)
    db.mark_pdf_scanned('current')
    watches.add_watch('LPL', 'BUD', any_date=True)
    stored = watches.list_watches()[0]
    assert (stored['origin'], stored['destination']) == ('Liverpool', 'Budapest')
    dates = watches.available_dates_for_watch(db, dict(stored, origin='lpl', destination='BUD'))
    assert dates == ({f.departure.date()} if eligible else set())
    notify = Mock(return_value=(True, 'test'))
    monkeypatch.setattr(watches, 'send_route_dates_notification', notify)
    assert watches.check_watches(db)['notifications'] == int(eligible)
    assert watches.check_watches(db)['notifications'] == 0
    assert notify.call_count == int(eligible)
    assert len(watches.recent_matches()) == int(eligible)


def test_closed_alert_disappears_on_read_and_previous_evidence_stays_separate(db, monkeypatch):
    save(db, flight(17))
    db.mark_pdf_scanned('current')
    watches.add_watch('Liverpool', 'Budapest', any_date=True)
    assert watches.check_watches(db, notify=False)['new_matches'] == 1
    assert len(watches.recent_matches()) == 1
    monkeypatch.setattr(flight_eligibility, 'now_utc', lambda: NOW + timedelta(seconds=1))
    assert watches.recent_matches() == []
    assert watches.list_watches()[0]['previous_matches'] == 1
    notify = Mock()
    monkeypatch.setattr(watches, 'send_route_dates_notification', notify)
    assert watches.check_watches(db)['notifications'] == 0
    notify.assert_not_called()


def test_incomplete_unknown_and_count_only_do_not_alert(db, monkeypatch):
    notify = Mock(return_value=(True, 'test'))
    monkeypatch.setattr(watches, 'send_route_dates_notification', notify)
    watches.add_watch('Liverpool', 'Budapest', any_date=True)
    save(db, flight(20), complete=False)
    db.mark_pdf_scanned('current')
    assert watches.check_watches(db)['uncovered'] == 1
    save(db, flight(20))
    with db.connect() as conn:
        conn.execute("UPDATE route_flights SET departure_text='unknown'")
    assert search(db)[0]['legs'][0]['status'] == 'Verify times'
    assert watches.check_watches(db)['notifications'] == 0
    with db.connect() as conn:
        conn.execute("DELETE FROM route_flights")
    assert watches.check_watches(db)['notifications'] == 0
    cache = SearchCache(db, 'current')
    assert search(cache) == []
    assert list(cache.consulted.values()) == [None]
    notify.assert_not_called()
    save(db, flight(20))
    assert watches.check_watches(db)['notifications'] == 1
    assert watches.check_watches(db)['notifications'] == 0
    notify.assert_called_once()


def test_distinct_london_and_warsaw_airports_and_no_typo_writes(db):
    pair = ('London', 'Warsaw')
    save(db, flight(19, origin='LTN', destination='WMI'), pair=pair,
         pairs=[('LTN', 'WMI'), ('LTN', 'WAW'), ('LGW', 'WMI')])
    db.mark_pdf_scanned('current')
    for a, b, match in [('LTN', 'WMI', True), ('LGW', 'WMI', False),
                        ('LTN', 'WAW', False), ('London', 'Warsaw', True)]:
        dates = watches.available_dates_for_watch(db, {'origin': a, 'destination': b, 'any_date': True})
        assert bool(dates) is match
    with pytest.raises(ValueError, match='Did you mean Budapest'):
        watches.add_watch('LPL', 'Budapset', any_date=True)
    with pytest.raises(ValueError, match='different'):
        watches.add_watch('LPL', 'Liverpool', any_date=True)
    assert watches.list_watches() == []
    watches.add_watch('LTN', 'WMI', any_date=True)
    with pytest.raises(ValueError, match='already exists'):
        watches.add_watch('London Luton', 'Warsaw Modlin', any_date=True)


def test_watch_mobile_form_and_error_recovery(db, tmp_path, monkeypatch):
    import threading
    from app import create_app
    from watch_blueprint import create_watch_blueprint
    from werkzeug.serving import make_server
    playwright = pytest.importorskip('playwright.sync_api')
    monkeypatch.setenv('AYCF_CACHE_DIR', str(tmp_path))
    monkeypatch.setenv('AYCF_NOTIFICATIONS', 'false')
    app = create_app(local_catalogue=True)
    app.register_blueprint(create_watch_blueprint(db))
    server = make_server('127.0.0.1', 0, app)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch()
            page = browser.new_page(viewport={'width': 390, 'height': 844})
            url = f'http://127.0.0.1:{server.server_port}/watches'
            page.goto(url)
            page.locator('#origin').wait_for()
            assert page.locator('#origin').bounding_box()['y'] < 600
            assert not page.locator('#alert-setup').evaluate('x => x.open')
            page.locator('#origin').fill('LPL')
            page.locator('#destination').fill('Liverpool')
            tomorrow = (datetime.now().date() + timedelta(days=1)).isoformat()
            page.locator('#date_from').fill(tomorrow)
            submit = page.locator('#watch-form button')
            submit.click()
            playwright.expect(page.locator('#watch-error')).to_contain_text('different')
            playwright.expect(page.locator('#destination')).to_be_focused()
            assert page.locator('#date_from').input_value() == tomorrow
            assert page.locator('#origin').input_value() == 'LPL'
            assert watches.list_watches() == []
            page.locator('#destination').fill('BUD')
            submit.click()
            pause = page.get_by_role('button', name='Pause Liverpool')
            playwright.expect(pause).to_be_visible()
            assert pause.bounding_box()['y'] < page.locator('.bottom-nav').bounding_box()['y']
            assert not page.locator('#create-watch').evaluate('x => x.open')
            page.goto(url + '?origin=London+Luton&destination=Warsaw+Modlin&date_from=' + tomorrow + '#create-watch')
            assert page.locator('#origin').input_value() == 'London Luton'
            page.evaluate("document.documentElement.style.fontSize='200%'")
            for width in (320, 360, 390):
                page.set_viewport_size({'width': width, 'height': 844})
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def test_unknown_warsaw_airport_is_never_assumed_to_be_chopin(db):
    save(db, flight(20, destination='Warsaw'), pair=('Liverpool', 'Warsaw'))
    assert search(db, 'Warsaw', requested_destinations=['Warsaw'])
    assert search(db, 'Warsaw', requested_destinations=['WAW']) == []
    db.mark_pdf_scanned('current')
    with pytest.raises(watches.WatchRouteNotCovered):
        watches.available_dates_for_watch(db, dict(origin='Liverpool', destination='WAW', any_date=True))


def test_open_filter_applies_before_counts_pagination_and_preserves_raw_data(db):
    save(db, *[flight(20, f'Old{i}') for i in range(30)], age=49)
    save(db, flight(32, 'Eligible'))
    save(db, flight(57, 'Pending'), complete=False)
    save(db, flight(87, 'Early'))
    with Flask(__name__).test_request_context('/'):
        ctx = dict(usable=True, scope={}, run_id='current')
        all_rows = flight_board(db, ctx, NOW.date(), MultiDict())
        only = flight_board(db, ctx, NOW.date(), MultiDict({'open':'1'}))
    assert all_rows['total'] == 33 and all_rows['page_count'] == 2
    assert all_rows['recent_count'] == only['total'] == only['page_count'] == 1
    assert [row['flight_code'] for row in only['flights']] == ['Eligible']
    assert [entry[-1] for entry in only['day_options']] == [0, 1, 0, 0]
    assert len(db.get_flights('Liverpool', 'Budapest', NOW.date(), 'current')) == 30


def test_overlapping_watches_share_an_alert_and_retry_without_losing_coverage(db, monkeypatch):
    from datetime import date
    from recommendation_preferences import load_active_watch_routes

    class TravelDate(date):
        @classmethod
        def today(cls):
            return NOW.date()

    monkeypatch.setattr(watches, 'date', TravelDate)
    save(db, flight(32, 'Tomorrow'))
    db.mark_pdf_scanned('current')
    one_day = watches.add_watch('Liverpool', 'Budapest', '2026-12-31')
    watches.add_watch('LPL', 'BUD', any_date=True)
    notify = Mock(side_effect=[(False, 'No permission'), (True, 'Accepted'), (True, 'Restored')])
    monkeypatch.setattr(watches, 'send_route_dates_notification', notify)
    monkeypatch.setattr(watches, 'send_termux_notification', notify)
    first = watches.check_watches(db)
    assert first['new_matches'] == 2 and first['notifications'] == 0 and first['notification_failures'] == 1
    assert all(item['notification_error'] == 'No permission' for item in watches.recent_matches())
    assert watches.check_watches(db)['notifications'] == 1
    assert len(watches.recent_matches()) == 2
    assert all(item['notified_at'] and not item['notification_error'] for item in watches.recent_matches())
    watches.add_watch('Liverpool', 'BUD', '2026-12-31', '2027-01-01')
    assert watches.check_watches(db)['notifications'] == 0
    assert notify.call_count == 2
    with db.connect() as conn:
        conn.execute("DELETE FROM route_flights")
        conn.execute("UPDATE route_checks SET flight_count=0")
    assert watches.check_watches(db)['notifications'] == 0
    save(db, flight(32, 'Restored'))
    assert watches.check_watches(db)['notifications'] == 1
    assert notify.call_count == 3
    with watches._connect(watches.watch_db_path()) as conn:
        conn.execute("UPDATE flight_watches SET date_to='2026-12-28',date_from='2026-12-28',"
                     "destination='Tirana' WHERE id=?", (one_day,))
    assert watches.list_watches()[-1]['ended']
    assert ('Liverpool', 'Tirana') not in load_active_watch_routes()
    assert watches.check_watches(db)['checked'] == 2


def test_open_filter_to_exact_airport_watch_and_back(tmp_path, monkeypatch):
    from datetime import date, time
    from app import create_app
    from tests.test_planner_home import _serve_home
    from watch_blueprint import create_watch_blueprint
    playwright = pytest.importorskip('playwright.sync_api')
    monkeypatch.setenv('AYCF_CACHE_DIR', str(tmp_path))
    monkeypatch.setenv('AYCF_NOTIFICATIONS', 'false')
    today = date.today()
    day = today + timedelta(days=1)
    direct = tmp_path / 'direct-data'
    direct.mkdir()
    (direct / 'routes.csv').write_text('departure_from,departure_to,data_generated\n'
                                      f'Liverpool,Warsaw,{today}T07:00:00\n')
    db = ScanCacheDB()
    app = create_app(local_catalogue=True)
    app.register_blueprint(create_watch_blueprint(db))
    client = app.test_client()

    def inventory():
        client.get('/')
        with db.connect() as conn:
            run = conn.execute('SELECT run_id FROM pdf_runs ORDER BY rowid DESC LIMIT 1').fetchone()[0]
        start = datetime.combine(day, time(13))
        flights = [Flight('Liverpool', arrival, code, start, start + timedelta(hours=3), '', '')
                   for arrival, code in [('Warsaw Modlin', 'W701'), ('Warsaw Chopin', 'W802')]]
        db.replace_route_check(run, 'Liverpool', 'Warsaw', day, flights,
                               checked_pairs=[('LPL', 'WMI'), ('LPL', 'WAW')])
        db.mark_pdf_scanned(run)

    inventory()
    with _serve_home(app) as port, playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        page = browser.new_page(viewport={'width': 320, 'height': 640})
        page.set_default_timeout(4000)
        base = f'http://127.0.0.1:{port}'
        expect = playwright.expect
        outside = today + timedelta(days=8)
        page.goto(f'{base}/flights?origin=LPL&destination=WMI&date={outside}')
        expect(page.get_by_text('Outside this scan')).to_be_visible()
        expect(page.get_by_role('link', name='Watch route')).to_have_attribute(
            'href', f'/watches?origin=LPL&destination=WMI&date_from={outside}#create-watch')
        page.get_by_role('link', name='See all dates').click()
        expect(page.locator('.flight-card')).to_have_count(1)
        page.locator('.board-recent').click()
        page.locator('.board-days a').filter(has_text='Tomorrow').click()
        expect(page.locator('.board-recent')).to_have_attribute('aria-current', 'true')
        page.get_by_role('link', name='Watch route').click()
        expect(page.locator('#origin')).to_have_value('LPL')
        expect(page.locator('#destination')).to_have_value('WMI')
        expect(page.locator('#date_from')).to_have_value(str(day))
        assert watches.list_watches() == []
        page.locator('#watch-form button').click()
        expect(page.locator('.watch-list article')).to_be_in_viewport()
        inventory()  # Simulate the completed scan after the scope changed.
        assert watches.check_watches(db, notify=False)['new_matches'] == 1
        page.reload()
        expect(page.get_by_role('link', name='View flights')).to_be_visible()
        page.get_by_role('link', name='View flights').click()
        expect(page.locator('.flight-card')).to_have_count(1)
        expect(page.locator('.flight-card')).to_contain_text('W701')
        assert 'open=1' in page.url and 'date=' + str(day) in page.url
        page.evaluate("document.documentElement.style.fontSize='200%'")
        for width in (320, 360, 390):
            page.set_viewport_size(dict(width=width, height=800))
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        page.get_by_role('link', name='Watch route').click()
        page.locator('#watch-form button').click()
        page.get_by_role('link', name='Open existing watch').click()
        expect(page.locator('.watch-list article')).to_be_in_viewport()
        assert len(watches.list_watches()) == 1
        browser.close()
