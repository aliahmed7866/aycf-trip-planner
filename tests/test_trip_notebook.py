"""Saved plans survive scan changes; exports retain exact instants without live APIs."""
from copy import deepcopy
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import threading

import pytest
from flask import Flask, render_template, request
from werkzeug.serving import make_server

from navigation import navigation_context
from notebook_blueprint import create_notebook_blueprint
from trip_notebook import calendar_text, list_trips, normalize_snapshot, remove_trip, save_trip, snapshot_for_result

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def before_saved_flights(monkeypatch):
    # The fixtures use the UK clock change on a fixed March weekend.
    monkeypatch.setattr('flight_eligibility.now_utc', lambda: datetime(2027, 3, 27, 12, tzinfo=timezone.utc))


def route(code='W1234', origin='London Luton', destination='Budapest'):
    return dict(legs=[dict(origin=origin, destination=destination, flight_code=code,
        departure='2027-03-28T08:00:00', arrival='2027-03-28T11:30:00')],
        origin=origin, destination=destination, is_direct=True, risky_connection=False, hubs=[],
        stop_count=0, total_minutes=210, connections=[], departure_time='08:00', arrival_time='11:30')


def sample(code='W1234'):
    return snapshot_for_result(route(code))


def test_local_persistence_duplicate_refresh_and_targeted_removal(monkeypatch):
    first, exists = save_trip(sample())
    assert not exists
    before = list_trips()[0]
    updated = sample()
    updated['legs'][0]['checked_utc'] = '2026-11-28T12:00:00Z'
    assert save_trip(updated) == (first, True)
    after = list_trips()[0]
    assert after['created_at'] == before['created_at']
    assert after['legs'][0]['checked_utc'] == '2026-11-28T12:00:00+00:00'
    second, _ = save_trip(sample('W5678'))
    # The scan cache and app recreation do not own or remove saved plans.
    monkeypatch.setenv('AYCF_DB_PATH', '/unrelated/scan.sqlite3')
    assert len(list_trips()) == 2
    assert remove_trip(first) and not remove_trip(first)
    assert [trip['id'] for trip in list_trips()] == [second]
    assert (Path(os.environ['AYCF_STATE_DIR']) / 'saved-trips.sqlite3').stat().st_mode & 0o777 == 0o600


def test_shortlist_capacity_never_silently_evicts(monkeypatch):
    import trip_notebook
    monkeypatch.setattr(trip_notebook, 'MAX_TRIPS', 2)
    save_trip(sample('W1')); save_trip(sample('W2'))
    with pytest.raises(ValueError, match='Remove one'):
        save_trip(sample('W3'))
    assert save_trip(sample('W1'))[1]
    assert len(list_trips()) == 2


@pytest.mark.parametrize('patch', [
    {'legs': []}, {'kind': 'other'}, {'outbound_count': True}, {'stay_hours': float('nan')},
    {'travel_hours': 10 ** 500}, {'kind': 'roundtrip'},
])
def test_invalid_snapshot_rejected(patch):
    value = sample(); value.update(patch)
    with pytest.raises(ValueError):
        save_trip(value)
    assert list_trips() == []


@pytest.mark.parametrize('dep,arr', [
    ('2027-03-28T08:00:00', '2027-03-28T11:30:00+02:00'),
    ('2027-03-28T08:00:00+01:00', None),
    ('2027-03-28T08:00:00+01:00', '2027-03-28T08:30:00+02:00'),
    ('0001-01-01T00:00:00+14:00', '0001-01-01T02:00:00+14:00'),
])
def test_uncertain_or_impossible_exact_times_rejected(dep, arr):
    value = sample(); value['legs'][0].update(departure_iso=dep, arrival_iso=arr)
    with pytest.raises(ValueError):
        save_trip(value)


def test_utc_export_across_clock_change_and_escaped_utf8():
    value = sample()
    leg = value['legs'][0]
    assert leg['departure_iso'] == '2027-03-28T08:00:00+01:00'
    assert leg['arrival_iso'] == '2027-03-28T11:30:00+02:00'
    assert value['travel_hours'] == 2.5
    leg['origin'] = 'Á' * 80 + ',;\\\nInjected'
    save_trip(value)
    text = calendar_text(list_trips()[0])
    assert 'DTSTART:20270328T070000Z\r\n' in text
    assert 'DTEND:20270328T093000Z\r\n' in text
    assert 'STATUS:TENTATIVE' in text and 'TRANSP:TRANSPARENT' in text
    assert len(text.split('BEGIN:VEVENT')) == 2
    assert all(len(line.encode()) <= 75 for line in text.split('\r\n'))
    assert '\\,\\;\\\\ Injected' in text.replace('\r\n ', '')
    assert text.endswith('END:VCALENDAR\r\n')


def test_legacy_grouped_airport_and_dst_ambiguity_do_not_guess_calendar():
    for value in [route(origin='London'), route(origin='Unknown place')]:
        snapshot = snapshot_for_result(value)
        assert snapshot and snapshot['legs'][0]['departure_iso'] is None
        save_trip(snapshot)
    ambiguous = route()
    ambiguous['legs'][0].update(departure='2027-10-31T01:30:00', arrival='2027-10-31T05:00:00')
    assert snapshot_for_result(ambiguous)['legs'][0]['departure_iso'] is None
    for trip in list_trips():
        assert not trip['calendar_ready']
        with pytest.raises(ValueError, match='Exact timezones'):
            calendar_text(trip)


def test_round_trip_exports_each_leg_and_rejects_overlap():
    outward = sample()['legs'][0]
    home = dict(outward, origin='Budapest', destination='Liverpool', flight_code='W9',
                departure_iso='2027-03-30T16:00:00+02:00', arrival_iso='2027-03-30T17:30:00+01:00')
    value = snapshot_for_result(dict(outbound=[outward], return_legs=[home], stay_hours=52.5,
                                     daytime_hours=20, travel_hours=5), 'roundtrip')
    assert value['title'] == 'Budapest return trip' and value['outbound_count'] == 1
    save_trip(value)
    assert calendar_text(list_trips()[0]).count('BEGIN:VEVENT') == 2
    broken = deepcopy(value); broken['legs'].reverse()
    with pytest.raises(ValueError, match='travel order'):
        normalize_snapshot(broken)


def test_compare_one_way_and_return_includes_deadline_and_pass_fee(notebook_app):
    outbound = sample('W1')
    outward = outbound['legs'][0]
    home = dict(outward, origin='Budapest', destination='London Luton', flight_code='W2',
                departure_iso='2027-03-30T16:00:00+02:00', arrival_iso='2027-03-30T17:30:00+01:00')
    complete = snapshot_for_result(dict(outbound=[outward], return_legs=[home], stay_hours=52.5,
                                        daytime_hours=20, travel_hours=5), 'roundtrip')
    first, _ = save_trip(outbound)
    second, _ = save_trip(complete)
    response = notebook_app.test_client().get(f'/saved-trips?compare={first}&compare={second}')
    table = response.text.split('<tbody role="rowgroup">')[1].split('</tbody>')[0]
    assert 'Return departure' in table and 'No return included' in table
    assert 'Tue 30 Mar 2027 16:00' in table and 'Tue 30 Mar 2027 17:30' in table
    assert '€9.99 AYCF' in table and '€19.98 AYCF' in table
    assert 'W1 · W2' in response.text


@pytest.fixture
def notebook_app():
    app = Flask(__name__, template_folder=str(ROOT / 'templates'), static_folder=str(ROOT / 'static'))
    app.secret_key = 'test-only'
    app.config['TESTING'] = True
    app.context_processor(navigation_context)
    app.jinja_env.globals.update(csrf_token=lambda: 'valid', airport_code=lambda _: '')
    app.register_blueprint(create_notebook_blueprint(lambda: request.form.get('csrf_token') == 'valid'))

    @app.get('/')
    def index():
        return render_template('results.html', outbound=[route('W' + str(i)) for i in range(4)],
            returns=[], origin='London Luton', destination='Budapest', start_date='2027-03-28', days=4,
            max_stops=2, min_transfer_minutes=120, cache_stats={})
    return app


def test_endpoints_csrf_downloads_compare_and_no_js(notebook_app):
    client = notebook_app.test_client()
    assert client.get('/saved-trips').status_code == 200
    assert client.post('/saved-trips', data={'snapshot': json.dumps(sample())}).status_code == 400
    assert client.post('/saved-trips', data={'csrf_token': 'valid', 'snapshot':'x' * 70000}).status_code == 413
    bad = client.post('/saved-trips', data={'csrf_token':'valid', 'snapshot':'null'}, headers={'Accept':'application/json'})
    assert bad.status_code == 400 and bad.json['error']
    response = client.post('/saved-trips', data={'csrf_token':'valid', 'snapshot':json.dumps(sample())})
    assert response.status_code == 302
    identity = list_trips()[0]['id']
    for kind, content in [('ics', b'BEGIN:VCALENDAR'), ('txt', b'Saved plan, not a booking')]:
        response = client.get(f'/saved-trips/{identity}/download.{kind}')
        assert response.status_code == 200 and content in response.data
        assert response.headers['Cache-Control'] == 'no-store'
        assert 'attachment;' in response.headers['Content-Disposition']
    assert client.get('/saved-trips/missing/download.txt').status_code == 404
    ids = [save_trip(sample(f'W{i}'))[0] for i in range(4)]
    response = client.get('/saved-trips?' + '&'.join('compare=' + key for key in ids + ['missing']))
    assert response.status_code == 200 and b'Compare your options' in response.data
    assert client.post(f'/saved-trips/{identity}/remove').status_code == 400
    assert client.post(f'/saved-trips/{identity}/remove', data={'csrf_token':'valid'}).status_code == 302
    assert identity not in [trip['id'] for trip in list_trips()]


def test_storage_failure_reports_error_without_breaking_results(notebook_app, monkeypatch):
    import notebook_blueprint
    def unavailable(*args):
        raise OSError('disk full')
    monkeypatch.setattr(notebook_blueprint, 'list_trips', unavailable)
    client = notebook_app.test_client()
    assert client.get('/').status_code == 200
    response = client.get('/saved-trips')
    assert response.status_code == 503 and b'could not be opened' in response.data
    monkeypatch.setattr(notebook_blueprint, 'save_trip', unavailable)
    response = client.post('/saved-trips', data={'csrf_token':'valid', 'snapshot':json.dumps(sample())}, headers={'Accept':'application/json'})
    assert response.status_code == 503


def test_real_app_protects_shortlist_and_downloads(monkeypatch):
    monkeypatch.setenv('AYCF_APP_PASSWORD', 'test-password')
    from app import create_app
    app = create_app(local_catalogue=True)
    client = app.test_client()
    for path in ['/saved-trips', '/saved-trips/anything/download.txt']:
        response = client.get(path, environ_base={'REMOTE_ADDR': '192.0.2.10'})
        assert response.status_code in (302, 401)
    assert client.post('/saved-trips', environ_base={'REMOTE_ADDR':'192.0.2.10'}).status_code == 401


@pytest.mark.parametrize('width', [320, 390, 1280])
def test_browser_save_compare_download_and_remove(notebook_app, width, tmp_path):
    playwright = pytest.importorskip('playwright.sync_api')
    server = make_server('127.0.0.1', 0, notebook_app)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch()
            page = browser.new_page(viewport={'width':width, 'height':844})
            errors = []; page.on('pageerror', lambda error: errors.append(str(error)))
            page.goto(f'http://127.0.0.1:{server.server_port}/')
            for button in page.locator('[data-save-trip] button').all():
                button.click()
                playwright.expect(button).to_have_text('Saved ✓')
            page.locator('[data-save-trip] button').first.click()
            playwright.expect(page.locator('[data-save-status]').first).to_have_text('Saved trip updated.')
            page.get_by_role('link', name='View saved trips').first.click()
            assert page.locator('.saved-trip-card').count() == 4
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            choices = page.locator('input[name=compare]')
            for choice in choices.all()[:3]: choice.check()
            playwright.expect(choices.nth(3)).to_be_disabled()
            nearby = page.get_by_role('button', name='Compare 3 trips')
            playwright.expect(nearby).to_be_visible()
            assert nearby.evaluate('el => el.closest("article").querySelector("input[name=compare]").checked')
            page.get_by_role('button', name='Compare selected').click()
            playwright.expect(page.get_by_role('heading', name='Compare your options')).to_be_visible()
            assert page.locator('.compare-trips thead th').count() == 4
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            table = page.locator('.compare-trips')
            headings = table.get_by_role('columnheader').all_inner_texts()
            assert len(headings) == len(set(headings)) == 4
            assert all('W' in heading for heading in headings[1:])
            assert '€9.99 AYCF' in table.inner_text()
            for scale in ('200%', '100%'):
                page.evaluate('scale => document.documentElement.style.fontSize = scale', scale)
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
                assert table.evaluate('e => e.parentElement.scrollWidth <= e.parentElement.clientWidth')
                assert table.locator('td').evaluate_all(
                    'cells => cells.every(c => c.scrollWidth <= c.clientWidth + 1)')
            # On mobile, two same-route options must also fit side by side.
            two = '?compare=' + '&compare='.join(choices.evaluate_all(
                'items => items.filter(c => c.checked).slice(0, 2).map(c => c.value)'))
            page.goto(f'http://127.0.0.1:{server.server_port}/saved-trips' + two + '#comparison')
            assert table.get_by_role('columnheader').count() == 3
            assert table.evaluate('e => e.parentElement.scrollWidth <= e.parentElement.clientWidth')
            assert table.locator('tbody tr').first.locator('td').evaluate_all(
                'cells => cells[0].getBoundingClientRect().top === cells[1].getBoundingClientRect().top')
            table.locator('a').first.click()
            assert '#trip-' in page.url
            with page.expect_download() as download:
                page.get_by_role('link', name='Add to calendar').first.click()
            path = tmp_path / 'trip.ics'; download.value.save_as(path)
            assert 'DTSTART:20270328T070000Z' in path.read_text()
            folder = os.environ.get('BROWSER_ARTIFACT_DIR')
            if folder:
                Path(folder).mkdir(parents=True, exist_ok=True)
                page.evaluate('window.scrollTo(0,0)')
                page.screenshot(path=str(Path(folder) / f'saved-trips-{width}.png'), full_page=True)
            page.locator('.remove-saved-trip summary').first.click()
            page.get_by_role('button', name='Remove this saved trip').first.click()
            assert page.locator('.saved-trip-card').count() == 3
            assert not errors
            browser.close()
    finally:
        server.shutdown(); thread.join(timeout=5)


def test_previously_saved_evidence_rolls_forward_without_rewriting_the_trip(monkeypatch):
    value = sample()
    value['legs'][0].update(checked_utc='2027-03-24T01:00:00Z', check_complete=True)
    monkeypatch.setattr('flight_eligibility.now_utc', lambda: datetime(2027, 3, 25, 3, tzinfo=timezone.utc))
    identity, _ = save_trip(value)
    before = list_trips()[0]
    assert 'Opens later' in before['status'] and 'Recheck needed' in before['status']
    monkeypatch.setattr('flight_eligibility.now_utc', lambda: datetime(2027, 3, 28, 8, tzinfo=timezone.utc))
    after = list_trips()[0]
    assert after['id'] == identity and 'Departed' in after['status']
    assert before['updated_at'] == after['updated_at']
