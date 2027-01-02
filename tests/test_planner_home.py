"""Planner home behavior: real browser forms, responsive navigation and setup states."""
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
import os
from pathlib import Path
import threading

import pytest
from flask import Flask, jsonify, render_template, request
from werkzeug.serving import make_server

from navigation import navigation_context

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def home_app():
    app = Flask(__name__, template_folder=str(ROOT / 'templates'), static_folder=str(ROOT / 'static'))
    app.secret_key = 'test-only'
    app.context_processor(navigation_context)
    app.jinja_env.globals.update(csrf_token=lambda: 'test-token', multi_search_enabled=True)

    @app.get('/')
    def index():
        state = request.args.get('state', 'ready')
        usable = state not in {'empty', 'setup'}
        origins = ['Birmingham', 'Bristol', 'Edinburgh', 'Liverpool', 'London Gatwick', 'London Luton', 'Manchester']
        return render_template('index.html', scope_ctx={
            'scope': {'origins': origins}, 'pairs': [(city, dest) for city in origins for dest in ['Athens', 'Budapest', 'Rome']],
            'checks': 84, 'usable': usable, 'partial': state == 'partial', 'ready': state == 'ready',
        }, connected=state not in {'setup', 'disconnected'}, cache_stats={'cached_flights': 128},
            default_start=app.config.get('TEST_DEFAULT_START', '2026-11-28'), default_return='2026-11-30')

    app.add_url_rule('/multi-scan', 'multi_search.scan', lambda: jsonify(request.form.to_dict(flat=False)), methods=['POST'])
    app.add_url_rule('/run-scan', 'run_morning_now', lambda: jsonify(request.form.to_dict()), methods=['POST'])
    for path, endpoint in [('/short-trips', 'short_trips.page'), ('/feeder-trips', 'feeders.page'),
                           ('/flights', 'all_flights'), ('/watches', 'watches.watchlist'),
                           ('/settings', 'scan_settings.page'), ('/system', 'system_health.page'),
                           ('/stability', 'stability.page')]:
        app.add_url_rule(path, endpoint, lambda: render_template('base.html'))
    app.add_url_rule('/service-worker.js', 'service_worker', lambda: app.send_static_file('service-worker.js'))
    app.add_url_rule('/health', 'health', lambda: jsonify(ok=True, service='aycf'))
    return app


@contextmanager
def _serve_home(home_app, port=0):
    # A browser can hold a speculative connection open while submitting the form.
    server = make_server('127.0.0.1', port, home_app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .05}, daemon=True)
    thread.start()
    try:
        yield server.server_port
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


@pytest.fixture
def home_server(home_app):
    with _serve_home(home_app) as port:
        yield f'http://127.0.0.1:{port}'


@pytest.fixture
def browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        yield browser
        browser.close()


def test_departure_choices_follow_scan_evidence_and_exclusions():
    from types import SimpleNamespace
    from cache_db import ScanCacheDB
    from scanner import Flight
    from search_support import scanned_departures, city_lookup

    db = ScanCacheDB()
    day = date.today()
    dep = datetime.combine(day, time(12))
    db.replace_route_check('old', 'Krakow', 'London', day, [])
    db.replace_route_check('current', 'Kutaisi', 'London', day - timedelta(days=1), [])
    db.replace_route_check('current', 'Liverpool', 'Budapest', day, [])
    db.replace_route_check('current', 'Rome', 'London', day, [],
                           checked_pairs=[('FCO', 'LTN'), ('CIA', 'LTN')])
    db.replace_route_check('current', 'Baku', 'Budapest', day, [], complete=False)
    db.replace_route_check('current', 'Alexandria', 'Budapest', day, [
        Flight('Alexandria (Borg El Arab)', 'Budapest', 'W100', dep, dep + timedelta(hours=2), '', '')
    ], complete=False)
    scope = {'origins': ['Liverpool'], 'excluded_airports': ['Rome Ciampino']}
    choices = scanned_departures(db, 'current', scope, day)
    assert list(choices) == ['Liverpool', 'Alexandria (Borg El Arab)', 'Rome Fiumicino']
    lookup = city_lookup(SimpleNamespace(cities=lambda: ['Alexandria', 'Rome', 'Liverpool']), choices)
    assert lookup['alexandria borg el arab'] == lookup['hbe'] == 'Alexandria'
    assert lookup['rome fiumicino'] == 'Rome'


def test_search_from_scanned_reverse_airport_with_exact_return(tmp_path, monkeypatch, browser):
    from app import create_app
    from cache_db import ScanCacheDB
    from playwright.sync_api import expect
    from scanner import Flight
    from termux.multi_search import bp

    # Only the UK departure direction appears in the source catalogue.
    monkeypatch.setenv('AYCF_CACHE_DIR', str(tmp_path))
    direct = tmp_path / 'direct-data'
    direct.mkdir()
    day = date.today()
    (direct / 'routes.csv').write_text(
        'departure_from,departure_to,data_generated\n'
        f'Liverpool,Warsaw,{day}T07:00:00\nLiverpool,Tirana,{day}T07:00:00\n')
    app = create_app(local_catalogue=True)
    app.register_blueprint(bp)
    app.jinja_env.globals['multi_search_enabled'] = True
    client = app.test_client()
    assert client.get('/').status_code == 200
    db = ScanCacheDB()
    run_id = db.latest_pdf_run()['run_id']
    for offset, route in [(1, ('Warsaw', 'Liverpool')), (2, ('Liverpool', 'Warsaw'))]:
        travel_day = day + timedelta(days=offset)
        dep = datetime.combine(travel_day, time(12))
        flights = []
        for airport, code in [('Warsaw Modlin', 'W700'), ('Warsaw Chopin', 'W800')]:
            a, b = (airport, 'Liverpool') if offset == 1 else ('Liverpool', airport)
            flights.append(Flight(a, b, code + str(offset), dep, dep + timedelta(hours=2), '', ''))
        db.replace_route_check(run_id, *route, travel_day, flights, complete=False)

    # Standalone Flask also supports destination-only and explicit departures.
    with client.session_transaction() as session:
        csrf = session['csrf_token']
    form = {'csrf_token': csrf, 'destination': 'Liverpool'}
    discovery = client.post('/scan', data=form)
    assert b'W7001' in discovery.data and b'W8001' in discovery.data
    single = client.post('/scan', data={**form, 'origins': 'Warsaw Modlin'})
    assert b'W7001' in single.data and b'W8001' not in single.data

    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 360, 'height': 800})
        base = f'http://127.0.0.1:{port}'
        page.goto(base)
        page.locator('#origin-picker summary').click()
        assert page.locator('.origin-choice').evaluate_all('items => items.map(x => x.value)') == [
            'Liverpool', 'Warsaw Chopin', 'Warsaw Modlin']
        search = page.get_by_label('Filter starting airports')
        search.fill('Poland')
        expect(page.locator('.origin-choice:visible')).to_have_count(2)
        search.fill('wmi')
        search.press('Enter')
        expect(page.get_by_label('Warsaw Modlin', exact=True)).to_be_checked()
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        page.locator('#origin-done').click()
        page.get_by_label('Go to', exact=True).fill('Liverpool')
        page.get_by_label('Travel from', exact=True).fill((day + timedelta(days=1)).isoformat())
        page.get_by_label('Search window').select_option('1')
        page.locator('#journey-options summary').click()
        page.get_by_label('Add return search', exact=True).check()
        page.locator('#find-routes').click()
        expect(page.locator('#outbound-results')).to_contain_text('W7001')
        expect(page.locator('#return-results')).to_contain_text('W7002')
        expect(page.locator('main')).not_to_contain_text('W800')
        # Only one possible start. Suppress a redundant selector on phones.
        expect(page.locator('#filter-origin')).to_be_hidden()
        expect(page.locator('#filter-origin option')).to_have_text(['Any start', 'Warsaw Modlin'])
        expect(page.locator('#return-visible')).to_have_text('1')
        page.goto(base)
        page.locator('#saved-searches summary').click()
        page.locator('#reuse-last-search').click()
        expect(page.locator('#origin-summary')).to_have_text('Warsaw Modlin')
        page.close()


@pytest.mark.parametrize('width', [320, 390, 820, 1280])
def test_responsive_home_and_navigation(home_server, browser, width):
    from playwright.sync_api import expect
    page = browser.new_page(viewport={'width': width, 'height': 844})
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.goto(home_server)
    expect(page.get_by_role('heading', name='Where next?')).to_be_visible()
    expect(page.get_by_role('button', name='Find routes', exact=True)).to_be_enabled()
    assert page.locator('#origin-picker').get_attribute('open') is None
    assert page.locator('#journey-options').get_attribute('open') is None
    assert page.locator('#scope-settings').get_attribute('open') is None
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
    # The fixed install button used to cover navigation; all install controls now live in More.
    assert page.locator('body > button').count() == 0
    nav = page.get_by_role('navigation', name='Mobile navigation' if width < 1024 else 'Main navigation', exact=True)
    if width == 390:
        submit = page.get_by_role('button', name='Find routes', exact=True).bounding_box()
        assert submit['y'] + submit['height'] <= nav.bounding_box()['y']
    if width < 1024:
        assert nav.evaluate("""nav => Array.from(nav.querySelectorAll(':scope > a')).every(link => {
            const range = document.createRange();
            range.selectNodeContents(link);
            const text = range.getBoundingClientRect(), box = link.getBoundingClientRect();
            return text.left >= box.left - 1 && text.right <= box.right + 1;
        })""")
    more = nav.locator('summary')
    more.click()
    expect(nav.get_by_role('link', name='Manchester connections')).to_be_visible()
    expect(nav.get_by_role('button', name='Install AYCF')).to_be_visible()
    page.keyboard.press('Escape')
    expect(more).to_be_focused()
    more.click()
    nav.get_by_role('link', name='System status').click()
    more.click()
    expect(nav.get_by_role('link', name='System status')).to_have_attribute('aria-current', 'page')
    page.goto(home_server)
    folder = os.environ.get('BROWSER_ARTIFACT_DIR')
    if folder:
        Path(folder).mkdir(parents=True, exist_ok=True)
        page.screenshot(path=str(Path(folder) / f'planner-home-{width}.png'), full_page=True)
    assert not errors
    page.close()


def test_illustrations_and_night_mode_preserve_the_route_form(home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page(viewport={'width': 320, 'height': 844})
    page.goto(home_server)
    picker = page.get_by_label('Choose landscape')
    toggle = page.get_by_role('button', name='Night mode')
    picture = page.locator('#home-landscape')
    expect(picker).to_have_value('lucerne')
    destination = page.get_by_label('Go to', exact=True)
    destination.fill('Athens')
    scenes = picker.locator('option[data-art]').evaluate_all('items => items.map(item => item.value)')
    assert len(set(scenes)) == 24
    assert set(scenes) == {file.stem for file in (ROOT / 'static/landscapes').glob('*.svg') if file.stem != 'paper'}
    for scene in scenes:
        picker.select_option(scene)
        expect(picture).to_have_attribute('src', '/static/landscapes/' + scene + '.svg')
        picture.evaluate('img => img.decode()')
        assert picture.evaluate('img => img.naturalWidth > 0 && !!img.alt')
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        status = page.locator('.scan-indicator').bounding_box()
        assert status['x'] + status['width'] <= picker.bounding_box()['x']
        assert picker.bounding_box()['height'] >= 44
        assert page.locator('#scene-name').inner_text() in picker.locator('option:checked').inner_text()
    picker.select_option('manchester')
    toggle.click()
    expect(destination).to_have_value('Athens')
    expect(page.locator('#search-days')).to_have_value('4')
    expect(toggle).to_have_attribute('aria-pressed', 'true')
    page.goto(home_server + '/flights')
    expect(page.locator('html')).to_have_attribute('data-theme', 'night')
    page.goto(home_server)
    expect(picker).to_have_value('manchester')
    toggle.click()
    page.evaluate("localStorage.setItem('aycf.scene', 'https://example.invalid/unknown.svg')")
    page.reload()
    expect(toggle).to_have_attribute('aria-pressed', 'false')
    expect(picker).to_have_value('lucerne')
    expect(picture).to_have_attribute('src', '/static/landscapes/lucerne.svg')
    page.close()


def test_daily_landscape_uses_local_midnight_and_respects_a_fixed_choice(home_server, browser):
    from datetime import datetime, timezone
    from playwright.sync_api import expect
    page = browser.new_page(timezone_id='Europe/London')
    # Start at 23:59 UK summer time, one hour ahead of UTC.
    page.clock.install(time=datetime(2026, 7, 3, 22, 59, tzinfo=timezone.utc))
    page.goto(home_server)
    picker = page.get_by_label('Choose landscape')
    picture = page.locator('#home-landscape')
    picker.select_option('daily')
    first = picture.get_attribute('src')
    page.reload()
    expect(picker).to_have_value('daily')
    expect(picture).to_have_attribute('src', first)
    page.get_by_label('Go to', exact=True).fill('Budapest')
    page.clock.fast_forward(62000)
    expect(picture).not_to_have_attribute('src', first)
    expect(page.get_by_label('Go to', exact=True)).to_have_value('Budapest')
    picker.select_option('morocco')
    page.clock.fast_forward(86400000)
    expect(picture).to_have_attribute('src', '/static/landscapes/morocco.svg')
    page.reload()
    expect(picker).to_have_value('morocco')
    page.close()


def test_appearance_without_browser_storage(home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page()
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.add_init_script("""Object.defineProperty(window, 'localStorage', {
        get() { throw new Error('Storage unavailable'); }
    })""")
    page.goto(home_server)
    page.get_by_label('Choose landscape').select_option('warsaw')
    page.get_by_role('button', name='Night mode').click()
    expect(page.locator('html')).to_have_attribute('data-theme', 'night')
    expect(page.locator('#home-landscape')).to_have_attribute('src', '/static/landscapes/warsaw.svg')
    expect(page.get_by_role('button', name='Find routes', exact=True)).to_be_enabled()
    assert not errors
    page.close()


def test_typing_only_updates_changed_airports_and_return_options(home_app, home_server, browser):
    """Exercise a full picker without relying on browser timing in CI."""
    from airport_catalog import airport_labels, COUNTRY_BY_IATA
    from playwright.sync_api import expect
    origins = {city: {'code': code, 'country': COUNTRY_BY_IATA[code]}
               for code, city in airport_labels().items() if code in COUNTRY_BY_IATA}
    home_app.context_processor(lambda: {'search_origins': origins})
    page = browser.new_page(viewport={'width': 390, 'height': 844})
    page.goto(home_server)
    page.locator('#origin-picker summary').click()
    page.locator('.origin-options').evaluate('list => { list.scrollTop = list.scrollHeight; }')
    search = page.get_by_label('Filter starting airports')
    search.fill('warsa')
    assert page.locator('.origin-options').evaluate('list => list.scrollTop') == 0
    watch = """selector => {
        window.updates = [];
        window.observer = new MutationObserver(records => updates.push(...records));
        observer.observe(document.querySelector(selector), {subtree: true, attributes: true, childList: true});
    }"""
    page.evaluate(watch, '.origin-options')
    search.press('w')
    assert page.evaluate('updates.length') == 0
    search.fill('poland wmi')
    search.press('Enter')
    expect(page.get_by_label('Warsaw Modlin', exact=True)).to_be_checked()
    page.locator('#origin-done').click()
    destination = page.get_by_label('Go to', exact=True)
    destination.fill('Bud')
    page.evaluate('observer.disconnect()')
    page.evaluate(watch, '#journey-options')
    destination.press_sequentially('apes')
    assert page.evaluate('updates.length') == 0
    destination.press('t')
    expect(page.locator('#return_trip')).to_be_enabled()
    destination.press('Backspace')
    expect(page.locator('#return_trip')).to_be_disabled()
    page.close()


def test_multi_origin_destination_and_return_form(home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page(viewport={'width': 390, 'height': 844})
    page.goto(home_server)
    page.locator('#origin-picker summary').click()
    page.get_by_label('Filter starting airports').fill('London')
    page.get_by_label('London Luton', exact=True).check()
    page.get_by_label('London Gatwick', exact=True).check()
    page.get_by_label('Filter starting airports').fill('no such airport')
    expect(page.locator('#origin-filter-empty')).to_be_visible()
    # Filtering the options must not discard already chosen origins.
    page.get_by_role('button', name='Done', exact=True).click()
    expect(page.locator('#origin-summary')).to_have_text('London Gatwick, London Luton')
    destination = page.get_by_label('Go to', exact=True)
    destination.fill('budapest')
    destination.press('Enter')
    destination.fill('Athens')
    page.get_by_role('button', name='Add destination', exact=True).click()
    destination.fill('Budapest')
    destination.press('Enter')
    assert page.locator('input[name=destinations]').count() == 2
    page.get_by_role('button', name='Remove Athens').click()
    page.locator('#journey-options summary').click()
    page.get_by_label('Add return search', exact=True).check()
    expect(page.get_by_label('Return from', exact=True)).to_be_visible()
    page.get_by_label('Travel from', exact=True).fill('2026-12-02')
    expect(page.get_by_label('Return from', exact=True)).to_have_value('2026-12-02')
    page.get_by_label('Maximum stops').select_option('0')
    page.locator('#journey-options summary').click()
    expect(page.locator('#options-summary')).to_have_text('Direct only · with return search')
    with page.expect_response('**/multi-scan') as submitted:
        page.get_by_role('button', name='Find routes', exact=True).click()
    data = submitted.value.json()
    assert data['origins'] == ['London Gatwick', 'London Luton']
    assert data['destinations'] == ['Budapest'] and data['destination'] == ['Budapest']
    assert data['return_trip'] == ['on'] and data['return_start_date'] == ['2026-12-02']
    assert data['days'] == ['4'] and data['max_stops'] == ['0'] and data['csrf_token'] == ['test-token']
    page.close()


def test_anywhere_clear_and_native_validation(home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page()
    page.goto(home_server)
    page.locator('#journey-options summary').click()
    expect(page.get_by_label('Add return search', exact=True)).to_be_disabled()
    page.get_by_role('button', name='Find routes', exact=True).click()
    expect(page.get_by_label('Go to', exact=True)).to_be_focused()
    page.locator('#origin-picker summary').click()
    page.get_by_label('Liverpool', exact=True).check()
    page.get_by_role('button', name='Done', exact=True).click()
    destination = page.get_by_label('Go to', exact=True)
    destination.fill('Rome')
    destination.press('Enter')
    page.get_by_label('Add return search', exact=True).check()
    page.get_by_role('button', name='Anywhere', exact=True).click()
    expect(page.get_by_label('Add return search', exact=True)).to_be_checked()
    page.get_by_role('button', name='Keep return').click()
    expect(page.locator('input[name=destinations]')).to_have_count(1)
    page.get_by_role('button', name='Anywhere', exact=True).click()
    page.get_by_role('button', name='Switch to one way').click()
    expect(page.get_by_label('Add return search', exact=True)).not_to_be_checked()
    expect(page.get_by_label('Return from', exact=True)).not_to_be_visible()
    assert page.locator('input[name=destinations]').count() == 0
    with page.expect_response('**/multi-scan') as submitted:
        page.get_by_role('button', name='Find routes', exact=True).click()
    assert submitted.value.json()['origins'] == ['Liverpool']
    assert 'return_start_date' not in submitted.value.json()
    page.goto(home_server)
    page.locator('#origin-picker summary').click()
    page.get_by_label('Liverpool', exact=True).check()
    page.get_by_role('button', name='Clear selection').click()
    expect(page.locator('#origin-summary')).to_have_text('Any scanned airport')
    destination.fill('unknown')
    page.get_by_role('button', name='Find routes', exact=True).click()
    assert page.url == home_server + '/'
    assert not destination.evaluate('node => node.validity.valid')
    page.close()


def test_swap_preserves_an_unfinished_or_one_direction_search(home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page()
    page.goto(home_server)
    swap = page.get_by_role('button', name='Swap airports')
    expect(swap).to_be_disabled()
    page.locator('#origin-picker summary').click()
    page.get_by_label('Liverpool', exact=True).check()
    page.locator('#origin-done').click()
    # This fixture has no arrivals at Liverpool or departures from Athens.
    swap.click()
    expect(page.locator('#destination-mode-text')).to_contain_text('No arrivals at Liverpool')
    destination = page.locator('#destination-search')
    destination.fill('Athens')
    destination.press('Enter')
    destination.fill('Bud')
    expect(swap).to_be_disabled()
    destination.fill('')
    swap.click()
    expect(page.locator('#destination-mode-text')).to_contain_text('No departures from Athens')
    expect(page.locator('#origin-summary')).to_have_text('Liverpool')
    expect(page.locator('input[name=destinations]')).to_have_value('Athens')
    page.close()


@pytest.mark.parametrize('state', ['ready', 'partial', 'empty', 'setup', 'disconnected'])
def test_scan_states_and_real_actions(home_server, browser, state):
    from playwright.sync_api import expect
    page = browser.new_page(viewport={'width': 390, 'height': 844})
    page.goto(f'{home_server}/?state={state}')
    search = page.get_by_role('button', name='Find routes', exact=True)
    if state in {'empty', 'setup'}:
        expect(search).to_be_disabled()
        if state == 'empty':
            with page.expect_response('**/run-scan') as submitted:
                page.get_by_role('button', name='Run scan', exact=True).click()
            assert submitted.value.json() == {'csrf_token': 'test-token'}
        else:
            expect(page.get_by_role('link', name='Set up Wizz', exact=False)).to_have_attribute('href', '/system#wizz-login')
    else:
        expect(search).to_be_enabled()
        refresh = page.get_by_role('button', name='Refresh scan', exact=False)
        if state == 'disconnected':
            expect(refresh).to_have_count(0)
            expect(page.get_by_role('link', name='Open Wizz setup', exact=False)).to_have_attribute('href', '/system#wizz-login')
        else:
            expect(refresh).to_be_enabled()
        if state == 'partial':
            expect(page.locator('#search-availability')).to_contain_text('availability may have changed')
            expect(page.locator('.scan-indicator')).to_contain_text('Scan incomplete')
    page.close()


def test_install_worker_does_not_reload_search_form(home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page()
    page.goto(home_server)
    page.get_by_label('Go to', exact=True).fill('Athens')
    page.evaluate('navigator.serviceWorker.ready.then(() => new Promise(resolve => { if (navigator.serviceWorker.controller) resolve(); else navigator.serviceWorker.addEventListener("controllerchange", resolve, {once:true}); }))')
    expect(page.get_by_label('Go to', exact=True)).to_have_value('Athens')
    page.close()


def test_offline_screen_recovers_without_storing_searches(home_app, browser):
    from playwright.sync_api import expect
    page = browser.new_page()
    # Browser network emulation can leave a service worker connected. Stop the
    # local service itself, then bring it back on the same port as on Termux.
    with _serve_home(home_app) as port:
        url = f'http://127.0.0.1:{port}'
        page.goto(url)
        page.get_by_role('button', name='Night mode').click()
        page.evaluate('navigator.serviceWorker.ready')
        page.wait_for_function("navigator.serviceWorker.controller?.state === 'activated'")
    page.goto(url + '/?state=partial')
    expect(page.get_by_role('heading', name='AYCF is offline')).to_be_visible()
    expect(page.locator('html')).to_have_attribute('data-theme', 'night')
    assert page.locator('img').evaluate('img => img.naturalWidth > 0')
    assert page.evaluate("""async () => {
        const names = (await caches.keys()).filter(key => key.startsWith('aycf-pwa-'));
        const entries = await Promise.all(names.map(async key => (await caches.open(key)).keys()));
        return entries.flat().every(req => new URL(req.url).pathname.startsWith('/static/'));
    }""")
    with _serve_home(home_app, port):
        expect(page.locator('.scan-indicator')).to_contain_text('Scan incomplete', timeout=12000)
        expect(page.locator('html')).to_have_attribute('data-theme', 'night')
    page.close()


def test_saved_search_restores_options_and_moves_dates_forward(home_app, home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page(viewport={'width':390, 'height':844})
    page.goto(home_server)
    page.locator('#origin-picker summary').click()
    page.get_by_label('Liverpool', exact=True).check()
    page.get_by_label('London Luton', exact=True).check()
    page.get_by_role('button', name='Done', exact=True).click()
    for name in ['Budapest', 'Rome']:
        page.get_by_label('Go to', exact=True).fill(name)
        page.get_by_role('button', name='Add destination', exact=True).click()
    page.get_by_label('Travel from', exact=True).fill('2026-11-29')
    page.locator('#journey-options summary').click()
    page.get_by_label('Add return search', exact=True).check()
    page.get_by_label('Return from', exact=True).fill('2026-12-02')
    page.get_by_label('Minimum connection').select_option('180')
    page.get_by_label('Maximum stops').select_option('0')
    expect(page.locator('#min-transfer')).to_be_hidden()
    page.locator('#saved-searches summary').click()
    page.get_by_label('Name this search').fill('Weekend options')
    page.get_by_role('button', name='Save search', exact=True).click()
    expect(page.locator('#saved-search-status')).to_have_text('Search saved in this browser.')
    stored = page.evaluate("localStorage.getItem('aycf.saved-searches.v1')")
    assert 'csrf' not in stored and 'test-token' not in stored
    # A fresh server date changes the date basis; saved searches are explicitly reused.
    home_app.config['TEST_DEFAULT_START'] = '2026-12-05'
    page.reload()
    expect(page.locator('#origin-summary')).to_have_text('Any scanned airport')
    page.locator('#saved-searches summary').click()
    page.get_by_role('button', name='Reuse Weekend options', exact=True).click()
    expect(page.get_by_label('Travel from', exact=True)).to_have_value('2026-12-06')
    expect(page.get_by_label('Return from', exact=True)).to_have_value('2026-12-09')
    page.locator('#journey-options summary').click()
    expect(page.get_by_label('Maximum stops')).to_have_value('0')
    expect(page.locator('#min-transfer')).to_be_hidden()
    page.get_by_label('Maximum stops').select_option('1')
    expect(page.get_by_label('Minimum connection')).to_have_value('180')
    page.get_by_label('Maximum stops').select_option('0')
    assert page.locator('input[name=destinations]').count() == 2
    assert page.locator('.origin-choice:checked').count() == 2
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
    page.get_by_role('button', name='Find routes', exact=True).click()
    page.goto(home_server)
    page.locator('#saved-searches summary').click()
    page.get_by_role('button', name='Reuse last search').click()
    expect(page.get_by_label('Travel from', exact=True)).to_have_value('2026-12-06')
    page.get_by_role('button', name='Forget last search').click()
    expect(page.get_by_role('button', name='Reuse last search')).not_to_be_visible()
    page.get_by_role('button', name='Remove saved search Weekend options').click()
    assert page.locator('#saved-search-list li').count() == 0
    page.close()


def test_saved_search_missing_airport_does_not_silently_broaden_search(home_server, browser):
    from playwright.sync_api import expect
    page = browser.new_page()
    page.goto(home_server)
    page.evaluate("""localStorage.setItem('aycf.saved-searches.v1', JSON.stringify({version:1, last:null, searches:[{name:'Old airport', profile:{origins:['Removed airport'], destinations:['Budapest'],offset:0,returnGap:0,returnTrip:false,days:'4',stops:'2',transfer:'120'}}]}))""")
    page.reload()
    page.get_by_label('Go to', exact=True).fill('Rome')
    page.get_by_role('button', name='Add destination', exact=True).click()
    page.locator('#saved-searches summary').click()
    page.get_by_role('button', name='Reuse Old airport').click()
    expect(page.locator('#saved-search-status')).to_contain_text('no longer in your scan')
    assert page.locator('input[name=destinations]').input_value() == 'Rome'
    page.close()


@pytest.mark.parametrize('storage', ['blocked', 'corrupt'])
def test_saved_search_storage_failure_does_not_break_search(home_server, browser, storage):
    from playwright.sync_api import expect
    page = browser.new_page()
    errors = []; page.on('pageerror', lambda error: errors.append(str(error)))
    if storage == 'blocked':
        page.add_init_script("Object.defineProperty(window, 'localStorage', {get(){throw new DOMException('blocked', 'SecurityError')}})")
    else:
        page.add_init_script("localStorage.setItem('aycf.saved-searches.v1', '{broken')")
    page.goto(home_server)
    page.get_by_label('Go to', exact=True).fill('Budapest')
    page.locator('#saved-searches summary').click()
    page.get_by_role('button', name='Save search', exact=True).click()
    expect(page.locator('#saved-search-status')).not_to_be_empty()
    with page.expect_response('**/multi-scan') as submitted:
        page.get_by_role('button', name='Find routes', exact=True).click()
    assert submitted.value.json()['destinations'] == ['Budapest']
    assert not errors
    page.close()


@pytest.fixture
def scan_home(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import app as web
    from cache_db import ScanCacheDB
    monkeypatch.setattr(web, '_vault_or_none', lambda: SimpleNamespace(exists=lambda: True))
    monkeypatch.setenv('AYCF_CACHE_DIR', str(tmp_path))
    direct = tmp_path / 'direct-data'
    direct.mkdir()
    (direct / 'routes.csv').write_text(
        f'departure_from,departure_to,data_generated\nLiverpool,Budapest,{date.today()}T07:00:00\n')
    app = web.create_app(local_catalogue=True)
    app.testing = True
    client = app.test_client()
    client.get('/')
    db = ScanCacheDB()
    run = db.latest_pdf_run()['run_id']
    db.replace_route_check(run, 'Liverpool', 'Budapest', date.today(), [])
    return app, client, run


def test_scan_progress_snapshot_is_local_private_and_scoped(scan_home, monkeypatch):
    from termux import run_state
    from unittest.mock import Mock
    _, client, run = scan_home
    progress = dict(completed_groups=19, total_groups=40, eta_seconds=125,
                    reused_airport_checks=8, request_budget=dict(requests_60s=9, limit_per_minute=12))
    payload = run_state.write_status('running', 'private-note', pdf_run_id=run, progress=progress)
    html = client.get('/').text
    assert 'Scanning 47%' in html and '21 pending' in html and 'About 3 min' in html
    assert 'Reused 8 airport checks' in html and '9/12 requests' in html
    monkeypatch.setattr('cache_db.ScanCacheDB.connect', Mock(side_effect=AssertionError('unexpected DB read')))
    url = f'/morning/progress?scan={run}'
    result = client.get(url)
    assert result.status_code == 200 and result.headers['Cache-Control'] == 'no-store'
    assert result.json['active'] and result.json['done'] == 19
    assert 'private-note' not in result.text and 'pid' not in result.text
    assert client.get('/morning/progress?scan=other').json is None
    payload['updated_at'] -= 3600
    monkeypatch.setattr(run_state, 'read_status', lambda: payload)
    assert client.get(url).json is None
    monkeypatch.setenv('AYCF_APP_PASSWORD', 'password')
    monkeypatch.setenv('AYCF_REQUIRE_LOCAL_PASSWORD', 'true')
    assert client.get(url, headers={'Accept': 'application/json'}).status_code == 401


def test_home_catalogue_rate_limit_and_scan_csrf(scan_home, monkeypatch):
    from unittest.mock import Mock
    from wizz_rate_limit import WizzRateLimited
    from termux import run_state
    import time
    _, client, run = scan_home
    spawn = Mock()
    monkeypatch.setattr('app.subprocess.Popen', spawn)
    assert client.post('/morning/run', headers={'Accept':'application/json'}).status_code == 400
    spawn.assert_not_called()
    with client.session_transaction() as session:
        csrf = session['csrf_token']
    pause = dict(blocked=True, cooldown_until=time.time() + 600)
    monkeypatch.setattr('app.refresh_direct_snapshot', Mock(side_effect=WizzRateLimited(status=pause)))
    result = client.post('/refresh', data={'csrf_token':csrf}, follow_redirects=True)
    assert result.status_code == 200 and 'Wizz rate limit reached' in result.text
    assert 'PDF route data refreshed' not in result.text
    run_state.write_status('rate_limited', cooldown_until=pause['cooldown_until'])
    assert 'Scan paused' in client.get('/').text
    assert client.get(f'/morning/progress?scan={run}').json['blocked']


@pytest.mark.parametrize('new_pdf', [False, True])
def test_inline_scan_keeps_search_and_stops_after_completion(scan_home, browser, monkeypatch, new_pdf):
    from playwright.sync_api import expect
    from termux import run_state
    from unittest.mock import Mock
    from cache_db import ScanCacheDB
    app, client, old_run = scan_home
    scope = ScanCacheDB().latest_pdf_run()['scope_id']
    run = 'new-publication' if new_pdf else old_run
    def start(*args, **kwargs):
        run_state.write_status('running', pdf_run_id=run, scope_id=scope, progress={
            'total_groups': 1430, 'completed_groups': 429, 'eta_seconds': 1234,
            'reused_airport_checks': 83, 'request_budget': dict(requests_60s=7, limit_per_minute=12)})
    spawn = Mock(side_effect=start)
    monkeypatch.setattr('app.subprocess.Popen', spawn)
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width':320, 'height':800})
        errors, reads = [], []
        page.on('pageerror', lambda e: errors.append(str(e)))
        page.on('request', lambda r: reads.append(r.url) if '/morning/progress' in r.url else None)
        page.goto(f'http://127.0.0.1:{port}')
        page.get_by_label('Go to', exact=True).fill('Budapest')
        page.evaluate("window.mark = 'intact'")
        assert not reads
        refresh = page.get_by_role('button', name='Refresh scan')
        refresh.click()
        expect(refresh).to_be_disabled()
        expect(page.locator('#scan-badge')).to_have_text('Scanning 30%')
        expect(page.locator('#scan-update')).to_contain_text('1,001 pending')
        expect(page.locator('#scan-update')).to_contain_text('About 21 min')
        expect(page.locator('#find-routes')).to_be_enabled()
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        if new_pdf:
            expect(page.locator('#scan-update')).to_contain_text('Wizz updated the route list')
            expect(page.locator('#scan-reload')).to_be_visible()
            # Another browser, even with the same scope, is still pinned to its own PDF.
            assert client.get(f'/morning/progress?scan={old_run}&scope={scope}').json is None
            assert page.request.get(f'http://127.0.0.1:{port}/morning/progress?scan={old_run}&scope=wrong').json() is None
        else:
            expect(page.locator('#scan-reload')).to_be_hidden()
        run_state.write_status('complete', pdf_run_id=run, scope_id=scope,
                               progress={'completed_groups':1430, 'total_groups':1430})
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        expect(page.locator('#scan-reload')).to_be_visible()
        expect(page.locator('#scan-badge')).to_have_text('Scan complete')
        if new_pdf:
            expect(page.locator('#scan-reload')).to_contain_text('Load updated routes')
        expect(page.get_by_label('Go to', exact=True)).to_have_value('Budapest')
        expect(refresh).to_be_enabled()
        assert page.evaluate('window.mark') == 'intact'
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_timeout(100)
        assert len(reads) == 2 and not errors
        spawn.assert_called_once()
        page.close()


def test_retry_pause_shows_verified_counts_and_waiting_for_wake(scan_home):
    from termux import run_state
    from time import time
    _, client, run_id = scan_home
    run_state.write_status('service_unavailable', 'Private response details HTTP 500',
                           pdf_run_id=run_id, retry_at_epoch=int(time()) - 60,
                           progress={'completed_groups': 426, 'total_groups': 1348,
                                     'flights_found': 167, 'live_requests': 9})
    html = client.get('/').text
    assert '426 of 1,348 verified' in html and '922 pending' in html
    assert 'Waiting for the next scheduled wake' in html
    assert 'HTTP 500' in html and 'Private response' not in html
    payload = client.get(f'/morning/progress?scan={run_id}').json
    assert payload['label'] == 'Paused' and not payload['active']
    assert 'You can search saved flights' in payload['message']
    assert 'Rate limit reached' not in payload['message']


@pytest.fixture
def flight_board_app(tmp_path, monkeypatch):
    from app import create_app
    from cache_db import ScanCacheDB
    from scanner import Flight
    from termux.multi_search import bp
    monkeypatch.setenv('AYCF_CACHE_DIR', str(tmp_path))
    direct = tmp_path / 'direct-data'
    direct.mkdir()
    today = date.today()
    (direct / 'routes.csv').write_text(
        'departure_from,departure_to,data_generated\n'
        f'Liverpool,Warsaw,{today}T07:00:00\nLiverpool,Tirana,{today}T07:00:00\n')
    app = create_app(local_catalogue=True)
    app.register_blueprint(bp)
    app.jinja_env.globals['multi_search_enabled'] = True
    app.testing = True
    assert app.test_client().get('/').status_code == 200
    db = ScanCacheDB()
    run = db.latest_pdf_run()['run_id']
    for offset in (1, 2):
        day = today + timedelta(days=offset)
        start = datetime.combine(day, time(12))
        for a, b in [('Liverpool', 'Warsaw'), ('Warsaw', 'Liverpool')]:
            flights = []
            for code, name in [('W701', 'Warsaw Modlin'), ('W802', 'Warsaw Chopin')]:
                origin, destination = (a, name) if a == 'Liverpool' else (name, b)
                flights.append(Flight(origin, destination, code, start, start + timedelta(hours=3),
                                      '12:00', '15:00'))
            db.replace_route_check(run, a, b, day, flights, complete=False)
    return app, db, run


def test_inventory_accepts_physical_departures_and_never_drops_unknown_filters(flight_board_app):
    from scanner import Flight
    app, db, run = flight_board_app
    day = date.today() + timedelta(days=1)
    client = app.test_client()
    for origin, count in [('Warsaw', 4), ('modlin', 2), ('wmi', 2), ('Warsaw Chopin', 2), ('waw', 2)]:
        response = client.get('/flights', query_string={'origin': origin}).text
        assert response.count('<article ') == count
        if origin == 'wmi':
            assert 'W701' in response and 'W802' not in response
    for filters in [{'origin': 'Never checked'}, {'date': 'garbage'}, {'flight': '%'},
                    {'date': (day + timedelta(days=15)).isoformat()}, {'destination': '!!!'}]:
        response = client.get('/flights', query_string=filters).text
        assert 'No matches' in response and '<article ' not in response
    start = datetime.combine(day, time(12))
    db.replace_route_check(run, 'Liverpool', 'Tirana', day, [
        Flight('Liverpool', 'Tirana', f'W{i:04d}', start, start + timedelta(hours=3),
               '12:00', '15:00') for i in range(27)])
    first = client.get('/flights?origin=LPL&destination=TIA&flight=W0').text
    assert first.count('<article ') == 24 and '27 flights' in first
    assert 'W0026' not in first and 'W0000' in first
    second = client.get('/flights?origin=LPL&destination=TIA&flight=W0&page=2').text
    assert second.count('<article ') == 3 and 'W0026' in second and 'W0000' not in second
    assert not db.get_pdf_run(run)['scanned_at']


def test_flight_card_only_labels_recent_checked_seats_in_the_booking_window():
    from datetime import timezone
    from flight_board import _status
    now = datetime(2026, 12, 30, 10, tzinfo=timezone.utc)

    def status(hours, age=1, complete=True, local=True):
        row = dict(dep=now + timedelta(hours=hours), local=local, check_complete=complete,
                   fetched_at=(now - timedelta(hours=age)).isoformat())
        return _status(row, now)

    assert status(-1) == status(0) == status(2) == (None, None)
    assert status(2, complete=False) == status(2, age=25) == (None, None)
    assert status(3)[0] == status(72)[0] == 'Available when checked'
    assert status(73) == ('Opens later', 'Wed 30 Dec 11:00 UK')
    assert status(12, age=25)[0] == 'Recheck needed'
    assert status(12, complete=False)[0] == 'Awaiting refresh'
    assert status(12, local=False)[0] == 'Verify times'


def test_flights_hide_closed_departures_before_filters_counts_and_paging(flight_board_app, monkeypatch):
    from datetime import timezone
    from zoneinfo import ZoneInfo
    from scanner import Flight

    app, db, run = flight_board_app
    client = app.test_client()
    day = date.today() + timedelta(days=1)
    now = datetime.combine(day, time(9), ZoneInfo('Europe/London')).astimezone(timezone.utc)
    monkeypatch.setattr('flight_board._utc_now', lambda: now)

    # At 09:00 UK, noon in Warsaw is only two hours away. Noon in Liverpool
    # is exactly three hours away, still eligible under the shared rule.
    start = datetime.combine(day, time(8))
    db.replace_route_check(run, 'Liverpool', 'Tirana', day, [
        Flight('Liverpool', 'Tirana', f'W9{i:03d}', start, start + timedelta(hours=3),
               '08:00', '11:00') for i in range(25)])
    board = client.get('/flights').text
    assert '6 flights' in board and 'All dates<strong>6' in board
    assert 'Tomorrow<strong>2' in board and board.count('<article ') == 6
    assert 'W9000' not in board and 'Tirana' not in board and 'board-pager' not in board
    assert 'No matches' in client.get('/flights?flight=W9000').text
    selected_day = client.get('/flights', query_string={'date': day.isoformat()}).text
    assert selected_day.count('aria-label="Liverpool to Warsaw') == 2
    assert 'aria-label="Warsaw Modlin to Liverpool' not in selected_day

    now += timedelta(seconds=1)
    updated = client.get('/flights').text
    assert '4 flights' in updated and 'Tomorrow<strong>' not in updated
    assert 'No matches' in client.get('/flights', query_string={'date': day.isoformat()}).text
    now += timedelta(days=2)
    assert 'No upcoming flights' in client.get('/flights').text
    assert len(db.get_flights('Liverpool', 'Tirana', day, run)) == 25


def test_swap_anywhere_both_ways_searches_exact_airport(flight_board_app, browser):
    from playwright.sync_api import expect
    app, _, _ = flight_board_app
    day = (date.today() + timedelta(days=1)).isoformat()
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 320, 'height': 640}, has_touch=True)
        page.goto(f'http://127.0.0.1:{port}')
        swap = page.get_by_role('button', name='Swap airports')
        box = swap.bounding_box()
        assert min(box['width'], box['height']) >= 44
        page.locator('#start-date').fill(day)
        page.locator('#search-days').select_option('1')
        page.locator('#journey-options summary').click()
        page.locator('#min-transfer').select_option('180')
        page.locator('#max-stops').select_option('0')
        expect(page.locator('#min-transfer')).to_be_hidden()
        expect(page.locator('.options-note')).to_be_hidden()
        page.locator('#journey-options summary').click()
        # A typed code is ready to swap without pressing Add.
        page.locator('#destination-search').fill('wmi')
        swap.tap()
        expect(page.locator('#origin-summary')).to_have_text('Warsaw Modlin')
        expect(page.locator('#destination-search')).to_have_value('')
        expect(page.locator('#anywhere-btn')).to_have_attribute('aria-pressed', 'true')
        expect(page.locator('#return_trip')).to_be_disabled()
        expect(page.locator('#legacy-destination')).to_have_value('')
        expect(page.locator('input[name=destinations]')).to_have_count(0)
        page.locator('#find-routes').click()
        expect(page.locator('h1')).to_have_text('Warsaw Modlin → Anywhere')
        expect(page.locator('#result-tools')).to_be_hidden()
        expect(page.locator('#outbound-results')).to_contain_text('W701')
        expect(page.locator('main')).not_to_contain_text('W802')

        page.get_by_role('link', name='Edit search').first.click()
        swap.press('Enter')
        expect(swap).to_be_focused()
        expect(page.locator('#origin-summary')).to_have_text('Any scanned airport')
        expect(page.locator('.origin-choice:checked')).to_have_count(0)
        expect(page.locator('input[name=destinations]')).to_have_value('Warsaw Modlin')
        expect(page.locator('#legacy-destination')).to_have_value('Warsaw Modlin')
        expect(page.locator('#anywhere-btn')).to_have_attribute('aria-pressed', 'false')
        expect(page.locator('#start-date')).to_have_value(day)
        expect(page.locator('#search-days')).to_have_value('1')
        expect(page.locator('#max-stops')).to_have_value('0')
        expect(page.locator('#min-transfer')).to_have_value('180')
        page.locator('#find-routes').click()
        expect(page.locator('h1')).to_have_text('Any scanned origin → Warsaw Modlin')
        expect(page.locator('#outbound-results')).to_contain_text('W701')
        expect(page.locator('main')).not_to_contain_text('W802')
        page.close()


def test_swap_city_and_multiple_airports_keeps_return(flight_board_app, browser):
    from playwright.sync_api import expect
    app, _, _ = flight_board_app
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 390, 'height': 844})
        page.goto(f'http://127.0.0.1:{port}/?origin=LPL&after={date.today()}T10:00:00Z')
        expect(page.locator('#return-context')).to_be_visible()
        swap = page.locator('#swap-route')
        dest = page.locator('#destination-search')
        dest.fill('LPL')
        expect(swap).to_be_disabled()
        dest.fill('Warsaw')
        page.locator('#journey-options summary').click()
        page.locator('#return_trip').check()
        back = page.locator('#return-start').input_value()
        swap.click()
        expect(page.locator('#return-context')).to_be_hidden()
        expect(page.locator('input[name=after]')).to_be_disabled()
        expect(page.locator('#origin-summary')).to_have_text('Warsaw Chopin, Warsaw Modlin')
        expect(page.locator('#legacy-destination')).to_have_value('Liverpool')
        swap.click()
        expect(page.locator('input[name=destinations]')).to_have_value('Warsaw')
        page.get_by_role('button', name='Remove Warsaw').click()
        dest.fill('WMI')
        dest.press('Enter')
        dest.fill('WAW')
        swap.click()
        expect(page.locator('.origin-choice:checked')).to_have_count(2)
        page.locator('#origin-picker summary').click()
        page.get_by_label('Warsaw Chopin', exact=True).uncheck()
        page.locator('#origin-done').click()
        swap.click()
        expect(page.locator('input[name=destinations]')).to_have_value('Warsaw Modlin')
        expect(page.locator('#return_trip')).to_be_checked()
        expect(page.locator('#return-start')).to_have_value(back)
        page.close()


@pytest.mark.parametrize('width', [320, 390, 1024])
def test_flight_route_is_visible_before_opening_more_filters(flight_board_app, browser, width):
    from playwright.sync_api import expect
    app, _, _ = flight_board_app
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': width, 'height': 640})
        page.goto(f'http://127.0.0.1:{port}/flights')
        for label in ('From', 'To'):
            field = page.get_by_label(label, exact=True)
            expect(field).to_be_in_viewport()
            expect(field).to_have_attribute('placeholder', 'Anywhere')
        expect(page.get_by_role('button', name='Swap airports')).to_be_visible()
        expect(page.get_by_role('button', name='Apply filters')).to_be_in_viewport()
        expect(page.locator('#flight-number')).to_be_hidden()
        page.get_by_label('To', exact=True).fill('wmi')
        page.locator('#flight-filters summary').click()
        expect(page.locator('#flight-day')).to_be_visible()
        page.get_by_label('Flight number', exact=True).fill('W701')
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        page.locator('#flight-filters summary').click()
        page.get_by_role('button', name='Apply filters').click()
        expect(page.get_by_label('To', exact=True)).to_have_value('wmi')
        expect(page.locator('#flight-number')).to_have_value('W701')
        expect(page.locator('.flight-card')).to_have_count(2)
        page.close()


def test_swap_flight_filters_keeps_date_and_number(flight_board_app, browser):
    from playwright.sync_api import expect
    app, _, _ = flight_board_app
    day = (date.today() + timedelta(days=1)).isoformat()
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 380, 'height': 780})
        page.goto(f'http://127.0.0.1:{port}/flights?origin=lpl&flight=W701&date={day}')
        expect(page.get_by_label('From', exact=True)).to_be_visible()
        expect(page.get_by_label('To', exact=True)).to_be_visible()
        swap = page.get_by_role('button', name='Swap airports')
        swap.click()
        expect(page.locator('#flight-origin-search')).to_have_value('')
        expect(page.locator('#flight-destination-search')).to_have_value('lpl')
        swap.click()
        page.locator('#flight-destination-search').fill('wmi')
        swap.click()
        page.get_by_role('button', name='Apply filters').click()
        expect(page.locator('#flight-origin-search')).to_have_value('wmi')
        expect(page.locator('#flight-destination-search')).to_have_value('lpl')
        expect(page.locator('#flight-day')).to_have_value(day)
        expect(page.locator('#flight-number')).to_have_value('W701')
        expect(page.locator('.flight-card')).to_have_count(1)
        expect(page.locator('.flight-card')).to_have_attribute('aria-label', 'Warsaw Modlin to Liverpool, W701')
        page.close()


def test_planning_from_a_flight_keeps_exact_airports_date_and_filters(flight_board_app, browser):
    from playwright.sync_api import expect
    app, _, _ = flight_board_app
    day = (date.today() + timedelta(days=1)).isoformat()
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 355, 'height': 770})
        errors = []
        page.on('pageerror', lambda err: errors.append(str(err)))
        base = f'http://127.0.0.1:{port}'
        page.goto(base)
        page.get_by_role('link', name='Browse flights').click()
        expect(page.locator('.flight-card')).to_have_count(8)
        expect(page.locator('#flight-day')).to_be_hidden()
        page.get_by_label('From', exact=True).fill('lpl')
        page.get_by_label('To', exact=True).fill('wmi')
        page.get_by_role('button', name='Apply filters').click()
        expect(page.locator('.flight-card')).to_have_count(2)
        page.locator('.board-days a').filter(has_text='Tomorrow').click()
        expect(page.locator('.flight-card')).to_have_count(1)
        expect(page.locator('.flight-card')).to_contain_text('W701')
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        page.locator('.flight-card a').click()
        expect(page.locator('#origin-summary')).to_have_text('Liverpool')
        expect(page.locator('input[name=destinations]')).to_have_value('Warsaw Modlin')
        expect(page.locator('#start-date')).to_have_value(day)
        expect(page.locator('#max-stops')).to_have_value('0')
        expect(page.locator('#search-days')).to_have_value('1')
        page.locator('#swap-route').click()
        expect(page.locator('#origin-summary')).to_have_text('Warsaw Modlin')
        expect(page.locator('input[name=destinations]')).to_have_value('Liverpool')
        page.locator('#journey-options summary').click()
        page.locator('#return_trip').check()
        expect(page.locator('#min-transfer')).to_be_hidden()
        page.locator('#max-stops').select_option('1')
        page.locator('#min-transfer').select_option('180')
        page.locator('#max-stops').select_option('0')
        page.locator('#find-routes').click()
        expect(page.locator('#outbound-results')).to_contain_text('W701')
        expect(page.locator('#return-results')).to_contain_text('W701')
        expect(page.locator('main')).not_to_contain_text('W802')
        # Edit this particular search even if browser history is unavailable.
        page.evaluate('localStorage.clear()')
        edit = page.get_by_role('link', name='Edit search').first
        assert 'csrf' not in edit.get_attribute('href')
        edit.click()
        expect(page.locator('#origin-summary')).to_have_text('Warsaw Modlin')
        expect(page.locator('#start-date')).to_have_value(day)
        expect(page.locator('#return_trip')).to_be_checked()
        expect(page.locator('#min-transfer')).to_have_value('180')
        page.goto(base)
        page.get_by_label('Go to', exact=True).fill('wmi')
        page.locator('#find-routes').click()
        expect(page.locator('#outbound-results')).to_contain_text('W701')
        expect(page.locator('main')).not_to_contain_text('W802')
        assert not errors
        page.close()


def test_anywhere_return_from_search_keeps_dates_and_saves_whole_trip(flight_board_app, browser):
    from playwright.sync_api import expect
    app, _, _ = flight_board_app
    day = (date.today() + timedelta(days=1)).isoformat()
    server = make_server('127.0.0.1', 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    page = browser.new_page(viewport={'width': 320, 'height': 780})
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.set_default_timeout(6000)
    try:
        page.goto(f'http://127.0.0.1:{server.server_port}/')
        page.locator('#origin-picker summary').click()
        page.get_by_label('Liverpool', exact=True).check()
        page.locator('#origin-done').click()
        page.locator('#start-date').fill(day)
        page.locator('#search-days').select_option('1')
        page.locator('#discover-return').click()
        expect(page.locator('#leave-until')).to_have_value(day)
        expect(page.locator('input[name=returns]:checked')).to_have_value('Liverpool')
        page.locator('#trip-search > summary').click()
        page.locator('#min-stay').select_option('night1')
        page.locator('#trip-limits > summary').click()
        page.locator('#daytime').select_option('4')
        page.get_by_role('button', name='Find complete trips').click()
        expect(page.locator('.short-trip-result')).to_have_count(2)
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        page.get_by_role('button', name='Save and watch').first.click()
        expect(page.get_by_text('Watching ✓')).to_be_visible()
        page.get_by_text('View saved trips →').first.click()
        expect(page.get_by_role('button', name='Remove trip alert')).to_be_visible()
        page.get_by_role('button', name='Remove trip alert').click()
        expect(page.get_by_role('button', name='Watch whole trip')).to_be_visible()
        assert not errors
    finally:
        page.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_directory_search_and_direct_results(flight_board_app, browser, monkeypatch):
    from playwright.sync_api import expect
    import route_directory

    app, _, _ = flight_board_app
    monkeypatch.setattr(route_directory, 'load_directory', lambda: {
        'captured_at': 1760000000, 'routes': {'LPL': ['WAW', 'BUD'], 'LTN': ['WMI']}
    })
    with _serve_home(app) as port:
        page = browser.new_page(viewport={'width': 320, 'height': 680})
        base = f'http://127.0.0.1:{port}'
        page.goto(base + '/route-directory')
        search = page.locator('#directory-search')
        lpl = page.locator('[data-origin*="LPL"]')
        lpl.locator('summary').click()
        expect(lpl.locator('li:visible')).to_have_count(2)
        search.fill('Warsaw')
        expect(page.locator('[data-origin] li:visible')).to_have_count(2)
        expect(lpl.locator('summary')).to_contain_text('1 of 2')
        search.fill('WMI')
        expect(lpl).to_be_hidden()
        expect(page.locator('#directory-count')).to_have_text('1 departure airport')
        search.fill('missing')
        expect(page.locator('#directory-count')).to_have_text('No matching airports.')
        search.clear()
        expect(lpl.locator('li:visible')).to_have_count(2)
        expect(page.locator('[data-origin][open]')).to_have_count(1)
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        page.goto(base)
        page.locator('#origin-picker summary').click()
        page.get_by_label('Liverpool', exact=True).check()
        page.locator('#origin-done').click()
        page.locator('#find-routes').click()
        page.locator('#more-filters').click()
        for name in ('hub', 'safety', 'layover', 'route'):
            expect(page.locator('#filter-' + name)).to_be_hidden()
        expect(page.locator('#filter-window')).to_be_visible()
        page.locator('#filter-text').fill('W701')
        expect(page.locator('#outbound-visible')).to_have_text('2')
        page.close()
