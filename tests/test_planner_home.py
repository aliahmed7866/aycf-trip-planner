"""Planner home behavior: real browser forms, responsive navigation and setup states."""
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
            default_start='2026-11-28', default_return='2026-11-30')

    app.add_url_rule('/multi-scan', 'multi_search.scan', lambda: jsonify(request.form.to_dict(flat=False)), methods=['POST'])
    app.add_url_rule('/run-scan', 'run_morning_now', lambda: jsonify(request.form.to_dict()), methods=['POST'])
    for path, endpoint in [('/short-trips', 'short_trips.page'), ('/feeder-trips', 'feeders.page'),
                           ('/flights', 'all_flights'), ('/watches', 'watches.watchlist'),
                           ('/settings', 'scan_settings.page'), ('/system', 'system_health.page'),
                           ('/stability', 'stability.page')]:
        app.add_url_rule(path, endpoint, lambda: render_template('base.html'))
    app.add_url_rule('/service-worker.js', 'service_worker', lambda: app.send_static_file('service-worker.js'))
    return app


@pytest.fixture
def home_server(home_app):
    server = make_server('127.0.0.1', 0, home_app)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}'
    finally:
        server.shutdown()
        thread.join(timeout=5)


@pytest.fixture
def browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        yield browser
        browser.close()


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
            expect(page.get_by_role('link', name='Set up Wizz', exact=False)).to_have_attribute('href', '/system')
    else:
        expect(search).to_be_enabled()
        refresh = page.get_by_role('button', name='Refresh scan', exact=False)
        if state == 'disconnected':
            expect(refresh).to_be_disabled()
            expect(page.get_by_role('link', name='Open Wizz setup', exact=False)).to_have_attribute('href', '/system')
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
