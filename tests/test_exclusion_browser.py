"""Real Chromium checks, run by the dedicated browser-tests CI job."""
import os
from pathlib import Path
import threading

import pandas as pd
import pytest
from flask import Flask, request
from werkzeug.serving import make_server

playwright = pytest.importorskip("playwright.sync_api")

from scan_scope import load_scope, save_scope
import scan_settings


@pytest.fixture
def settings_server(tmp_path, monkeypatch):
    monkeypatch.setenv("AYCF_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setattr(scan_settings, "scan_scope_with_preferences", lambda scope: dict(
        scope, preferred_destinations=["Kutaisi"], watch_routes=[("London Luton", "Budapest")]))
    save_scope(["Liverpool", "London Luton", "London Gatwick"], "all", [], ["Budapest", "Rome"],
               excluded_airports=["KUT"], excluded_countries=[], excluded_routes=[])
    root = Path(__file__).resolve().parents[1]
    app = Flask(__name__, template_folder=str(root / "templates"), static_folder=str(root / "static"))
    app.secret_key = "local-browser-test-only"
    app.add_url_rule("/", "index", lambda: "planner")
    app.add_url_rule("/flights", "all_flights", lambda: "flights")
    app.jinja_env.globals["csrf_token"] = lambda: "browser-test"
    pairs = [("London", "Budapest"), ("Budapest", "Kutaisi"), ("Kutaisi", "London"), ("Liverpool", "Rome")]
    frame = pd.DataFrame([{"availability_start": "2026-09-09T00:00:00", "availability_end": "2026-09-10T23:59:59"}])
    app.register_blueprint(scan_settings.create_scan_settings_blueprint(
        lambda: (frame, pairs, [], [], ""), lambda: request.form.get("csrf_token") == "browser-test"))
    server = make_server("127.0.0.1", 0, app)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/settings/scan-exclusions"
    finally:
        server.shutdown()
        thread.join(timeout=5)


@pytest.mark.parametrize("width", [390, 1280])
def test_unified_coverage_controls_and_alphabetical_airports(settings_server, width):
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        page = browser.new_page(viewport={'width': width, 'height': 844})
        try:
            page.goto(settings_server)
            page.locator('[name="scope_origins"][value="London Gatwick"]').uncheck()
            page.get_by_text('Destination coverage and main hubs', exact=True).click()
            page.get_by_text('Main hubs (A–Z)', exact=True).click()
            page.locator('[name="connection_hubs"][value="Rome"]').uncheck()
            names = page.locator('[name="connection_airports"]').evaluate_all('(items) => items.map(x => x.value)')
            from station_resolver import normalize_name
            assert names == sorted(names, key=normalize_name)
            page.locator('#save-exclusions').click()
            playwright.expect(page.locator('#exclusion-dirty')).to_have_text('Showing saved settings.')
            saved = load_scope()
            assert saved['origins'] == ['Liverpool', 'London Luton']
            assert saved['connection_hubs'] == ['Budapest']
            assert saved['excluded_airports'] == ['Kutaisi']
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        finally:
            browser.close()


@pytest.mark.parametrize("width", [390, 1280])
def test_connection_controls_preview_save_and_restore(settings_server, width):
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        page = browser.new_page(viewport={'width': width, 'height': 844})
        try:
            page.goto(settings_server)
            expect = playwright.expect
            page.get_by_text('Choose connection airports', exact=True).click()
            airport = page.locator('[name="connection_airports"][value="Kutaisi"]')
            airport.check()
            expect(page.locator('#exclusion-dirty')).to_have_text('Unsaved changes.')
            expect(page.locator('#connection-preview')).to_contain_text('Extra coverage · 0 checks')
            budget = page.locator('[name="connection_budget"]')
            budget.fill('0')
            expect(page.locator('#connection-preview')).to_contain_text('Extra coverage · 0 checks')
            budget.fill('6')
            expect(page.locator('#connection-preview')).to_contain_text('Extra coverage · 0 checks')
            page.locator('#save-exclusions').click()
            expect(page.locator('#exclusion-dirty')).to_have_text('Showing saved settings.')
            expect(airport).to_be_checked()
            expect(budget).to_have_value('6')
            assert load_scope()['connection_airports'] == ['Kutaisi']
            assert load_scope()['connection_budget'] == 6
            note = page.locator('[data-connection-row]').filter(has=airport).locator('[data-connection-note]')
            expect(note).to_contain_text('Excluded by airport or city')
            expect(page.locator('#places-list')).not_to_have_attribute('open', '')
            page.locator('#places-list > summary').click()
            page.locator('[data-country-group][data-country="Georgia"] > summary').click()
            page.locator('[name="excluded_airports"][value="Kutaisi"]').uncheck()
            expect(note).to_have_text('')
            page.locator('#save-exclusions').click()
            expect(page.locator('#exclusion-dirty')).to_have_text('Showing saved settings.')
            assert 'Kutaisi' not in load_scope()['excluded_airports']
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        finally:
            browser.close()


@pytest.mark.parametrize("width", [390, 1280])
def test_country_airport_route_save_and_restore(settings_server, width):
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        page = browser.new_page(viewport={"width": width, "height": 844})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        try:
            page.goto(settings_server, wait_until="domcontentloaded")
            expect = playwright.expect
            expect(page.locator("#exclusion-preview")).to_contain_text("2 days")
            page.locator("#exclusion-search").fill("KUT")
            expect(page.locator('[data-airport-row]:visible')).to_have_count(1)
            kutaisi = page.locator('[name="excluded_airports"][value="Kutaisi"]')
            expect(kutaisi).to_be_checked()
            page.locator("#exclusion-search").clear()
            expect(page.locator("#places-list")).not_to_have_attribute("open", "")
            page.locator("#show-excluded-only").check()
            expect(kutaisi).to_be_visible()
            page.locator("#exclusion-search").fill("KUT")
            expect(page.locator("#exclusion-dirty")).to_have_text("Showing saved settings.")
            page.locator("#show-excluded-only").uncheck()
            kutaisi.uncheck()
            page.locator("#exclusion-search").fill("Italy")
            italy = page.locator('[name="excluded_countries"][value="Italy"]')
            italy.check()
            expect(page.locator('[data-airport-row][data-key="rome"]')).to_contain_text("Excluded by country")
            expect(page.locator("#exclusion-preview")).to_contain_text("2 days")
            page.locator("#save-exclusions").click()
            expect(page.locator("#exclusion-dirty")).to_have_text("Showing saved settings.")
            expect(italy).to_be_checked()
            assert load_scope()["excluded_countries"] == ["Italy"]
            assert load_scope()["excluded_airports"] == []
            page.get_by_text("Individual routes", exact=False).first.click()
            page.locator("#route-exclusion-search").fill("LTN Budapest")
            expect(page.locator('[data-route-row]:visible')).to_have_count(1)
            page.locator('[data-route-row]:visible input').check()
            expect(page.locator("#exclusion-conflicts")).to_contain_text("1 watch paused")
            page.locator("#save-exclusions").click()
            expect(page.locator("#exclusion-dirty")).to_have_text("Showing saved settings.")
            assert len(load_scope()["excluded_routes"]) == 1
            # Capture the real responsive layout, including inherited states.
            artifacts = Path(os.environ.get("BROWSER_ARTIFACT_DIR", "/tmp/aycf-browser"))
            artifacts.mkdir(parents=True, exist_ok=True)
            page.screenshot(path=str(artifacts / f"exclusions-{width}.png"), full_page=True)
            assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
            page.locator("#clear-exclusions").click()
            page.locator("#save-exclusions").click()
            expect(page.locator("#exclusion-dirty")).to_have_text("Showing saved settings.")
            assert all(not load_scope()[key] for key in ("excluded_airports", "excluded_countries", "excluded_routes"))
            assert not errors
        finally:
            browser.close()


def test_stale_save_preserves_unsaved_choices_in_browser(settings_server):
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        page = browser.new_page()
        try:
            page.goto(settings_server, wait_until="domcontentloaded")
            page.locator("#exclusion-search").fill("Italy")
            italy = page.locator('[name="excluded_countries"][value="Italy"]')
            italy.check()
            # Another tab changes the saved exclusions after this form loaded.
            save_scope(["Liverpool"], "all", [], [], excluded_countries=["Georgia"])
            page.locator("#save-exclusions").click()
            playwright.expect(page.locator("#exclusion-save-error")).to_contain_text("another tab")
            playwright.expect(italy).to_be_checked()
            playwright.expect(page.locator("#save-exclusions")).to_be_enabled()
            assert load_scope()["excluded_countries"] == ["Georgia"]
        finally:
            browser.close()


@pytest.mark.parametrize('width', [390, 1280])
def test_hub_controls_stay_readable_during_updates_and_status_failure(tmp_path, monkeypatch, width):
    from termux import admin_hub as hub
    monkeypatch.setattr(hub, 'HOME', tmp_path)
    apps = [
        {'id': 'aycf', 'name': 'AYCF Trip Planner', 'icon': '✈', 'state': 'running',
         'description': 'Flights and journeys', 'health_text': 'HTTP 200', 'service_text': 'Running',
         'available': True, 'update_ready': True, 'update_branch': 'deploy/termux',
         'update_status': {'state': 'running', 'message': 'Pulling latest changes…'},
         'actions': [{'id': 'scan', 'label': 'Run morning scan'}]},
        {'id': 'mediahub', 'name': 'Media Hub', 'state': 'unavailable',
         'description': 'Save video and audio', 'health_text': 'Status unavailable',
         'service_text': 'Service supervisor timed out', 'available': True, 'update_status': {}},
    ]
    monkeypatch.setattr(hub, '_load_registry', lambda: apps)
    monkeypatch.setattr(hub, 'app_status', lambda app: app)
    server = make_server('127.0.0.1', 0, hub.create_app())
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch()
            page = browser.new_page(viewport={'width': width, 'height': 844})
            response = page.goto(f'http://127.0.0.1:{server.server_port}/manage')
            assert response.headers['cache-control'] == 'no-store'
            cards = page.locator('article.manage-card')
            playwright.expect(cards).to_have_count(2)
            for name in ('Start', 'Stop', 'Restart', 'Updating…', 'Run morning scan'):
                playwright.expect(cards.nth(0).get_by_role('button', name=name, exact=True)).to_be_disabled()
            playwright.expect(cards.nth(1).locator('.badge').get_by_text('Status unavailable', exact=True)).to_be_visible()
            start = cards.nth(1).get_by_role('button', name='Start', exact=True)
            waiting = cards.nth(1).get_by_text('Controls will return when AYCF Trip Planner finishes updating.')
            playwright.expect(waiting).to_be_visible()
            playwright.expect(start).to_be_disabled()
            playwright.expect(page.locator('#restart-running')).to_be_disabled()
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            # The other app can be started as soon as the update ends, even
            # when its own status check still times out.
            apps[0]['update_status'] = {'state': 'success', 'message': 'Update installed.'}
            page.locator('#refresh-status').click()
            playwright.expect(start).to_be_enabled()
            playwright.expect(page.locator('#restart-running')).to_be_enabled()
            playwright.expect(waiting).to_have_count(0)
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            artifact_dir = os.environ.get('BROWSER_ARTIFACT_DIR')
            if artifact_dir:
                Path(artifact_dir).mkdir(parents=True, exist_ok=True)
                page.screenshot(path=str(Path(artifact_dir) / f'hub-manage-{width}.png'), full_page=True)
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)


@pytest.mark.parametrize('width', [390, 1280])
def test_hub_launcher_search_navigation_and_no_embedded_places(tmp_path, monkeypatch, width):
    from termux import admin_hub as hub
    monkeypatch.setattr(hub, 'HOME', tmp_path)
    apps=[]
    for app_id, name, port in [('aycf','AYCF Trip Planner',8080),('sunscape','Sunscape',8081),('expenses','Pocketwise',8082),('mediahub','Media Hub',8083),('places','Places',8084)]:
        apps.append({'id':app_id,'name':name,'port':port,'state':'running','open_url':f'http://127.0.0.1:{port}',
                     'description':'Your personal tools, ready when you need them.', 'update_status':{},
                     'health_text':'HTTP 200','service_text':'Running','available':True})
    monkeypatch.setattr(hub, '_load_registry', lambda:apps)
    monkeypatch.setattr(hub, 'app_status', lambda app:app)
    server=make_server('127.0.0.1',0,hub.create_app())
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser=runtime.chromium.launch()
            page=browser.new_page(viewport={'width':width,'height':844})
            page.goto(f'http://127.0.0.1:{server.server_port}/')
            playwright.expect(page.locator('article.app-tile')).to_have_count(5)
            playwright.expect(page.get_by_role('link',name='Open Places',exact=True)).to_have_attribute('href','http://127.0.0.1:8084')
            assert page.locator('a[href*="8080/places"]').count()==0
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            artifacts=os.environ.get('BROWSER_ARTIFACT_DIR')
            if artifacts:
                Path(artifacts).mkdir(parents=True,exist_ok=True)
                page.screenshot(path=str(Path(artifacts)/f'hub-apps-{width}.png'),full_page=True)
            page.get_by_role('searchbox',name='Find an app').fill('places')
            playwright.expect(page.locator('article.app-tile:visible')).to_have_count(1)
            page.get_by_role('searchbox',name='Find an app').fill('unmatched')
            playwright.expect(page.get_by_text('No apps match your search.')).to_be_visible()
            page.get_by_role('navigation',name='Hub navigation').get_by_role('link',name='Manage',exact=True).click()
            playwright.expect(page.get_by_role('heading',name='Health & controls.')).to_be_visible()
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            browser.close()
    finally:
        server.shutdown();thread.join(timeout=5)


def test_pending_bar_tracks_reverted_changes_and_saves_without_scrolling(settings_server):
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        page = browser.new_page(viewport={"width": 390, "height": 844})
        page.goto(settings_server)
        bar = page.locator("#scan-changes")
        liverpool = page.locator('[name="scope_origins"][value="Liverpool"]')
        playwright.expect(bar).to_be_hidden()
        liverpool.uncheck()
        playwright.expect(bar).to_contain_text("1 change")
        playwright.expect(bar).to_contain_text("requests")
        playwright.expect(bar).to_contain_text("conflict")
        liverpool.check()
        playwright.expect(bar).to_be_hidden()
        liverpool.uncheck()
        page.locator("#exclusion-search").focus()
        page.set_viewport_size({"width": 390, "height": 400})
        page.set_viewport_size({"width": 390, "height": 844})
        playwright.expect(bar).to_be_in_viewport()
        assert bar.bounding_box()["y"] + bar.bounding_box()["height"] <= page.locator(".bottom-nav").bounding_box()["y"]
        bar.get_by_role("link").click()
        playwright.expect(page.locator("#exclusion-conflicts")).to_be_in_viewport()
        with page.expect_navigation():
            bar.get_by_role("button", name="Save scan settings").click()
        playwright.expect(bar).to_be_hidden()
        assert "Liverpool" not in load_scope()["origins"]
        browser.close()


def test_phone_text_zoom_setup_and_history_labels(tmp_path, monkeypatch):
    from datetime import date, datetime, time, timedelta
    from app import create_app
    from cache_db import ScanCacheDB
    from scanner import Flight
    import stability_blueprint as history
    import watch_blueprint
    from termux import health_ui

    monkeypatch.setenv("AYCF_CACHE_DIR", str(tmp_path))
    monkeypatch.setenv("AYCF_WATCH_DB", str(tmp_path / "watches.sqlite3"))
    monkeypatch.setattr(health_ui, "STATE_DIR", tmp_path)
    monkeypatch.setattr(health_ui, "LOG_DIR", tmp_path)
    status = {}
    monkeypatch.setattr(health_ui, "_json_file", lambda name: status if name.startswith("wizz") else {})
    monkeypatch.setattr(watch_blueprint, "notification_status", lambda: dict(ok=False, detail="Alerts are off"))
    monkeypatch.setattr(history, "snapshot_latest_run", lambda db: None)
    monkeypatch.setattr(history, "_cache", lambda: dict(rows=[
        dict(origin="Liverpool", destination="Budapest", archive_score=90, availability_rate=None,
             recent_30d=90, trend="steady")
    ], stats=dict(snapshots=1, flights=1), external=dict(snapshot_days=1, routes=1)))
    monkeypatch.setattr(history, "recommend_trips", lambda *a, **kw: [])
    direct = tmp_path / "direct-data"
    direct.mkdir()
    (direct / "routes.csv").write_text("departure_from,departure_to,data_generated\n"
                                       f"Liverpool,Budapest,{date.today()}T07:00:00\n")
    app = create_app(local_catalogue=True)
    db = ScanCacheDB()
    app.register_blueprint(health_ui.bp)
    app.register_blueprint(history.bp)
    app.register_blueprint(watch_blueprint.create_watch_blueprint(db))
    app.test_client().get("/")
    day = date.today() + timedelta(days=1)
    departure = datetime.combine(day, time(12))
    db.replace_route_check(db.latest_pdf_run()["run_id"], "Liverpool", "Budapest", day, [
        Flight("Liverpool", "Budapest", "W6123", departure, departure + timedelta(hours=3), "12:00", "15:00")
    ])
    server = make_server("127.0.0.1", 0, app)
    base = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as runtime:
            browser = runtime.chromium.launch()
            page = browser.new_page(viewport={"width": 390, "height": 844})
            expect = playwright.expect
            page.goto(base + "/system#wizz-login")
            expect(page.get_by_label("Email or username")).to_be_in_viewport()
            expect(page.get_by_role("button", name="Use signed-in Chrome session")).to_be_visible()
            expect(page.get_by_role("button", name="Check saved sign-in")).to_be_hidden()
            status.update(ok=True, state="verified")
            page.reload()
            expect(page.get_by_role("button", name="Run first scan")).to_be_visible()
            expect(page.locator("#scan-recovery")).not_to_have_attribute("open", "")
            page.locator("#scan-recovery > summary").click()
            expect(page.get_by_role("button", name="Retry stuck checks")).to_be_visible()
            page.locator(".log-viewer summary").first.click()
            expect(page.locator("[data-download-log]").first).to_be_hidden()
            status.update(ok=False, state="expired")
            page.reload()
            expect(page.get_by_role("button", name="Check saved sign-in")).to_be_visible()
            page.goto(base + "/stability")
            expect(page.get_by_role("searchbox", name="Search routes")).to_be_visible()
            for field in ("Origin", "Destination", "Sort"):
                expect(page.get_by_role("combobox", name=field, exact=True)).to_be_visible()
            expect(page.locator("#history-coverage")).not_to_have_attribute("open", "")
            row = page.locator(".history-rows tbody tr").first
            expect(row).to_have_css("display", "grid")
            expect(row.locator('[data-label="Recent 30 days"]')).to_have_text("90%")
            page.set_viewport_size({"width": 1280, "height": 844})
            expect(row).to_have_css("display", "table-row")
            page.set_viewport_size({"width": 390, "height": 844})
            page.get_by_role("link", name="Recommended trips").click()
            for field in ("Starting airport", "Journey type", "Plan by", "Season"):
                expect(page.get_by_role("combobox", name=field, exact=True)).to_be_visible()
            expect(page.locator("#recommend-month")).to_be_hidden()
            page.get_by_label("Plan by").select_option("month")
            expect(page.get_by_role("combobox", name="Month", exact=True)).to_be_visible()
            expect(page.locator("#recommend-season")).to_be_hidden()
            for path in ("/flights", "/short-trips", "/watches", "/settings/scan-exclusions", "/system#wizz-login"):
                assert page.goto(base + path).ok
                if path == "/flights":
                    expect(page.locator(".flight-card")).to_have_count(1)
                    page.locator("#flight-filters summary").click()
                if path in ("/short-trips", "/watches"):
                    page.locator("main details").evaluate_all("els => els.forEach(e => e.open = true)")
                page.add_style_tag(content=":root { font-size: 200% !important }")
                page.evaluate("document.fonts.ready")
                for width in (320, 360, 390):
                    page.set_viewport_size({"width": width, "height": 800})
                    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), (path, width)
                    assert page.evaluate("""() => {
                        const label = document.querySelector('.scene-caption');
                        return !label?.getClientRects().length || label.getBoundingClientRect().top >=
                            document.querySelector('.postcard h1').getBoundingClientRect().bottom;
                    }"""), (path, width)
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)
