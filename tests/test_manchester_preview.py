"""The home shortcut uses only current Manchester prices and no Wizz lookup."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

from flask import Flask, render_template

from feeder_blueprint import create_feeder_blueprint
from feeder_store import FeederStore
from manchester_preview import cached_preview, flight_id
from navigation import navigation_context
from short_trips import UK_ZONE


def quote(now, departure, price, source='Ryanair'):
    return dict(origin='MAN', destination='BUD', airline='Ryanair', flight_number='FR123',
                departure=departure.isoformat(), arrival=(departure + timedelta(hours=2)).isoformat(),
                observed_at=now.isoformat(), price_gbp=price, source=source)


def test_preview_uses_uk_dates_current_price_and_full_four_day_window(tmp_path):
    now = datetime(2026, 7, 9, 23, 15, tzinfo=timezone.utc)  # Friday 10 July in Manchester
    run = dict(departure_start='2026-07-10', departure_end='2026-07-13')
    store = FeederStore(tmp_path / 'fares.sqlite3')
    with store._connection() as db:
        for item in [
            quote(now, now - timedelta(minutes=5), '1.00'),
            quote(now - timedelta(hours=7), now + timedelta(hours=8), '2.00'),
            quote(now, now + timedelta(days=4), '3.00'),
            quote(now - timedelta(minutes=30), now + timedelta(days=3), '4.00'),
            quote(now, now + timedelta(days=3), '42.00', 'Manually checked'),
        ]:
            store._put_offer(db, item)
    assert cached_preview(store, run, now=now) == dict(
        hub='BUD', price='42.00', time='Mon 13 Jul · 00:15', over_budget=True,
        flight=flight_id(quote(now, now + timedelta(days=3), '42.00')), day='2026-07-13', destination=None)
    assert cached_preview(store, run, now=now + timedelta(hours=7)) is None
    assert cached_preview(store, dict(run, departure_end='2026-07-09'), now=now) is None


def test_shortcut_renders_fare_only_and_keeps_search_available_during_store_failure(tmp_path):
    store = FeederStore(tmp_path / 'fares.sqlite3')
    now = datetime.now(timezone.utc)
    today = now.astimezone(UK_ZONE).date().isoformat()
    store.save_offer(quote(now, now + timedelta(days=1), '26.50'))
    app = Flask(__name__, template_folder=str(Path(__file__).resolve().parents[1] / 'templates'))
    app.context_processor(navigation_context)
    app.jinja_env.globals['csrf_token'] = lambda: 'token'
    scope = Mock(side_effect=AssertionError('The preview must not replay the scan'))
    app.register_blueprint(create_feeder_blueprint(scope, object(), lambda: False, store))
    for endpoint in ['index', 'scan', 'run_morning_now', 'scan_settings.page']:
        app.add_url_rule('/' + endpoint, endpoint, lambda: '')
    ctx = dict(scope={'origins': ['Liverpool']}, usable=True, pairs=[],
               run=dict(departure_start=today, departure_end=today))
    with app.test_request_context('/index'):
        html = render_template('index.html', scope_ctx=ctx, cache_stats={})
        assert '£26.50 · MAN → BUD' in html and 'First flight only' in html
        with store._connection() as db:
            db.execute("UPDATE offers SET payload='invalid json'")
        html = render_template('index.html', scope_ctx=ctx, cache_stats={})
        assert 'See Manchester fares' in html and 'Find routes' in html and '£26.50' not in html
    scope.assert_not_called()
    assert store.usage()['usage_24h'] == 0
