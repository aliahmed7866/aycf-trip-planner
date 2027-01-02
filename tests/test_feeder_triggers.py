"""Automatic fares must follow the installed worker and current saved scope."""
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
from unittest.mock import Mock, patch

import pytest
import requests

from cache_db import ScanCacheDB
from termux import automated_morning, feeder_refresh
from termux.env_loader import load_termux_env
from termux.run_state import process_lock

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    # The loader writes os.environ directly, so restore newly loaded keys too.
    with patch.dict(os.environ):
        for name in tuple(os.environ):
            if name.startswith('AYCF_'):
                monkeypatch.delenv(name)
        paths = {name: tmp_path / name for name in ('config', 'state', 'cache')}
        for path in paths.values():
            path.mkdir()
        for name, value in paths.items():
            monkeypatch.setenv('AYCF_' + name.upper() + '_DIR', str(value))
        # None of these trigger tests may consume a provider request or fetch a PDF.
        network = Mock(side_effect=AssertionError('Unexpected external request'))
        monkeypatch.setattr(requests.sessions.Session, 'request', network)
        yield paths
        network.assert_not_called()


def saved_scan(paths):
    directory = paths['cache'] / 'direct-data'
    directory.mkdir()
    (directory / 'current.csv').write_text(
        'departure_from,departure_to,data_generated,availability_start,availability_end\n'
        'Liverpool,Budapest,2026-09-16T06:00:00,2026-09-16,2026-09-19\n'
        'Budapest,Kutaisi,2026-09-16T06:00:00,2026-09-16,2026-09-19\n',
        encoding='utf-8',
    )
    (paths['config'] / 'scan_scope.json').write_text(json.dumps({
        'origins': ['Liverpool'], 'destination_mode': 'all',
        'connection_hubs': ['Budapest'], 'connection_budget': 0,
    }))
    # Resolve the identity from the real local catalogue, then persist that scan.
    probe = Mock()
    probe.get_pdf_run.return_value = {'scanned_at': '2026-09-16T07:00:00'}
    ctx = feeder_refresh.local_scope_context(probe)
    assert ctx is not None
    db = ScanCacheDB(str(paths['state'] / 'custom-aycf.sqlite3'))
    db.upsert_pdf_run(ctx['run_id'], '2026-09-16T06:00:00', '2026-09-16', '2026-09-19', 2)
    db.mark_pdf_scanned(ctx['run_id'])
    return db, ctx


def test_worker_loads_private_env_and_uses_custom_database(isolated, monkeypatch, capsys):
    import feeder_automation
    import feeder_trips
    from watch_service import add_watch
    add_watch('Budapest', 'Kutaisi', any_date=True)
    db, ctx = saved_scan(isolated)
    for name in ('AYCF_STATE_DIR', 'AYCF_CACHE_DIR', 'AYCF_TERMUX_DB_PATH', 'AYCF_SERPAPI_KEY'):
        monkeypatch.delenv(name, raising=False)
    key = 'example-private-test-token'
    values = {'AYCF_STATE_DIR': isolated['state'], 'AYCF_CACHE_DIR': isolated['cache'],
              'AYCF_TERMUX_DB_PATH': db.path, 'AYCF_SERPAPI_KEY': key}
    (isolated['config'] / 'env').write_text(''.join(
        f'export {name}={shlex.quote(str(value))}\n' for name, value in values.items()))
    report = {'opportunities': [], 'scan_partial': False}
    opportunities = Mock(return_value=report)
    automatic = Mock(return_value={'state': 'idle'})
    monkeypatch.setattr(feeder_trips, 'feeder_opportunities', opportunities)
    monkeypatch.setattr(feeder_automation, 'run_auto_checks', automatic)

    assert feeder_refresh.run() == {'state': 'idle'}
    called_db, called_id, scope = opportunities.call_args.args
    assert Path(called_db.path) == Path(db.path)
    assert called_id == ctx['run_id']
    assert scope['origins'] == ['Liverpool']
    assert scope['watch_routes'] == [('Budapest', 'Kutaisi')]
    store, used_report, supplied_key = automatic.call_args.args
    assert store.path == isolated['state'] / 'feeder_quotes.sqlite3'
    assert used_report is report and supplied_key == key
    assert key not in capsys.readouterr().out


@pytest.mark.parametrize('missing', ['key', 'database', 'catalogue'])
def test_worker_missing_inputs_never_search_or_download(isolated, monkeypatch, missing):
    import feeder_automation
    automatic = Mock()
    monkeypatch.setattr(feeder_automation, 'run_auto_checks', automatic)
    if missing != 'key':
        monkeypatch.setenv('AYCF_SERPAPI_KEY', 'example-test-key')
    if missing == 'catalogue':
        path = isolated['state'] / 'aycf.sqlite3'
        ScanCacheDB(str(path))
    result = feeder_refresh.run()
    assert result['state'] == 'waiting'
    automatic.assert_not_called()
    assert not (isolated['cache'] / 'direct-data').exists()


def test_current_catalogue_ignores_newer_unrelated_database_run(isolated):
    db, ctx = saved_scan(isolated)
    db.upsert_pdf_run('unrelated-latest', '2026-09-17T06:00:00', '2026-09-17', '2026-09-20', 99)
    db.mark_pdf_scanned('unrelated-latest')
    assert feeder_refresh.local_scope_context(db)['run_id'] == ctx['run_id']


@pytest.mark.parametrize('change', ['preferences', 'expected_run'])
def test_old_scope_or_scan_hook_cannot_spend_fare_requests(isolated, monkeypatch, change):
    import feeder_automation
    db, ctx = saved_scan(isolated)
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'example-test-key')
    monkeypatch.setenv('AYCF_TERMUX_DB_PATH', db.path)
    automatic = Mock()
    monkeypatch.setattr(feeder_automation, 'run_auto_checks', automatic)
    expected = ctx['run_id']
    if change == 'preferences':
        (isolated['config'] / 'recommendation_preferences.json').write_text(
            json.dumps({'destinations': ['Kutaisi']}))
    else:
        expected = 'previous-scan'
    assert feeder_refresh.run(expected_run_id=expected)['state'] == 'waiting'
    automatic.assert_not_called()


def test_active_scan_lock_blocks_worker_before_catalogue_or_fare_work(isolated, monkeypatch):
    db, _ = saved_scan(isolated)
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'example-test-key')
    monkeypatch.setenv('AYCF_TERMUX_DB_PATH', db.path)
    context = Mock(side_effect=AssertionError('Active scans must be left alone'))
    monkeypatch.setattr(feeder_refresh, 'local_scope_context', context)
    with process_lock(isolated['state'] / 'scan.lock') as acquired:
        assert acquired
        assert feeder_refresh.run()['state'] == 'scan_busy'
    context.assert_not_called()


@pytest.mark.parametrize('state', ['complete', 'already_current', 'partial'])
@pytest.mark.parametrize('fare_error', [False, True])
def test_post_scan_hook_preserves_outcome_and_passes_owned_lock(monkeypatch, state, fare_error, capsys):
    result = {'ok': state != 'partial', 'pdf_run_id': 'just-scanned'}
    if state == 'partial':
        result.update(state='partial', reason='One check pending', unknown_checks=1)
    elif state == 'already_current':
        result.update(state='already_current', skipped=True)
    original = dict(result)
    monkeypatch.setattr(automated_morning, 'single_scan_lock', lambda: nullcontext(True))
    monkeypatch.setattr(automated_morning, '_run_once', lambda **kwargs: result)
    for method in ('_snapshot_history_after_scan', '_refresh_stability_after_scan', '_check_watches_after_scan'):
        monkeypatch.setattr(automated_morning, method, lambda: {})
    status = Mock()
    monkeypatch.setattr(automated_morning, 'write_status', status)
    refresh = Mock(return_value={'state': 'checked'})
    if fare_error:
        refresh.side_effect = RuntimeError('private-provider-exception')
    monkeypatch.setattr(feeder_refresh, 'run', refresh)

    returned = automated_morning.run()
    refresh.assert_called_once_with(scan_lock_owned=True, expected_run_id='just-scanned')
    assert all(returned[name] == value for name, value in original.items())
    assert returned['feeders']['state'] == ('error' if fare_error else 'checked')
    assert status.call_args.args[0] == ('partial' if state == 'partial' else 'complete')
    assert 'private-provider-exception' not in capsys.readouterr().out


@pytest.mark.parametrize('state', ['wizz_authentication_required', 'wizz_service_unavailable',
                                   'request_rejected', 'already_running'])
def test_failed_or_duplicate_scan_does_not_call_post_scan_fare_hook(monkeypatch, state):
    result = {'ok': False, 'state': state, 'pdf_run_id': 'old-run'}
    monkeypatch.setattr(automated_morning, 'single_scan_lock', lambda: nullcontext(True))
    monkeypatch.setattr(automated_morning, '_run_once', lambda **kwargs: result)
    monkeypatch.setattr(automated_morning, 'write_status', Mock())
    refresh = Mock()
    monkeypatch.setattr(feeder_refresh, 'run', refresh)
    assert automated_morning.run() is result
    refresh.assert_not_called()


@pytest.mark.parametrize('supervisor_rc', [0, 23])
def test_existing_gate_runs_fares_with_private_env_after_supervisor(tmp_path, supervisor_rc):
    root = tmp_path / 'custom-checkout'
    (root / 'termux').mkdir(parents=True)
    shutil.copyfile(ROOT / 'termux/morning-gate.sh', root / 'termux/morning-gate.sh')
    config = tmp_path / 'config'
    config.mkdir()
    (config / 'env').write_text("export AYCF_SERPAPI_KEY='example-not-a-real-key'\n")
    binary = tmp_path / 'bin'
    binary.mkdir()
    stub = binary / 'python'
    stub.write_text('#!/bin/sh\n'
                    'printf "%s|%s|%s\\n" "$PWD" "$1" "${AYCF_SERPAPI_KEY:+configured}" >> "$AYCF_TEST_CAPTURE"\n'
                    'if [ "$1" = termux/supervisor.py ]; then exit "$AYCF_TEST_SUPERVISOR_RC"; fi\n')
    stub.chmod(0o700)
    wake = binary / 'termux-wake-lock'
    wake.write_text('#!/bin/sh\nexit 0\n')
    wake.chmod(0o700)
    capture = tmp_path / 'calls'
    env = {name: value for name, value in os.environ.items() if not name.startswith('AYCF_')}
    env.update(PATH=str(binary) + ':' + os.environ['PATH'], AYCF_CONFIG_DIR=str(config),
               AYCF_STATE_DIR=str(tmp_path / 'state'), AYCF_TEST_CAPTURE=str(capture),
               AYCF_TEST_SUPERVISOR_RC=str(supervisor_rc))
    process = subprocess.run(['bash', str(root / 'termux/morning-gate.sh')], env=env, capture_output=True, text=True)
    assert process.returncode == supervisor_rc
    assert capture.read_text().splitlines() == [
        f'{root}|termux/supervisor.py|configured', f'{root}|termux/feeder_refresh.py|configured']
    assert 'example-not-a-real-key' not in process.stdout + process.stderr


@pytest.mark.parametrize('explicit', [False, True])
def test_private_env_last_saved_key_wins_without_replacing_explicit_value(isolated, monkeypatch, explicit):
    old, updated, inherited = 'example-previous', 'example-updated', 'example-inherited'
    env_file = isolated['config'] / 'env'
    env_file.write_text(f"export AYCF_SERPAPI_KEY='{old}'\nexport AYCF_SERPAPI_KEY='{updated}'\n")
    if explicit:
        monkeypatch.setenv('AYCF_SERPAPI_KEY', inherited)
    load_termux_env()
    assert os.environ['AYCF_SERPAPI_KEY'] == (inherited if explicit else updated)


@pytest.fixture
def current_scan(isolated, monkeypatch):
    import feeder_trips
    import feeder_free_store
    db, ctx = saved_scan(isolated)
    now = datetime(2026, 11, 29, tzinfo=timezone.utc)
    days = [(now.date() + timedelta(days=i)).isoformat() for i in range(4)]
    db.upsert_pdf_run(ctx['run_id'], now.isoformat(), days[0], days[-1], 2)
    monkeypatch.setenv('AYCF_TERMUX_DB_PATH', db.path)
    utc_now = feeder_free_store._utc_now
    monkeypatch.setattr(feeder_free_store, '_utc_now', lambda value=None: utc_now(now if value is None else value))
    monkeypatch.setattr(feeder_trips, '_now', lambda value=None: value or now)
    return db, ctx['run_id'], days, now


def test_keyless_background_checks_start_without_setup_and_respect_pause(current_scan, monkeypatch):
    from feeder_store import FeederStore
    from feeder_free_store import FreeFareFeed
    import feeder_automation
    import feeder_free_store
    db, run_id, days, _ = current_scan
    quotes = Path(db.path).with_name('feeder_quotes.sqlite3')
    assert not quotes.exists()
    provider = Mock(return_value={'offers': []})
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', provider)
    monkeypatch.setattr(feeder_automation, 'run_auto_checks', lambda *a, **kw: pytest.fail('Missing key'))
    result = feeder_refresh.run(scan_lock_owned=True, expected_run_id=run_id)
    assert result['state'] == 'complete'
    assert result['checked_dates'] == days and result['connections'] == 0
    assert [call.args[0] for call in provider.call_args_list] == days
    assert quotes.exists()
    assert feeder_refresh.run()['state'] == 'ready'
    FreeFareFeed(FeederStore(quotes)).set_enabled(False)
    assert feeder_refresh.run()['state'] == 'paused'
    assert provider.call_count == 4


@pytest.mark.parametrize('state', ['error', 'blocked', 'paused'])
def test_keyless_background_failure_or_pause_is_reported(current_scan, monkeypatch, state):
    from feeder_free_store import FreeFareFeed
    monkeypatch.setattr(FreeFareFeed, 'check_dates', lambda *a, **kw: [
        {'state':state,'message':'Free source stopped'}])
    result = feeder_refresh.run()
    assert result['state'] == state and result['message'] == 'Free source stopped'


@pytest.mark.parametrize('scan_lock_owned', [False, True])
def test_worker_switched_off_never_opens_scan_or_fare_state(isolated, monkeypatch, scan_lock_owned):
    (isolated['state'] / 'planner.down').touch()
    context = Mock(side_effect=AssertionError('A switched-off planner must stay idle'))
    monkeypatch.setattr(feeder_refresh, 'local_scope_context', context)
    result = feeder_refresh.run(scan_lock_owned=scan_lock_owned)
    assert result['state'] == 'paused'
    context.assert_not_called()
    assert not (isolated['state'] / 'feeder_quotes.sqlite3').exists()


def test_keyless_cached_worker_reports_next_check_without_more_requests(current_scan):
    from feeder_store import FeederStore
    from feeder_free_store import FreeFareFeed
    db, _, days, now = current_scan
    feed = FreeFareFeed(FeederStore(Path(db.path).with_name('feeder_quotes.sqlite3')))
    feed.check_dates(days, now=now, fetcher=lambda *a, **kw: {'offers': []})
    result = feeder_refresh.run()
    assert result['state'] == 'ready'
    assert result['free_checks'] == []
    assert result['next_due'] == (now + timedelta(hours=6)).isoformat()
    assert feed.status(now)['usage'] == 4


def test_keyless_worker_reports_retry_during_source_cooldown(current_scan):
    from feeder_ryanair import FreeFeedError
    from feeder_store import FeederStore
    from feeder_free_store import FreeFareFeed
    db, _, days, now = current_scan
    feed = FreeFareFeed(FeederStore(Path(db.path).with_name('feeder_quotes.sqlite3')))
    feed.refresh(days[0], now=now, fetcher=Mock(side_effect=FreeFeedError('blocked')))
    result = feeder_refresh.run()
    assert result['state'] == 'blocked'
    assert result['free_checks'] == []
    assert result['next_due'] == (now + timedelta(hours=6)).isoformat()
    assert feed.status(now)['usage'] == 1


def test_airline_runs_alongside_wizz_and_rematches_partial_scan_without_more_calls(current_scan, monkeypatch):
    import threading
    import feeder_free_store
    import feeder_trips
    from tests.test_free_feeders import good_fetch

    db, run_id, days, now = current_scan
    entered, release = threading.Event(), threading.Event()
    calls = []

    def provider(day, now=None):
        calls.append(day)
        entered.set()
        assert release.wait(5)
        return good_fetch(day, now=now)

    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', provider)
    with feeder_refresh.prefetch_fares(db, run_id):
        # The scanner can continue to save Wizz observations during the lookup.
        assert entered.wait(3)
        db.mark_pdf_scanned(run_id)
        release.set()
    assert calls == days
    report = dict(window_start=days[0], window_end=days[-1], scan_partial=True, opportunities=[])
    monkeypatch.setattr(feeder_trips, 'feeder_opportunities', lambda *a, **kw: report)
    result = feeder_refresh.run(scan_lock_owned=True, expected_run_id=run_id)
    assert result['checked_dates'] == days and result['connections'] == 0
    report['opportunities'].append({
        'id':'one', 'hub':'BUD', 'country':'Georgia', 'destination':'KUT', 'wizz_legs':1,
        'feeder_dates':[days[3]], 'oldest_checked':now.isoformat(),
        'first_departure':days[3]+'T14:00:00+00:00', 'final_arrival':days[3]+'T17:00:00+00:00',
        'legs':[dict(origin='BUD', destination='KUT', departure=days[3]+'T14:00:00+00:00')]})
    resumed = feeder_refresh.run(scan_lock_owned=True, expected_run_id=run_id)
    assert resumed['connections'] == 1 and calls == days
    assert not resumed['free_checks'] and not resumed['google_checks']


def test_prefetch_requires_live_window_matching_install_and_switch(current_scan, isolated, monkeypatch):
    import feeder_free_store
    db, run_id, _, _ = current_scan
    provider = Mock()
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', provider)
    with feeder_refresh.prefetch_fares(db, 'unknown'):
        pass
    with monkeypatch.context() as settings:
        settings.setenv('AYCF_TERMUX_DB_PATH', str(isolated['state'] / 'different.db'))
        with feeder_refresh.prefetch_fares(db, run_id):
            pass
    db.upsert_pdf_run('old', '2025-01-01', '2025-01-01', '2025-01-04', 1)
    with feeder_refresh.prefetch_fares(db, 'old'):
        pass
    (isolated['state'] / 'planner.down').touch()
    with feeder_refresh.prefetch_fares(db, run_id):
        pass
    provider.assert_not_called()


def test_no_key_google_fallback_can_make_connection_during_ryanair_cooldown(isolated, monkeypatch):
    import feeder_google
    import feeder_free_store
    import feeder_trips
    from feeder_ryanair import FreeFeedError
    from tests.test_free_feeders import offer
    from short_trips import UK_ZONE
    db, ctx = saved_scan(isolated)
    monkeypatch.setenv('AYCF_TERMUX_DB_PATH', db.path)
    now = datetime.now(timezone.utc)
    start = now.astimezone(UK_ZONE).date()
    day = (start + timedelta(days=2)).isoformat()
    report = dict(window_start=start.isoformat(), window_end=(start+timedelta(days=3)).isoformat(),
        opportunities=[{
            'id':'id', 'hub':'BUD', 'country':'Georgia', 'destination':'KUT', 'wizz_legs':1,
            'feeder_dates':[day], 'oldest_checked':now.isoformat(),
            'first_departure':day+'T14:00:00+00:00', 'final_arrival':day+'T17:00:00+00:00',
            'legs':[dict(origin='BUD', destination='KUT', departure=day+'T14:00:00+00:00')]}])
    monkeypatch.setattr(feeder_trips, 'feeder_opportunities', lambda *a, **kw: report)
    airline = Mock(side_effect=FreeFeedError('blocked'))
    google = Mock(return_value=[dict(offer(day), observed_at=now.isoformat(), source=feeder_google.SOURCE)])
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', airline)
    monkeypatch.setattr(feeder_google, 'fetch_google', google)
    result = feeder_refresh.run(scan_lock_owned=True, expected_run_id=ctx['run_id'])
    assert result['connections'] == 1 and result['google_checks'][0]['state'] == 'complete'
    assert result['state'] == 'partial' and result['airline_state'] == 'blocked'
    assert result['checked_dates'] == []
    assert feeder_refresh.run()['connections'] == 1
    assert airline.call_count == google.call_count == 1


def test_failed_optional_api_cannot_hide_four_successful_dates(current_scan, monkeypatch):
    import feeder_automation
    import feeder_free_store
    _, run_id, days, _ = current_scan
    monkeypatch.setenv('AYCF_SERPAPI_KEY', 'test-fare-key')
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', Mock(return_value={'offers':[]}))
    monkeypatch.setattr(feeder_automation, 'run_auto_checks', Mock(side_effect=[
        {'state':'error', 'message':'SerpApi timeout', 'next_due':'later'},
        RuntimeError('sensitive diagnostic')]))
    first = feeder_refresh.run(scan_lock_owned=True, expected_run_id=run_id)
    assert first['checked_dates'] == days and first['state'] == 'complete'
    assert first['next_due'] != 'later' and first['serpapi_next_due'] == 'later'
    summary = feeder_refresh.log_summary(first)
    assert summary['ryanair'] == 'ready' and summary['serpapi'] == 'error'
    second = feeder_refresh.run()
    assert second['state'] == 'ready' and 'sensitive' not in json.dumps(second)
    assert second['checked_dates'] == days and not second['free_checks']


def test_restart_and_long_scan_do_not_rebuy_fresh_dates(current_scan, monkeypatch):
    import feeder_free_store
    from feeder_free_store import FreeFareFeed
    from feeder_store import FeederStore

    db, run_id, days, now = current_scan
    free = FreeFareFeed(FeederStore(Path(db.path).with_name('feeder_quotes.sqlite3')))
    provider = Mock(return_value={'offers': []})
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', provider)
    first = db.start_scan(run_id)
    free.check_dates(days, automatic=True, now=now - timedelta(hours=2))
    assert feeder_refresh._early_refresh_allowed(db, run_id, free, days)
    db.finish_scan(first, 'failed', 1, 3, 0)
    db.start_scan(run_id)
    with feeder_refresh.prefetch_fares(db, run_id):
        pass
    result = feeder_refresh.run(scan_lock_owned=True, expected_run_id=run_id)
    assert provider.call_count == 4 and result['checked_dates'] == days
    assert feeder_refresh.log_summary(result)['free_usage'] == 4
    # One expired date is still eligible on resume.
    with free.store._connection() as conn:
        conn.execute('UPDATE free_fare_searches SET checked=checked-21600 WHERE day=?', (days[-1],))
    with feeder_refresh.prefetch_fares(db, run_id):
        pass
    assert provider.call_count == 5 and provider.call_args.args[0] == days[-1]


def test_low_allowance_prioritises_missing_date_and_reports_remaining_gaps(current_scan, monkeypatch):
    import feeder_free_store
    from feeder_free_store import FreeFareFeed
    from feeder_store import FeederStore

    db, run_id, days, now = current_scan
    free = FreeFareFeed(FeederStore(Path(db.path).with_name('feeder_quotes.sqlite3')))
    provider = Mock(return_value={'offers': []})
    monkeypatch.setattr(feeder_free_store, 'fetch_ryanair_day', provider)
    free.check_dates(days[:2], automatic=True, now=now - timedelta(hours=2))
    with free.store._connection() as conn:
        conn.executemany('INSERT INTO free_fare_requests VALUES(?)', [(now.timestamp() - 3600,)] * 9)
    assert not feeder_refresh._early_refresh_allowed(db, run_id, free, days)
    result = feeder_refresh.run(scan_lock_owned=True, expected_run_id=run_id)
    summary = feeder_refresh.log_summary(result)
    assert provider.call_count == 3 and provider.call_args.args[0] == days[2]
    assert summary['free_usage'] == summary['free_limit'] == 12
    assert summary['checked_dates'] == 3 and summary['total_dates'] == 4
    assert summary['fares'] == 'limited'
