"""A small set of unresolved routes must not restart an entire day's work."""
from concurrent.futures import wait
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pandas as pd
import pytest

from daily_verification import DailyVerification
import parallel_fetch
from scanner import WizzAvailabilityUnknown, WizzRequestRejected, WizzSessionExpired
from termux import automated_morning as worker, run_state, supervisor, health_ui
from tests.test_rate_limit_scan_preservation import scan_fixture, _flight
from tests.test_scan_service_errors import error, jobs
from tests.test_supervisor_recovery import cycle, saved
import tiered_morning
from wizz_rate_limit import WizzRateLimited


@pytest.fixture
def routes(scan_fixture, monkeypatch):
    state = scan_fixture()
    state.today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    state.bad = {'Prague'}
    state.failure = WizzAvailabilityUnknown('wallet')
    frame = pd.DataFrame([('Liverpool', city) for city in ['Prague'] + [f'City {n}' for n in range(9)]],
                         columns=['departure_from', 'departure_to'])
    monkeypatch.setattr(tiered_morning, 'refresh_direct_snapshot', lambda *a: (
        'pdf', frame, state.today, state.today, state.today + timedelta(days=2)))
    monkeypatch.setenv('AYCF_DB_PATH', state.db.path)
    monkeypatch.setenv('AYCF_SCAN_WINDOW_UTC', '7,8,9')

    class Client(tiered_morning.CapturedRequestWizzClient):
        def check(self, a, b, day):
            self.live_requests += 1
            state.requests.append((a, b, day))
            if a in state.bad:
                raise state.failure
            return [_flight(a, b, day)] if a == 'Liverpool' else []

    monkeypatch.setattr(tiered_morning, 'CapturedRequestWizzClient', Client)
    for name in ('_refresh_after_server_failures', '_refresh'):
        monkeypatch.setattr(worker, name, Mock(side_effect=AssertionError('No automatic login')))
    for name in ('_snapshot_history_after_scan', '_refresh_stability_after_scan',
                 '_check_watches_after_scan', '_check_feeders_after_scan'):
        monkeypatch.setattr(worker, name, Mock(return_value={}))
    return state


@pytest.mark.parametrize('failure', [error(500), WizzAvailabilityUnknown('wallet')])
def test_stalled_checks_survive_restart_and_manual_recovery(routes, failure, monkeypatch):
    first = worker.run(force=True)
    assert first['state'] == 'partial' and first['unknown_checks'] == 4
    assert not first['stalled_routes']
    run_id = first['pdf_run_id']
    before = routes.db.route_check_info(run_id, 'Liverpool', 'Prague', routes.today.date())
    assert len(routes.requests) == 80 and first['flights_found'] == 40
    # The phone may already be in an outage state when it updates. Use the
    # previous completed pass in SQLite, independent of the last UI status.
    run_state.write_status('service_unavailable', 'Previous retry timed out')
    routes.requests.clear()
    routes.failure = failure
    result = worker.run()
    status = run_state.read_status()
    assert result['state'] == status['state'] == 'partial'
    assert status['deferred_to_window'] and result['stalled_routes']
    assert status['retry_at'] == (routes.today + timedelta(days=1, hours=7)).isoformat()
    assert status['progress']['completed_groups'] == 76
    assert status['progress']['total_groups'] == 80
    assert status['progress']['flights_found'] == 40
    assert status['unknown_checks'] == 4  # Includes undispatched work.
    assert status['pending_airports'] == [
        ['PRG', 'LPL', (routes.today.date() + timedelta(days=i)).isoformat()] for i in range(4)]
    assert 'PRG → LPL' in status['message']
    assert 'Private URL' not in status['message']
    assert not run_state.automatic_scan_completed_today()
    assert not routes.db.get_pdf_run(run_id)['scanned_at']
    assert not routes.db.route_checked(run_id, 'Prague', 'Liverpool', routes.today.date())
    assert DailyVerification(routes.db).get('PRG', 'LPL', routes.today.date()) is None
    assert {a for a, b, day in routes.requests} == {'Prague'}
    assert len(routes.requests) == (4 if isinstance(failure, WizzAvailabilityUnknown) else 3)
    assert status['progress']['live_requests'] == len(routes.requests)
    monkeypatch.setattr(health_ui, '_json_file', lambda _: {'ok': True, 'health_ok': True, 'state': 'idle'})
    assert health_ui._snapshot()['status_label'] == 'Partial scan · search available'
    assert 'PRG → LPL' in health_ui._snapshot()['guidance']
    routes.requests.clear()
    assert worker.run()['state'] == 'deferred'
    assert not routes.requests and run_state.read_status() == status
    worker._check_watches_after_scan.assert_not_called()
    routes.bad.clear()
    recovered = worker.run(force=True)
    assert recovered['ok'] and recovered['resumed_checks'] == 76
    assert len(routes.requests) == 4 and {a for a, b, day in routes.requests} == {'Prague'}
    assert routes.db.route_check_info(run_id, 'Liverpool', 'Prague', routes.today.date())['fetched_at'] == before['fetched_at']
    assert run_state.automatic_scan_completed_today()
    assert routes.db.get_pdf_run(run_id)['scanned_at']
    assert 'deferred_to_window' not in run_state.read_status()


@pytest.mark.parametrize('case', ['broad', 'yesterday', 'other_pdf', '503'])
def test_ordinary_outage_preserves_breaker_and_backoff(routes, case, monkeypatch):
    if case == 'broad':
        routes.bad.add('City 1')
    first = worker.run(force=True)
    assert first['state'] == 'partial'
    with routes.db.connect() as conn:
        if case == 'yesterday':
            conn.execute("UPDATE scan_runs SET started_at=?", ((routes.today - timedelta(days=1)).isoformat(),))
        if case == 'other_pdf':
            conn.execute("UPDATE scan_runs SET pdf_run_id='different-plan'")
    routes.failure = error(503 if case == '503' else 500)
    monkeypatch.setattr(worker, '_refresh_after_server_failures', Mock(return_value=False))
    assert worker.run(force=True)['state'] == 'wizz_service_unavailable'
    assert worker._refresh_after_server_failures.call_count == (0 if case == '503' else 1)
    assert not run_state.read_status().get('deferred_to_window')


def test_progress_on_one_date_keeps_normal_retry(routes):
    worker.run(force=True)
    DailyVerification(routes.db).save('Prague', 'Liverpool', routes.today.date(), [])
    original = tiered_morning.CapturedRequestWizzClient.check
    def recover_one(client, a, b, day):
        return [] if day == routes.today.date() + timedelta(days=1) else original(client, a, b, day)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(tiered_morning.CapturedRequestWizzClient, 'check', recover_one)
        result = worker.run(force=True)
    assert result['unknown_checks'] == 2 and not result['stalled_routes']


def test_supervisor_honours_publication_time_across_midnight(cycle, monkeypatch):
    now, status, calls, health = cycle
    start = datetime.fromtimestamp(now, timezone.utc).replace(hour=7, minute=0, second=0)
    monkeypatch.setattr(supervisor, '_hours', lambda: {7, 8})
    due = supervisor.next_publication_window(start.date().isoformat(), start)
    assert due == start + timedelta(days=1)
    status.update(state='partial', deferred_to_window=True, retry_at=due.isoformat(),
                  retry_at_epoch=int(due.timestamp()))
    monkeypatch.setattr(supervisor.time, 'time', lambda: due.timestamp() - 60)
    supervisor.main()
    assert saved()['scan_pending'] and not calls
    health.assert_not_called()
    monkeypatch.setattr(supervisor.time, 'time', lambda: due.timestamp())
    supervisor.main()
    assert len(calls) == 1 and calls[0][-1] == 'morning'
    assert not saved()['scan_pending']


def test_near_midnight_retry_does_not_restart_the_previous_pdf(monkeypatch):
    now = datetime(2026, 10, 1, 23, 55, tzinfo=timezone.utc)
    monkeypatch.setattr(worker.time, 'time', now.timestamp)
    monkeypatch.setattr(supervisor, '_hours', lambda: {6, 7})
    result = {'pending_airports': [('LPL', 'PRG', '2026-10-02')], 'publication_day': '2026-10-01'}
    retry = worker._partial_retry(result, 0)
    assert retry['deferred_to_window'] and retry['retry_at'] == '2026-10-02T06:00:00+00:00'
    assert supervisor.next_publication_window('2026-10-01', now + timedelta(hours=1)).isoformat() == retry['retry_at']
    assert supervisor.next_publication_window('2026-10-01', now + timedelta(hours=7)) is None


@pytest.mark.parametrize('stop', [WizzRateLimited(), WizzRequestRejected('418'), WizzSessionExpired('expired')])
def test_concurrent_provider_stop_wins_over_route_pause(monkeypatch, stop):
    def pause_first(futures):
        _, outstanding = wait(futures, timeout=5)
        assert not outstanding
        return iter(futures)
    monkeypatch.setattr(parallel_fetch, 'as_completed', pause_first)
    fetcher = parallel_fetch.ParallelFetcher(lambda: None, workers=2)
    def fail(job):
        if job[1] == 'Origin 0':
            raise parallel_fetch.ServicePause('threshold', response=error().response)
        raise stop
    monkeypatch.setattr(fetcher, '_job', fail)
    with pytest.raises(type(stop)):
        fetcher.run(jobs(2), Mock())


def test_cached_sibling_does_not_clear_live_outage_streak(scan_fixture):
    state = scan_fixture('London')
    daily = DailyVerification(state.db)
    tracker = parallel_fetch.ServiceFailureTracker()
    client = Mock()
    client.check.side_effect = error()
    for offset in range(3):
        day = state.day + timedelta(days=offset)
        daily.save('LTN', 'BUD', day, [])
    for offset in range(2):
        parallel_fetch.fetch_group(client, [('LTN', 'BUD'), ('LGW', 'BUD')],
                                   state.day + timedelta(days=offset), daily_cache=daily,
                                   service_failures=tracker)
    with pytest.raises(parallel_fetch.ServicePause):
        parallel_fetch.fetch_group(client, [('LTN', 'BUD'), ('LGW', 'BUD')],
                                   state.day + timedelta(days=2), daily_cache=daily,
                                   service_failures=tracker)
    assert client.check.call_count == 3


def test_recovering_a_city_does_not_retimestamp_another_airport(scan_fixture, monkeypatch):
    state = scan_fixture('London')
    state.failing = False
    original = tiered_morning.CapturedRequestWizzClient

    class Client(original):
        def check(self, a, b, day):
            if (a, b) == state.fail_pair:
                raise WizzAvailabilityUnknown('wallet')
            return super().check(a, b, day)

    monkeypatch.setattr(tiered_morning, 'CapturedRequestWizzClient', Client)
    first = tiered_morning._run_locked(state.db)
    assert first['state'] == 'partial'
    a, b = state.pending[6][0]
    stamp = DailyVerification(state.db).get(a, b, state.day)[0]

    def timestamp():
        with state.db.connect() as conn:
            return conn.execute('SELECT fetched_at FROM route_flights WHERE pdf_run_id=? AND physical_origin=?',
                                (state.run_id, a)).fetchone()[0]

    assert timestamp() == stamp
    assert tiered_morning._run_locked(state.db)['state'] == 'partial'
    assert timestamp() == stamp
    monkeypatch.setattr(tiered_morning, 'CapturedRequestWizzClient', original)
    assert tiered_morning._run_locked(state.db)['ok']
    assert timestamp() == stamp


def test_single_route_tail_after_failed_pass_gets_bounded_gap_retry(routes):
    first = worker.run(force=True)
    assert first['unknown_checks'] == 4
    # Simulate an interrupted pass with all but one route verified.
    with routes.db.connect() as conn:
        conn.execute("UPDATE scan_runs SET status='failed' WHERE id=?", (first['scan_run_id'],))
    routes.failure = error(500)
    routes.requests.clear()
    result = worker.run(force=True)
    assert result['state'] == 'partial' and not result['stalled_routes']
    assert result['unknown_checks'] == 4 and result['resumed_checks'] == 76
    assert len(routes.requests) == 3
    again = worker.run(force=True)
    assert again['state'] == 'partial' and again['deferred_to_window']
    assert again['unknown_checks'] == 4 and again['flights_found'] == 40
    assert len(routes.requests) == 6
    assert len(set(routes.requests)) == 4  # The fourth date had a turn too.
