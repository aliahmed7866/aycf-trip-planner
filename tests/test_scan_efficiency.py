"""Offline request counts, retained results and bounded work during a scan."""
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
import requests

from cache_db import ScanCacheDB
from daily_verification import DailyVerification, verified_group_counts
import morning_scan
from parallel_fetch import ParallelFetcher, fetch_group
from scanner import WizzAvailabilityUnknown, WizzSessionExpired
from termux import automated_morning
from tests.test_rate_limit_scan_preservation import scan_fixture, _flight
from tests.test_scan_service_errors import error
import tiered_morning


def test_completed_plan_uses_one_metadata_read_and_checks_coverage(monkeypatch):
    db = ScanCacheDB()
    day = date.today()
    jobs = []
    for i in range(100):
        pair = (f'Airport {i}', 'Budapest')
        db.replace_route_check('run', *pair, day, [], checked_pairs=[pair])
        jobs.append(('primary', *pair, day, [], [], [pair]))
    jobs[0][6].append(('LTN', 'BUD'))
    with db.connect() as conn:
        conn.execute("UPDATE route_checks SET complete=0 WHERE origin='Airport 1'")
        conn.execute("UPDATE route_checks SET request_pairs_json='{}' WHERE origin='Airport 2'")
        conn.execute("UPDATE route_checks SET flight_count=1 WHERE origin='Airport 3'")
        conn.execute("UPDATE route_checks SET fetched_at=? WHERE origin='Airport 4'",
                     ((datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),))
    connect = Mock(wraps=db.connect)
    monkeypatch.setattr(db, 'connect', connect)
    assert verified_group_counts(db, 'run', jobs) == {j[1:4]: 0 for j in jobs[5:]}
    connect.assert_called_once()


@pytest.mark.parametrize('damage', [
    'UPDATE route_checks SET flight_count=0',
    "UPDATE route_flights SET physical_origin='LGW'",
    "UPDATE route_flights SET physical_destination=NULL",
    "UPDATE route_flights SET departure='invalid'",
])
def test_inconsistent_flights_never_pass_the_completed_plan_shortcut(damage):
    db = ScanCacheDB()
    day = date.today()
    jobs = [('primary', 'London', 'Budapest', day, [], [], [('LTN', 'BUD')])]
    db.replace_route_check('run', 'London', 'Budapest', day, [_flight('LTN', 'BUD', day)],
                           checked_pairs=jobs[0][6])
    assert verified_group_counts(db, 'run', jobs) == {jobs[0][1:4]: 1}
    with db.connect() as conn:
        conn.execute(damage)
    assert verified_group_counts(db, 'run', jobs) == {}


@pytest.mark.parametrize('worker', [tiered_morning, morning_scan])
def test_all_saved_pairs_complete_new_plan_without_opening_vault(scan_fixture, monkeypatch, worker):
    state = scan_fixture('London', worker=worker)
    cache = DailyVerification(state.db)
    a, b = state.pending[6][0]
    cache.save(a, b, state.day, [_flight(a, b, state.day)])
    stamp = cache.get(a, b, state.day)[0]
    for x, y in state.pending[6][1:]:
        cache.save(x, y, state.day, [])
    monkeypatch.setattr(worker, 'SessionVault', Mock(side_effect=AssertionError('No live work')))
    result = worker._run_locked(state.db)
    assert result['ok'] and result['live_requests'] == 0
    assert result['resumed_checks'] == len(state.jobs)
    assert result['flights_found'] == state.completed + 1
    assert state.db.route_check_info(state.run_id, *state.pending[1:4])['fetched_at'] == stamp
    assert worker._run_locked(state.db)['state'] == 'already_current'


def test_partial_city_estimate_only_counts_unverified_airport(scan_fixture, monkeypatch):
    state = scan_fixture('London')
    state.failing = False
    cache = DailyVerification(state.db)
    for a, b in state.pending[6][:-1]:
        cache.save(a, b, state.day, [])
    prepare = Mock(wraps=tiered_morning.prepare_required_stations)
    monkeypatch.setattr(tiered_morning, 'prepare_required_stations', prepare)
    record = Mock()
    monkeypatch.setattr(tiered_morning, 'write_status', record)
    result = tiered_morning._run_locked(state.db)
    assert state.requests == [state.fail_pair]
    assert set(prepare.call_args.args[1]) == set(state.fail_pair)
    info = record.call_args_list[0].kwargs['progress']
    assert info['planned_airport_requests'] == info['remaining_airport_requests'] == 1
    assert info['eta_seconds'] == info['effective_request_interval'] >= 5
    assert info['reused_airport_checks'] == sum(len(job[6]) for job in state.jobs) - 1
    assert info['request_budget']['limit_per_minute'] == 12
    assert result['progress']['remaining_airport_requests'] == result['progress']['eta_seconds'] == 0


@pytest.mark.parametrize('empty', [False, True])
def test_full_refresh_uses_live_probe_once_and_only_after_backup(scan_fixture, monkeypatch, empty):
    state = scan_fixture()
    first = state.jobs[0]
    old = DailyVerification(state.db).get(*first[6][0], state.day)
    assert old and old[1]
    class Client(morning_scan.CapturedRequestWizzClient):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.dynamic_url = 'https://example.invalid/'
            self.captured_request_template = dict(origin='', destination='', departure='')
            self.cache = Mock()
            self.cache.get.side_effect = AssertionError('Full scan must not use the process cache')
            self.cache.set.side_effect = AssertionError('The verification ledger owns scan results')

        def resolve_station(self, s):
            return s

        def _send_and_decode(self, payload, *args, **kwargs):
            self.live_requests += 1
            state.requests.append((payload['origin'], payload['destination']))
            return None if empty else [{'departure':'10:00', 'arrival':'11:00', 'flightCode':'W99'}]

    monkeypatch.setattr(tiered_morning, 'CapturedRequestWizzClient', Client)
    def reset():
        assert state.requests == first[6]
        assert DailyVerification(state.db).get(*first[6][0], state.day) == old
        with state.db.connect() as conn:
            conn.execute('UPDATE route_checks SET complete=0')
            conn.execute('DELETE FROM daily_airport_checks')
    result = tiered_morning._run_locked(state.db, before_scan=reset)
    expected = [pair for job in state.jobs for pair in job[6]]
    assert result['ok'] and result['live_requests'] == len(expected)
    assert Counter(state.requests) == Counter(expected)
    assert result['progress']['reused_airport_checks'] == 0
    saved = state.db.get_flights(*first[1:4], state.run_id)
    assert [f.flight_code for f in saved] == ([] if empty else ['W99'])
    assert DailyVerification(state.db).get(*first[6][0], state.day)[1] == saved


def test_preflight_outage_remains_pending_until_the_next_pass(scan_fixture, monkeypatch):
    state = scan_fixture()
    state.failing = False
    with state.db.connect() as conn:
        conn.execute('DELETE FROM route_checks')
        conn.execute('DELETE FROM route_flights')
    failed = state.jobs[0][6][0]
    class Client(tiered_morning.CapturedRequestWizzClient):
        def preflight(self, a, b, day):
            state.requests.append((a, b))
            self.live_requests += 1
            if (a, b) == failed:
                raise error(503)
            self.daily_verification.save(a, b, day, [])
            return {'ok': True, 'availability_verified': True}

    with monkeypatch.context() as patch:
        patch.setattr(tiered_morning, 'CapturedRequestWizzClient', Client)
        result = tiered_morning._run_locked(state.db)
    assert result['state'] == 'partial' and result['unknown_checks'] == 1
    assert state.requests.count(failed) == 1
    assert DailyVerification(state.db).get(*failed, state.day) is None
    state.requests.clear()
    assert tiered_morning._run_locked(state.db)['ok']
    assert state.requests == [failed]


@pytest.mark.parametrize('failure', [error(503), requests.Timeout(), WizzAvailabilityUnknown('unknown')])
def test_overlapping_failed_airports_do_not_spend_another_slot(failure):
    day = date.today()
    pairs = [('London Luton', 'Budapest'), ('LTN', 'BUD')]
    job = ('primary', 'London', 'Budapest', day, [], [], pairs)
    cache = DailyVerification(ScanCacheDB())
    cache.preload([job])
    client = Mock()
    client.check.side_effect = failure
    for pair in pairs:
        flights, checked, unknown = fetch_group(client, [pair], day, daily_cache=cache)
        assert not flights and not checked and unknown
    client.check.assert_called_once()
    assert len(cache.missing_keys([job])) == 1
    assert DailyVerification(cache.db).get('LTN', 'BUD', day) is None


def test_worker_queue_stays_bounded_and_persists_every_result(monkeypatch):
    fetcher = ParallelFetcher(lambda: None, workers=2)
    monkeypatch.setattr(fetcher, '_job', lambda n: n)
    saved = []
    def items():
        for i in range(100):
            assert i - len(saved) < 2 * fetcher.workers
            yield i
    fetcher.run(items(), saved.append)
    assert sorted(saved) == list(range(100))


def test_recovery_after_reset_resumes_without_a_second_fresh_probe(monkeypatch):
    reset = Mock()
    def attempt(db, *, force, before_scan=None):
        if not reset.called:
            before_scan()
            raise WizzSessionExpired('session expired')
        assert before_scan is None
        return {'ok': True}
    monkeypatch.setattr(tiered_morning, '_run_locked', attempt)
    monkeypatch.setattr(automated_morning, '_refresh', lambda _: True)
    assert automated_morning._run_once(False, locked_db=object(), before_scan=reset)['ok']
    reset.assert_called_once()


def test_failed_batches_rotate_within_a_date_and_nearer_work_comes_first(scan_fixture):
    state = scan_fixture()
    db, day, run_id = state.db, state.day, state.run_id
    later = day + timedelta(days=1)
    def job(i, when=day):
        return ('hub', str(i), 'BUD', when, [], [], [(str(i), 'BUD')])
    def attempt(items, status):
        scan = db.start_scan(run_id)
        for item in items:
            db.replace_route_check(run_id, *item[1:4], [], complete=False)
        db.finish_scan(scan, status, 0, len(items), 0)

    daily = DailyVerification(db)
    older = [job(i) for i in range(3, 6)]
    newer = [job(i) for i in range(3)]
    attempt(older, 'partial')
    attempt(newer, 'failed')
    assert daily.order_retry_jobs(run_id, newer + older) == older + newer
    untouched = [job(i) for i in range(6, 13)]
    attempt([job(13, later)], 'interrupted')
    assert daily.order_retry_jobs(run_id, newer + untouched) == (
        untouched[:3] + newer[:1] + untouched[3:6] + newer[1:2] + untouched[6:] + newer[2:])
    items = untouched + [job(13, later), job(14, later)]
    assert daily.order_retry_jobs(run_id, items) == untouched + [job(13, later), job(14, later)]


@pytest.mark.parametrize('reset', [False, True])
def test_rome_alexandria_retries_leave_other_routes_first(scan_fixture, reset):
    from termux.fresh_scan import _reset_pending
    state = scan_fixture()
    db, day, run_id = state.db, state.day, state.run_id

    def job(a, b, offset):
        return ('hub', a, b, day + timedelta(days=offset), [a], [b], [(a, b)])

    problem = [job(a, b, i) for i in range(4)
               for a, b in [('HBE', 'FCO'), ('FCO', 'HBE')]]
    other = [job('LTN', b, 2) for b in ('WAW', 'PRG', 'BUD', 'GDN', 'TIA', 'SOF')]
    if reset:
        scan = db.start_scan(run_id)
        for item in problem[:3]:
            db.replace_route_check(run_id, *item[1:4], [], complete=False)
        db.finish_scan(scan, 'failed', 0, 3, 0)
        _reset_pending(db, preserve_completed=True)
        _reset_pending(db, preserve_completed=True)

    sequence = problem[:3] + other + problem[3:]
    cache = DailyVerification(db)
    cache.preload(sequence)
    ordered = cache.order_retry_jobs(run_id, sequence)
    assert ordered[:3] == other[:3]
    assert [j for j in ordered if j in other] == other
    assert [j for j in ordered[:ordered.index(other[-1])] if j in problem] == [
        problem[3] if reset else problem[0]]
    assert Counter(j[1:4] for j in ordered) == Counter(j[1:4] for j in sequence)

    class Client:
        live_requests = no_availability_responses = wallet_redirects = html_retries = 0

        def check(self, a, b, when):
            self.live_requests += 1
            if {a, b} == {'HBE', 'FCO'}:
                raise error(500)
            return []

    results = []
    with pytest.raises(requests.HTTPError, match='Pausing scan'):
        ParallelFetcher(Client, workers=1, daily_cache=cache).run(ordered, results.append)
    assert len([r for r in results if not r['unknown']]) == len(other)
    assert all(cache.get(*item[1:4]) is not None for item in other)
    assert all(cache.get(*item[1:4]) is None for item in problem)


def test_retry_uses_physical_airports_in_both_directions_and_preserves_others(scan_fixture):
    state = scan_fixture()
    db, day, run_id = state.db, state.day, state.run_id
    # Malpensa is already verified. Only Bergamo failed, and only that
    # physical pair should affect the order on other dates.
    group = ('hub', 'Milan', 'London', day, [], [], [('MXP', 'LTN'), ('BGY', 'LTN')])
    reverse = ('hub', 'London Luton', 'Milan Bergamo', day + timedelta(days=1),
               [], [], [('London Luton', 'Milan Bergamo')])
    other = [('hub', 'LTN', b, day, [], [], [('LTN', b)]) for b in ['MXP', 'PRG', 'SOF']]
    scan = db.start_scan(run_id)
    db.replace_route_check(run_id, *group[1:4], [], complete=False, checked_pairs=[('MXP', 'LTN')])
    db.finish_scan(scan, 'failed', 0, 2, 0)
    cache = DailyVerification(db)
    cache.save('MXP', 'LTN', day, [])
    jobs = [group, reverse] + other
    cache.preload(jobs)
    assert cache.order_retry_jobs(run_id, jobs) == other + [reverse, group]
    assert cache.retry_pairs == {('BGY', 'LTN')}


@pytest.mark.parametrize('worker', [tiered_morning, morning_scan])
def test_directory_refresh_precedes_scan_scope_and_plan(scan_fixture, monkeypatch, worker):
    state = scan_fixture(worker=worker)
    state.failing = False
    calls = []
    original = worker.load_scope

    def load_scope():
        calls.append('scope')
        return original()

    monkeypatch.setattr('route_directory.refresh_if_due', lambda: calls.append('refresh'))
    monkeypatch.setattr(worker, 'load_scope', load_scope)
    assert worker._run_locked(state.db)['ok']
    assert calls == ['refresh', 'scope']
