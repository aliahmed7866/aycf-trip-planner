"""No-key data stays indicative, bounded, and isolated from SerpApi and Wizz."""
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
import requests

from feeder_ryanair import FreeFeedError, SOURCE, fetch_ryanair_day
from feeder_free_store import FreeFareFeed, TTL, ERROR_TTL, LEASE, LIMIT_24H
from feeder_store import FeederStore
from manchester_planner import present_matches

NOW = datetime(2026, 11, 29, 0, tzinfo=timezone.utc)
DAY = '2026-11-30'


def payload(day=DAY):
    return {'fares':[{'outbound':{'departureAirport':{'iataCode':'MAN'},
        'arrivalAirport':{'iataCode':'BUD'}, 'departureDate':day+'T07:00:00',
        'arrivalDate':day+'T10:30:00', 'flightNumber':'FR 1234',
        'price':{'currencyCode':'GBP','value':29.99}}}], 'nextPage':None}


def response(data=None, status=200, headers=None):
    return Mock(status_code=status, content=b'fixture', headers=headers or {}, json=lambda: payload() if data is None else data)


def fetch(data=None, status=200, headers=None):
    session = Mock(); session.get.return_value = response(data, status, headers)
    return fetch_ryanair_day(DAY, session=session, now=NOW), session


def offer(day=DAY, number='FR1234', price='29.99'):
    return {'origin':'MAN','destination':'BUD','airline':'Ryanair','flight_number':number,
            'departure':day+'T07:00:00+00:00','arrival':day+'T10:30:00+01:00',
            'price_gbp':price,'currency':'GBP','observed_at':NOW.isoformat(),'source':SOURCE,
            'booking_url':'https://www.ryanair.com/'}


def good_fetch(day, now=None):
    return {'offers':[dict(offer(day), observed_at=now.isoformat())], 'partial':False}


def test_keyless_request_and_exact_gbp_airport_times():
    result, session = fetch()
    saved = result['offers'][0]
    assert saved['arrival'] == DAY+'T09:30:00+00:00'
    assert saved['departure'] == DAY+'T07:00:00+00:00'
    assert saved['flight_number'] == 'FR1234' and saved['price_gbp'] == '29.99'
    assert saved['source'] == SOURCE and 'destinationIata=BUD' in saved['booking_url']
    params = session.get.call_args.kwargs['params']
    assert 'api_key' not in params and params['currency'] == 'GBP'
    assert params['outboundDepartureDateFrom'] == params['outboundDepartureDateTo'] == DAY
    assert session.get.call_args.kwargs['allow_redirects'] is False
    assert session.get.call_count == 1


def test_http_cache_timestamp_is_not_relabelled_as_new():
    result, _ = fetch(headers={'Date':'Sat, 28 Nov 2026 23:00:00 GMT','Age':'3600'})
    assert result['offers'][0]['observed_at'] == '2026-11-28T23:00:00+00:00'


@pytest.mark.parametrize('status', [403,429])
def test_blocked_requests_stop_without_retry(status):
    session = Mock(); session.get.return_value = response(status=status)
    with pytest.raises(FreeFeedError) as exc:
        fetch_ryanair_day(DAY, session=session, now=NOW)
    assert exc.value.code == 'blocked' and session.get.call_count == 1


def test_timeouts_are_safe_and_not_retried():
    session=Mock(); session.get.side_effect=requests.Timeout('private diagnostic')
    with pytest.raises(FreeFeedError) as exc:
        fetch_ryanair_day(DAY, session=session, now=NOW)
    assert 'private diagnostic' not in str(exc.value) and session.get.call_count == 1


@pytest.mark.parametrize('change', ['currency','origin','airport_group','wrong_date','reverse_times','unknown_schema','bad_number'])
def test_unusable_response_is_not_successful_empty_coverage(change):
    data=payload(); leg=data['fares'][0]['outbound']
    if change=='currency': leg['price']['currencyCode']='EUR'
    if change=='origin': leg['departureAirport']['iataCode']='LPL'
    if change=='airport_group': leg['arrivalAirport']['iataCode']='LONDON'
    if change=='wrong_date': leg['departureDate']='2026-12-01T07:00:00'
    if change=='reverse_times': leg['arrivalDate']=DAY+'T06:00:00'
    if change=='unknown_schema': data={'results':[]}
    if change=='bad_number': leg['flightNumber']='U21234'
    with pytest.raises(FreeFeedError): fetch(data)


def test_budget_strict_and_partial_page_does_not_fetch_arbitrary_next_url():
    data=payload(); data['fares'][0]['outbound']['price']['value']=40
    result, session = fetch(data)
    assert result['offers'] == [] and result['over_budget'][0]['price_gbp'] == '40.00'
    assert 'priceValueTo' not in session.get.call_args.kwargs['params']
    data=payload(); data['nextPage']='http://localhost/private'
    result,session=fetch(data)
    assert result['partial'] and session.get.call_count==1


def test_dst_and_unknown_zone_handling():
    data=payload('2027-03-28'); session=Mock(); session.get.return_value=response(data)
    result=fetch_ryanair_day('2027-03-28',session=session,now=NOW)
    assert result['offers'][0]['departure']=='2027-03-28T06:00:00+00:00'
    assert result['offers'][0]['arrival']=='2027-03-28T08:30:00+00:00'
    data['fares'][0]['outbound']['arrivalAirport']['iataCode']='ZZZ'
    session.get.return_value=response(data)
    assert fetch_ryanair_day('2027-03-28',session=session,now=NOW)['offers']==[]


@pytest.fixture
def feed(tmp_path):
    return FreeFareFeed(FeederStore(tmp_path/'quotes.sqlite3'))


def test_free_cache_and_budget_preserve_serpapi_and_manual_data(feed):
    store=feed.store
    manual=store.save_offer(dict(offer(),source='Manually checked'))
    serp=store.refresh('BUD',DAY,'existing-key',fetcher=lambda *a,**k:[offer()],now=NOW)
    assert serp['state']=='complete'
    original=store.usage(now=NOW)
    calls=[]
    def provider(day,now=None):
        calls.append(day);return good_fetch(day,now)
    assert feed.refresh(DAY,fetcher=provider,now=NOW)['state']=='complete'
    assert feed.refresh(DAY,fetcher=provider,now=NOW+timedelta(hours=1))['cached']
    assert len(calls)==1 and len(store.list_offers())==3
    assert store.usage(now=NOW)==original
    assert feed.status(NOW)['usage']==1
    # A successful empty response replaces only this source/date's observations.
    feed.refresh(DAY,fetcher=lambda *a,**k:{'offers':[]},now=NOW+timedelta(seconds=TTL))
    remaining=store.list_offers()
    assert len(remaining)==2 and manual['id'] in [o['id'] for o in remaining]


def test_failure_and_partial_page_keep_previous_quotes(feed):
    feed.refresh(DAY,fetcher=good_fetch,now=NOW)
    previous=feed.store.list_offers()
    def fail(*a,**kw): raise RuntimeError('private key in exception')
    result=feed.refresh(DAY,fetcher=fail,now=NOW+timedelta(hours=6))
    assert result['state']=='error' and 'private key' not in result['message']
    assert feed.store.list_offers()==previous
    feed.refresh(DAY,fetcher=lambda *a,**k:{'offers':[],'partial':True},now=NOW+timedelta(hours=7))
    assert feed.store.list_offers()==previous


@pytest.mark.parametrize('partial', [False, True])
def test_older_cached_price_cannot_replace_a_more_recent_fare(feed, partial):
    first = {'offers':[offer(number='FR5678')], 'over_budget':[offer(price='70.00')]}
    feed.refresh(DAY, fetcher=lambda *a, **kw: first, now=NOW)
    cached = dict(offer(price='16.99'), observed_at=(NOW-timedelta(hours=4)).isoformat())
    reply = {'offers':[cached], 'partial':partial}
    feed.refresh(DAY, fetcher=lambda *a, **kw: reply, now=NOW+timedelta(hours=1), after_scan=True)
    saved = {row['flight_number']:row for row in feed.store.list_offers()}
    assert saved['FR1234']['price_gbp'] == '70.00'
    assert saved['FR1234']['observed_at'] == NOW.isoformat()
    assert ('FR5678' in saved) == partial


def test_global_block_stops_other_dates_for_six_hours(feed):
    def fail(*a,**kw): raise FreeFeedError('blocked')
    assert feed.refresh(DAY,fetcher=fail,now=NOW)['state']=='error'
    provider=Mock(side_effect=AssertionError('No request during block'))
    assert feed.refresh('2026-12-01',fetcher=provider,now=NOW+timedelta(hours=1))['state']=='blocked'
    assert feed.status(NOW)['blocked']
    assert feed.refresh('2026-12-01',fetcher=good_fetch,now=NOW+timedelta(hours=6))['state']=='complete'


def test_lease_is_reserved_before_provider_and_daily_limit_is_shared(feed):
    other=FreeFareFeed(FeederStore(feed.store.path))
    def provider(day,now=None):
        assert other.refresh(day,now=now,fetcher=Mock(side_effect=AssertionError('Duplicate request')))['state']=='running'
        return good_fetch(day,now)
    feed.refresh(DAY,fetcher=provider,now=NOW)
    for offset in range(2,LIMIT_24H+1):
        day=(NOW.date()+timedelta(days=offset)).isoformat()
        assert feed.refresh(day,fetcher=good_fetch,now=NOW)['state']=='complete'
    assert other.refresh('2026-12-12',fetcher=provider,now=NOW)['state']=='blocked'
    assert other.status(NOW)['usage']==LIMIT_24H


def test_batch_checks_all_four_dates_and_respects_pause(feed):
    days=['2026-11-30','2026-12-01','2026-12-02','2026-12-03']
    feed.set_enabled(False)
    assert feed.check_dates(days,automatic=True,fetcher=good_fetch,now=NOW)==[]
    first=feed.check_dates(days,fetcher=good_fetch,now=NOW)
    assert [row["date"] for row in first] == days
    next_batch=feed.check_dates(days,fetcher=good_fetch,now=NOW)
    assert next_batch == []
    assert feed.status(NOW)['usage']==4
    feed.set_enabled(True)
    calls=[]
    def pause(day,now=None):
        calls.append(day);feed.set_enabled(False);return good_fetch(day,now)
    feed.check_dates(days,automatic=True,fetcher=pause,now=NOW+timedelta(hours=6))
    assert len(calls)==1 and not FreeFareFeed(feed.store).status(NOW)['enabled']


def test_new_install_is_automatic_and_explicit_pause_survives_restart(feed):
    assert feed.status(NOW)['enabled']
    assert feed.plan([DAY], NOW)['state'] == 'due'
    feed.set_enabled(False)
    restarted = FreeFareFeed(FeederStore(feed.store.path))
    plan = restarted.plan([DAY], NOW)
    assert not plan['enabled'] and plan['state'] == 'paused'
    assert plan['due_dates'] == [DAY]  # A manual check remains available.
    assert restarted.check_dates([DAY], automatic=True, fetcher=good_fetch, now=NOW) == []
    assert restarted.refresh(DAY, fetcher=good_fetch, now=NOW)['state'] == 'complete'


def test_legacy_default_off_migrates_once_without_resetting_future_pauses(tmp_path):
    store = FeederStore(tmp_path/'legacy.sqlite3')
    with store._connection() as db:
        db.executescript('''CREATE TABLE free_fare_settings (
            id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 0,
            blocked_until REAL NOT NULL DEFAULT 0);
            INSERT INTO free_fare_settings(id,blocked_until) VALUES(1,1795914000);''')
    original_usage = store.usage(now=NOW)
    upgraded = FreeFareFeed(store)
    assert upgraded.status(NOW)['enabled']
    assert upgraded.status(NOW)['blocked_until'] == 1795914000
    assert store.usage(now=NOW) == original_usage
    upgraded.set_enabled(False)
    assert not FreeFareFeed(FeederStore(store.path)).status(NOW)['enabled']


def test_retry_schema_migration_preserves_an_existing_explicit_pause(tmp_path):
    store = FeederStore(tmp_path/'paused.sqlite3')
    with store._connection() as db:
        db.executescript('''CREATE TABLE free_fare_settings (
            id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 1,
            blocked_until REAL NOT NULL DEFAULT 0, automatic_version INTEGER NOT NULL DEFAULT 1);
            INSERT INTO free_fare_settings(id,enabled) VALUES(1,0);''')
    status = FreeFareFeed(store).status(NOW)
    assert not status['enabled'] and status['retry_after'] == 0


def test_planning_is_read_only_and_all_fresh_dates_skip_provider(feed):
    provider = Mock(side_effect=good_fetch)
    days = [DAY, '2026-12-01', '2026-12-02', '2026-12-03']
    initial = feed.plan(days, NOW)
    assert initial['due_dates'] == days and initial['checked_count'] == 0
    assert initial['checked_at'] is None and initial['next_due'] == NOW.isoformat()
    assert feed.status(NOW)['usage'] == 0
    assert len(feed.check_dates(days, automatic=True, fetcher=provider, now=NOW)) == 4
    pending = feed.plan(days, NOW)
    assert pending['checked_count'] == pending['total_count'] == 4
    assert pending['due_dates'] == pending['pending_dates'] == []
    assert feed.check_dates(days, automatic=True, fetcher=provider, now=NOW) == []
    ready = feed.plan(days, NOW+timedelta(seconds=1))
    assert ready['state'] == 'ready' and ready['due_dates'] == []
    assert ready['checked_count'] == 4 and ready['checked_at'] == NOW.isoformat()
    assert ready['next_due'] == (NOW+timedelta(seconds=TTL)).isoformat()
    assert feed.check_dates(days, automatic=True, fetcher=provider, now=NOW+timedelta(hours=1)) == []
    assert provider.call_count == 4 and feed.status(NOW)['usage'] == 4


def test_running_dates_do_not_hide_due_dates_and_expired_lease_can_retry(feed):
    with feed.store._connection() as db:
        db.execute('INSERT INTO free_fare_searches(day,state,message,token,lease_until) VALUES(?,?,?,?,?)',
                   (DAY,'running','Checking', 'other-worker',NOW.timestamp()+LEASE))
    running = feed.plan([DAY], NOW)
    assert running['state'] == 'running' and running['running'] == [DAY]
    assert running['due_dates'] == []
    assert running['next_due'] == (NOW+timedelta(seconds=LEASE)).isoformat()
    days = [DAY,'2026-12-01','2026-12-02','2026-12-03']
    provider = Mock(side_effect=good_fetch)
    checked = feed.check_dates(days, automatic=True, fetcher=provider, now=NOW)
    assert [item['date'] for item in checked] == days[1:]
    assert provider.call_count == 3
    assert feed.plan([DAY], NOW+timedelta(seconds=LEASE))['due_dates'] == [DAY]
    assert feed.refresh(DAY, automatic=True, fetcher=good_fetch, now=NOW+timedelta(seconds=LEASE))['state'] == 'complete'


@pytest.mark.parametrize('previous_state', ['complete', 'error'])
def test_expired_worker_with_previous_check_timestamp_is_recoverable(feed, previous_state):
    with feed.store._connection() as db:
        db.execute('INSERT INTO free_fare_searches(day,state,checked,message) VALUES(?,?,?,?)',
                   (DAY,previous_state,NOW.timestamp(),'Previous check'))
        # A lost later worker kept the prior completion timestamp while leasing
        # the date. That timestamp must not extend an expired running lease.
        db.execute('UPDATE free_fare_searches SET state=?, token=?, lease_until=? WHERE day=?',
                   ('running','lost-worker',NOW.timestamp()+LEASE,DAY))
    retry_at = NOW+timedelta(seconds=LEASE)
    assert feed.plan([DAY], retry_at)['due_dates'] == [DAY]
    provider = Mock(side_effect=good_fetch)
    result = feed.refresh(DAY, automatic=True, fetcher=provider, now=retry_at)
    assert result['state'] == 'complete' and not result['cached']
    provider.assert_called_once()
    assert feed.plan([DAY], retry_at)['state'] == 'ready'


def test_ordinary_error_has_precise_retry_and_cache_does_not_request_again(feed):
    provider = Mock(side_effect=FreeFeedError('network'))
    assert feed.check_dates([DAY], automatic=True, fetcher=provider, now=NOW)[0]['state'] == 'error'
    cooling = feed.plan([DAY], NOW+timedelta(seconds=1))
    assert cooling['state'] == 'cooling' and cooling['due_dates'] == []
    assert cooling['next_due'] == (NOW+timedelta(seconds=ERROR_TTL)).isoformat()
    assert feed.check_dates([DAY], automatic=True, fetcher=provider, now=NOW+timedelta(minutes=5)) == []
    assert provider.call_count == 1
    assert feed.plan([DAY], NOW+timedelta(seconds=ERROR_TTL))['due_dates'] == [DAY]


@pytest.mark.parametrize('automatic', [False, True])
def test_source_error_cools_all_dates_and_resumes_without_wasting_allowance(feed, automatic):
    provider = Mock(side_effect=FreeFeedError('network'))
    days = [DAY,'2026-12-01','2026-12-02','2026-12-03']
    assert feed.check_dates(days, automatic=automatic, fetcher=provider, now=NOW)[0]['state'] == 'error'
    retry = NOW+timedelta(seconds=ERROR_TTL)
    restarted = FreeFareFeed(FeederStore(feed.store.path))
    assert restarted.status(NOW)['retry_after'] == retry.timestamp()
    plan = restarted.plan(days[1:], NOW+timedelta(seconds=1))
    assert plan['state'] == 'cooling' and plan['due_dates'] == []
    assert plan['next_due'] == retry.isoformat()
    assert restarted.check_dates(days[1:], automatic=automatic, fetcher=provider, now=NOW+timedelta(minutes=5)) == []
    assert restarted.refresh(days[1], automatic=automatic, fetcher=provider, now=NOW+timedelta(minutes=5))['state'] == 'cooling'
    assert provider.call_count == 1 and restarted.status(NOW)['usage'] == 1
    resumed = restarted.check_dates(days[1:], automatic=automatic, fetcher=good_fetch, now=retry)
    assert len(resumed) == 3 and all(item['state'] == 'complete' for item in resumed)
    assert restarted.status(retry)['usage'] == 4


def test_global_pause_and_rolling_allowance_report_actual_next_eligible_time(feed):
    days = [DAY,'2026-12-01']
    def blocked(*args, **kwargs):
        raise FreeFeedError('blocked')
    feed.refresh(DAY, fetcher=blocked, now=NOW)
    plan = feed.plan(days, NOW)
    assert plan['state'] == 'blocked' and plan['due_dates'] == []
    assert plan['next_due'] == (NOW+timedelta(seconds=TTL)).isoformat()
    # A full rolling allowance, not midnight, determines the retry time.
    with feed.store._connection() as db:
        db.execute('UPDATE free_fare_settings SET blocked_until=0')
        db.execute('DELETE FROM free_fare_requests')
        db.executemany('INSERT INTO free_fare_requests VALUES(?)',
                       [(NOW.timestamp()-minute*60,) for minute in range(1,13)])
    limited = feed.plan(days, NOW)
    assert limited['state'] == 'limited' and limited['due_dates'] == []
    retry = NOW+timedelta(hours=24, minutes=-12)
    assert limited['next_due'] == retry.isoformat()
    assert feed.plan(days, retry)['due_dates'] == [days[1], days[0]]  # untried day first


def test_pause_between_planning_and_reservation_prevents_automatic_request(feed, monkeypatch):
    original = feed.plan
    def planned_then_paused(days, now=None, **kwargs):
        plan = original(days, now, **kwargs)
        FreeFareFeed(FeederStore(feed.store.path)).set_enabled(False)
        return plan
    monkeypatch.setattr(feed, 'plan', planned_then_paused)
    provider = Mock(side_effect=AssertionError('Paused before reservation'))
    results = feed.check_dates([DAY], automatic=True, fetcher=provider, now=NOW)
    assert results[0]['state'] == 'paused' and results[0]['cached']
    provider.assert_not_called()
    assert feed.status(NOW)['usage'] == 0


def test_another_workers_cache_hit_does_not_consume_a_batch_slot(feed, monkeypatch):
    days = [DAY,'2026-12-01','2026-12-02','2026-12-03']
    other = FreeFareFeed(FeederStore(feed.store.path))
    original = feed.refresh
    def interleaved(day, *args, **kwargs):
        if day == DAY:
            other.refresh(day, fetcher=good_fetch, now=NOW)
        return original(day, *args, **kwargs)
    monkeypatch.setattr(feed, 'refresh', interleaved)
    provider = Mock(side_effect=good_fetch)
    results = feed.check_dates(days, automatic=True, fetcher=provider, now=NOW)
    assert results[0]['cached'] and provider.call_count == 3
    assert feed.plan(days, NOW)['checked_count'] == 4
    assert feed.status(NOW)['usage'] == 4


def test_newer_price_replaces_duplicate_in_ui_and_overnight_is_explicit():
    from feeder_trips import match_feeders
    opportunity={'id':'one','hub':'BUD','hub_name':'Budapest','destination':'KUT','country':'Georgia',
        'wizz_legs':1,'first_departure':'2026-12-01T07:00:00+00:00',
        'final_arrival':'2026-12-01T10:00:00+00:00','oldest_checked':NOW.isoformat(),
        'legs':[{'origin':'BUD','destination':'KUT','flight_number':'W1','departure':'2026-12-01T07:00:00+00:00'}]}
    old=offer(price='19.99'); new=dict(offer(price='29.99'),observed_at=(NOW+timedelta(minutes=1)).isoformat())
    matches=match_feeders([opportunity],[old,new],now=NOW+timedelta(minutes=1))
    for trip in matches: trip['feeder']['departure_local']=trip['feeder']['departure']
    rows=present_matches(matches)
    assert len(rows)==1 and rows[0]['feeder_price_gbp']=='29.99' and rows[0]['overnight']
    assert rows[0]['aycf_total_eur']=='9.99'


@pytest.mark.parametrize('now,first,last', [
    ('2027-03-28T23:15+00:00', '2027-03-29', '2027-04-01'),
    ('2027-10-30T23:15+00:00', '2027-10-31', '2027-11-03'),
    ('2026-12-30T23:40+00:00', '2026-12-30', '2027-01-02'),
])
def test_rolling_four_manchester_calendar_days_survive_clock_changes(now, first, last):
    from feeder_trips import manchester_days
    current = datetime.fromisoformat(now)
    window = dict(window_start=first, window_end=last, opportunities=[])
    days = manchester_days(window, now=current)
    assert len(set(days)) == 4 and (days[0], days[-1]) == (first, last)
    assert not manchester_days({}, now=current)
    for start, end in [('2025-01-01','2025-01-02'), ('bad',last), (last, last)]:
        assert not manchester_days(dict(window_start=start, window_end=end), now=current)


def test_rescan_rechecks_after_one_hour_but_wake_and_concurrent_scans_reuse_quotes(feed):
    from feeder_free_store import SCAN_TTL
    days = [(NOW.date()+timedelta(days=n)).isoformat() for n in range(4)]
    get = Mock(side_effect=good_fetch)
    first = feed.check_dates(days, automatic=True, after_scan=True, now=NOW, fetcher=get)
    assert [r['date'] for r in first] == days
    later = NOW + timedelta(seconds=SCAN_TTL)
    assert not feed.check_dates(days, automatic=True, now=later, fetcher=get)
    assert not feed.check_dates(days, automatic=True, after_scan=True, now=later-timedelta(seconds=1), fetcher=get)
    assert len(feed.check_dates(days, automatic=True, after_scan=True, now=later, fetcher=get)) == 4
    other = FreeFareFeed(FeederStore(feed.store.path))
    assert not other.check_dates(days, automatic=True, after_scan=True, now=later, fetcher=get)
    assert get.call_count == 8


def test_new_fourth_day_and_untried_days_are_first_after_error(feed):
    days = [DAY, '2026-12-01', '2026-12-02', '2026-12-03']
    feed.check_dates(days, automatic=True, now=NOW, fetcher=Mock(side_effect=FreeFeedError('network')))
    retry = NOW + timedelta(seconds=ERROR_TTL)
    resumed = feed.check_dates(days, automatic=True, now=retry, fetcher=good_fetch)
    assert [result['date'] for result in resumed] == days[1:]+days[:1]
    tomorrow = days[1:]+['2026-12-04']
    assert feed.plan(tomorrow, NOW+timedelta(days=1))['due_dates'][0] == tomorrow[-1]


def test_new_fare_over_budget_removes_old_cheap_match_and_expiry_removes_price(feed):
    from feeder_trips import current_fares, match_feeders
    from manchester_planner import fare_board
    earlier = dict(offer(price='19.99'), source='Other', observed_at=(NOW-timedelta(hours=1)).isoformat())
    saved = feed.store.save_offer(earlier)
    feed.refresh(DAY, now=NOW, fetcher=lambda *a, **kw: {'offers':[], 'over_budget':[offer(price='40.00')]})
    opp = dict(hub='BUD', id='one', wizz_legs=1, oldest_checked=NOW.isoformat(),
               first_departure=DAY+'T14:00:00+00:00', final_arrival=DAY+'T17:00:00+00:00')
    assert match_feeders([opp], [saved], now=NOW)
    offers = feed.store.list_offers()
    assert not match_feeders([opp], offers, now=NOW)
    targets = {('BUD', DAY):{}}
    board = fare_board([DAY], targets, offers, [], feed.plan([DAY], NOW), now=NOW)
    assert board[0]['priced'] == 1 and board[0]['trips'] == 0
    assert targets[('BUD', DAY)]['quote']['reason'] == 'Over budget'
    assert not current_fares(offers, now=NOW+timedelta(hours=7))


def test_board_features_a_real_connection_above_a_cheaper_flight_to_an_unrelated_airport():
    from manchester_planner import fare_board
    price = offer()
    other = dict(offer(price='10.00'), destination='WAW')
    match = dict(feeder=dict(price, departure_local=price['departure']))
    plan = dict(fresh_dates=[DAY], partial_dates=[DAY])
    board = fare_board([DAY], {('BUD',DAY):{}}, [other,price], [match], plan, now=NOW)
    assert board[0]['state'] == 'Partial' and board[0]['trips'] == 1
    assert board[0]['featured']['price'] == '29.99'
    assert board[0]['rows'][1]['reason'] == 'No onward match'
