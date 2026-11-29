"""No-key data stays indicative, bounded, and isolated from SerpApi and Wizz."""
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
import requests

from feeder_ryanair import FreeFeedError, SOURCE, fetch_ryanair_day
from feeder_free_store import FreeFareFeed, TTL, LIMIT_24H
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
    assert fetch(data)[0]['offers']==[]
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


def test_batch_discovers_remaining_dates_and_respects_pause(feed):
    days=['2026-11-30','2026-12-01','2026-12-02','2026-12-03']
    assert feed.check_dates(days,automatic=True,fetcher=good_fetch,now=NOW)==[]
    first=feed.check_dates(days,fetcher=good_fetch,now=NOW)
    assert len(first)==3
    next_batch=feed.check_dates(days,fetcher=good_fetch,now=NOW)
    assert next_batch[0]['date']==days[3] and not next_batch[0]['cached']
    assert feed.status(NOW)['usage']==4
    feed.set_enabled(True)
    calls=[]
    def pause(day,now=None):
        calls.append(day);feed.set_enabled(False);return good_fetch(day,now)
    feed.check_dates(days,automatic=True,fetcher=pause,now=NOW+timedelta(hours=6))
    assert len(calls)==1 and not FreeFareFeed(feed.store).status(NOW)['enabled']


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
