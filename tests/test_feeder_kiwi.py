"""Synthetic, isolated tests of Manchester's user-initiated fare comparison."""
from datetime import datetime, timedelta, timezone
import json
from unittest.mock import MagicMock, Mock

import pytest
import requests

from feeder_catalog import fare_airports, fare_zone
from feeder_kiwi import (ENDPOINT, MAX_BYTES, PROTOCOL, KiwiChecks, LookupError, fetch_kiwi,
                         lookup_days, parse_results)
from feeder_store import FeederStore
from feeder_trips import KIWI_TTL, current_fares, match_feeders, normalize_offer
from tests.test_feeder_provider import fetch, offer
from tests.test_google_feeders import page_row, parse

NOW = datetime(2026, 7, 9, 23, 15, tzinfo=timezone.utc)
DAY = '2026-07-11'
WINDOW = lookup_days(NOW)


def itinerary(**updates):
    times = dict(departureTime=DAY+'T06:25:00', arrivalTime=DAY+'T09:45:00',
                 durationSeconds=8400, cabinClass='Economy', to='BCN', **{'from':'MAN'})
    segment = dict(times, carrier='VY', carrierName='Vueling', flightNumber='VY 1234')
    row = dict(tripType='oneway', price=28.75, totalDurationSeconds=8400,
               bookingUrl='https://kiwi.com/u/example', inbound=None,
               baggage=dict(personalItem=1, cabinBag=0, checkedBag=0),
               outbound=dict(times, stops=0, route=['MAN', 'BCN'], segments=[segment]))
    return dict(row, **updates)


def data(*rows):
    return dict(currency='GBP', resultsCount=len(rows), itineraries=list(rows), error=None,
                passengers=dict(adults=1, children=0, infants=0))


def parse_rows(*rows, now=NOW):
    return parse_results(data(*rows), 'BCN', [DAY], now.isoformat(), now)


def response(result, request_id, mime='text/event-stream', **headers):
    packet = json.dumps(dict(jsonrpc='2.0', id=request_id, result=result))
    raw = ('event: message\r\ndata: '+packet+'\r\n\r\n' if mime == 'text/event-stream' else packet).encode()
    obj = MagicMock(status_code=200, headers={'Content-Type':mime, **headers})
    obj.__enter__.return_value = obj
    obj.iter_content.return_value = [raw[:12], raw[12:]]
    return obj


def session(last):
    init = response(dict(protocolVersion=PROTOCOL, capabilities={'tools': {}}), 1, 'application/json')
    ack = response({}, None)
    ack.status_code = 202
    return Mock(headers={}, post=Mock(side_effect=[init, ack, last]))


@pytest.mark.parametrize('days', [[DAY], WINDOW])
def test_exact_query_one_search_no_keys_or_private_data_and_uk_midnight(days):
    assert WINDOW == ['2026-07-10','2026-07-11','2026-07-12','2026-07-13']
    client = session(response(dict(structuredContent=data(itinerary())), 2, Age='60'))
    rows, partial = fetch_kiwi('BCN', days, session=client, now=NOW)
    assert not partial and len(rows) == 1
    row = rows[0]
    assert row['airline'] == 'Vueling' and row['flight_number'] == 'VY1234'
    assert row['departure'] == DAY+'T05:25:00+00:00' and row['arrival'] == DAY+'T07:45:00+00:00'
    assert row['price_gbp'] == '28.75' and row['baggage']['checkedBag'] == 0
    assert row['observed_at'] == (NOW - timedelta(minutes=1)).isoformat()
    calls = client.post.call_args_list
    assert [call.kwargs['json']['method'] for call in calls] == [
        'initialize','notifications/initialized','tools/call']
    assert all(call.args == (ENDPOINT,) and not call.kwargs['allow_redirects'] for call in calls)
    args = dict(flyFrom='MAN', flyTo='BCN', departureDate='11/07/2026', adults=1,
                currency='GBP', cabinClass='M', max_sector_stopovers=0)
    if days == WINDOW:
        args.update(departureDate='10/07/2026', departureDateTo='13/07/2026')
    assert calls[-1].kwargs['json']['params'] == {'name':'search-flight', 'arguments':args}


@pytest.mark.parametrize('hub,days', [('MAN',[DAY]), ('LON',[DAY]), ('XXX',[DAY]),
                                     ('BCN', []), ('BCN',WINDOW[:2]), ('BUD',['2026-07-14'])])
def test_reject_unlisted_or_unbounded_search_before_network(hub,days):
    client = Mock()
    with pytest.raises(ValueError):
        fetch_kiwi(hub,days,now=NOW,session=client)
    client.post.assert_not_called()


@pytest.mark.parametrize('change', [
    {'tripType':'return'}, {'inbound':{'route':['BCN','MAN']}}, {'currency':'EUR'},
    {'price':True}, {'price':-1}, {'price':1.003}, {'price':float('inf')},
    {'totalDurationSeconds':5400}, {'outbound':None},
])
def test_invalid_itinerary_never_counts_as_checked_empty(change):
    with pytest.raises(LookupError):
        parse_rows(itinerary(**change))


@pytest.mark.parametrize('field,value', [
    ('from','LPL'), ('to','GRO'), ('route',['MAN','GRO']), ('stops',1), ('segments',[]),
    ('departureTime','2026-07-12T06:25:00'), ('arrivalTime',DAY+'T12:35:00'),
    ('cabinClass','Business'), ('carrierName','Ryanair'), ('flightNumber','FR1234')
])
def test_partial_response_does_not_hide_or_reprice_the_valid_direct_flight(field,value):
    wrong = itinerary(price=1)
    leg = wrong['outbound']
    (leg if field in leg else leg['segments'][0])[field] = value
    rows, partial = parse_rows(wrong, itinerary(price=67), itinerary(price=40))
    assert partial and len(rows) == 1 and rows[0]['price_gbp'] == '40.00'


def test_currency_party_count_unsafe_links_and_actual_empty():
    for changes in ({'currency':'EUR'}, {'passengers':{'adults':2}}, {'resultsCount':0}, {'error':'secret'}):
        with pytest.raises(LookupError):
            parse_results(dict(data(itinerary()),**changes), 'BCN',[DAY],NOW.isoformat(),NOW)
    for url in ('https://kiwi.com.example.org/u/id','javascript:alert(1)','https://kiwi.com/u/id?next=evil'):
        rows, _ = parse_rows(itinerary(bookingUrl=url))
        assert not rows[0]['booking_url']
    assert parse_rows() == ([], False)


def test_sanitised_transport_errors_no_follow_up():
    for problem in (403, 429, 302, 502, 'timeout', 'large', 'stale', 'foreign', 'error'):
        last = response(dict(structuredContent=data(itinerary())), 2)
        if type(problem) is int:
            last.status_code = problem
        elif problem == 'timeout':
            last = requests.Timeout('secret')
        elif problem == 'large':
            last.iter_content.return_value = [b' '*(MAX_BYTES+1)]
        elif problem == 'stale':
            last.headers['Age']='900'
        elif problem == 'foreign':
            last = response(dict(structuredContent=data(itinerary())), 9)
        else:
            last = response({'isError':True,'message':'secret'},2)
        client = session(last)
        with pytest.raises(LookupError) as exc:
            fetch_kiwi('BCN', [DAY], session=client, now=NOW)
        assert 'secret' not in str(exc.value) and client.post.call_count == 3
        if problem in (403,429,302):
            assert exc.value.code == 'blocked'


def test_guard_across_tabs_dedupes_after_restart_and_uses_no_serpapi_credit(tmp_path):
    store = FeederStore(tmp_path/'prices.db')
    source = KiwiChecks(store)
    def concurrent(hub, days, *, now):
        assert 'already in progress' in KiwiChecks(store).check(hub, days, now=now, fetcher=fail)
        return parse_rows(itinerary())
    fail = Mock(side_effect=AssertionError('unexpected network request'))
    assert '1 direct fare.' in source.check('BCN', WINDOW, now=NOW, fetcher=concurrent)
    other = KiwiChecks(FeederStore(store.path))
    assert '1 direct fare.' in other.check('BCN', WINDOW, now=NOW+timedelta(minutes=14), fetcher=fail)
    assert other.status('BCN', WINDOW, now=NOW)['usage'] == 1
    assert len(store.list_offers()) == 1 and store.usage(NOW)['usage_24h'] == 0
    assert not current_fares(store.list_offers(), now=NOW+KIWI_TTL)
    assert 'no matching direct' in other.check('BCN', WINDOW, now=NOW+KIWI_TTL,
                                               fetcher=lambda *a, **kw:([],False))
    assert len(store.list_offers()) == 1
    fail.assert_not_called()


def test_provider_pause_day_cap_and_errors_preserve_prior_quotes(tmp_path):
    store = FeederStore(tmp_path/'prices.db')
    src = KiwiChecks(store)
    src.check('BCN', [DAY], now=NOW, fetcher=lambda *a, **kw:parse_rows(itinerary()))
    later = NOW+timedelta(seconds=5)
    src.check('BCN', WINDOW, now=later, fetcher=Mock(side_effect=LookupError('blocked')))
    assert len(store.list_offers()) == 1
    other = KiwiChecks(store)
    fetch = Mock(side_effect=RuntimeError('secret'))
    assert 'declined' in other.check('BUD',[DAY],now=later+timedelta(hours=5),fetcher=fetch)
    fetch.assert_not_called()
    other.LIMIT = 2
    assert 'daily' in other.check('BUD',[DAY],now=later+timedelta(hours=7),fetcher=fetch)
    fetch.assert_not_called()
    note=other.check('BUD',lookup_days(later+timedelta(days=1)),now=later+timedelta(days=1),fetcher=fetch)
    assert 'secret' not in note and 'unchanged' in note
    fetch.assert_called_once()


def test_distinct_sellers_match_once_and_only_latest_per_seller_counts():
    agency = parse_rows(itinerary())[0][0]
    direct = dict(agency,source='Ryanair fare finder (indicative)',price_gbp='31.50',
                  airline='Ryanair',flight_number='FR12',observed_at=(NOW-timedelta(minutes=4)).isoformat())
    agency = dict(agency, airline='Ryanair',flight_number='FR12')
    earlier = dict(agency,price_gbp='1.00',observed_at=(NOW-timedelta(minutes=2)).isoformat())
    path = dict(hub='BCN', id='one', wizz_legs=1, oldest_checked=NOW.isoformat(),
                first_departure=DAY+'T11:00:00Z', final_arrival=DAY+'T14:00:00Z')
    quotes = [agency, direct, earlier]
    matched = match_feeders([path], quotes, now=NOW)
    assert len(matched) == 1 and matched[0]['feeder_price_gbp']=='28.75'
    assert matched[0]['feeder']['alternative']['price_gbp']=='31.50'
    rows = current_fares([dict(agency,price_gbp='45'),direct,earlier],now=NOW)
    assert rows[0]['price_gbp']=='31.50' and rows[0]['alternative']['price_gbp']=='45.00'
    assert current_fares(quotes,now=NOW+KIWI_TTL)[0]['price_gbp']=='31.50'


@pytest.mark.parametrize('code,brand', [('VY','Vueling'),('LS','Jet2'),('EW','Eurowings'),
                                         ('HV','Transavia'),('EI','Aer Lingus'),('PC','Pegasus'),('D8','Norwegian')])
def test_more_carriers_supported_across_google_serpapi_and_manual_entry(code,brand):
    assert parse(page_row(carrier=code))[0]['airline']==brand
    item = offer()
    item['flights'][0].update(airline=brand, flight_number=code+' 1234')
    assert fetch({'best_flights':[item]})[0]['airline']==brand
    quote = dict(parse_rows(itinerary())[0][0],airline=brand,flight_number=code+' 1234')
    assert normalize_offer(quote,now=NOW)['flight_number']==code+'1234'
    with pytest.raises(ValueError):
        normalize_offer(dict(quote, flight_number='U2345'), now=NOW)
    assert fare_airports()['DUB']=='Dublin' and fare_zone('DUB')


def test_direct_home_query_uses_foreign_clock_and_isolated_expiring_cache(tmp_path):
    row = itinerary()
    leg = row['outbound']
    leg['route'].reverse()
    for part in (leg, leg['segments'][0]):
        part.update({'from': 'BCN', 'to': 'MAN', 'arrivalTime': DAY+'T07:45:00'})
    client = session(response(dict(structuredContent=data(row)), 2))
    store = FeederStore(tmp_path / 'cash.db')
    checks = KiwiChecks(store)
    def lookup(*a, **kw):
        return fetch_kiwi(*a, **kw, session=client)
    assert '1 direct fare' in checks.check('BCN', [DAY], now=NOW, inbound=True, fetcher=lookup)
    args = client.post.call_args.kwargs['json']['params']['arguments']
    assert (args['flyFrom'], args['flyTo']) == ('BCN', 'MAN')
    assert checks.status('BCN', [DAY], now=NOW)['usage'] == 1
    assert not checks.status('BCN', [DAY], now=NOW)['cached']
    assert not store.list_offers()
    fare, = KiwiChecks(store).home_fares('BCN', DAY, now=NOW)
    assert fare['departure'] == DAY+'T04:25:00+00:00' and fare['arrival'] == DAY+'T06:45:00+00:00'
    assert not checks.home_fares('BCN', DAY, now=NOW+KIWI_TTL)
    with pytest.raises(ValueError):
        checks.check('BCN', WINDOW, now=NOW, inbound=True)
    with pytest.raises(LookupError):
        parse_results(data(itinerary()), 'BCN', [DAY], NOW.isoformat(), NOW, inbound=True)
