"""Synthetic flight data only. No live queries or user account required."""
import base64
from datetime import datetime, timedelta, timezone
import json
from unittest.mock import Mock, MagicMock
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from feeder_google import (GooglePageChecks, PageError, fetch_google, parse_page,
                           search_url, skyscanner_url, MAX_BYTES)
from feeder_provider import fetch_serpapi_offers
from feeder_store import FeederStore
from feeder_trips import match_feeders
import feeder_automation
from tests.test_feeder_provider import FakeSession, offer
from tests.test_free_feeders import payload, fetch, NOW as RYAN_NOW

DAY = '2026-09-17'
NOW = datetime(2026, 9, 16, 12, tzinfo=timezone.utc)


def page_row(pence=2999, currency='GBP', hub='BUD', carrier='U2'):
    # Departs Manchester at 08:00 BST, arrives Budapest 11:30 CEST.
    leg = [None] * 23
    leg[3], leg[6], leg[8], leg[10], leg[11] = 'MAN', hub, [8], [11, 30], 150
    leg[20], leg[21], leg[22] = [2026, 9, 17], [2026, 9, 17], [carrier, '1234']
    minor = bytes([128 | (pence & 127), pence >> 7])
    token = base64.b64encode(b'\x08' + minor + b'\x10\x02\x1a\x03' + currency.encode()).decode()
    return [[carrier, [], [leg]], [[None, round(pence / 100)], token]]


def html(*rows):
    data = [None, None, [list(rows)], None]
    return "<script>AF_initDataCallback({key: 'ds:1', hash: '9', data:" + json.dumps(data) + ", sideChannel: {}});</script>"


def parse(*rows):
    return parse_page(html(*rows), 'BUD', DAY, NOW.isoformat(), NOW)


def test_precise_google_pence_airports_age_and_urls():
    rows = parse(page_row(3999), page_row(2999), page_row(4000), page_row(999, 'EUR'),
                 page_row(hub='WMI'), page_row(carrier='BA'))
    assert len(rows) == 1
    assert rows[0]['flight_number'] == 'U21234' and rows[0]['price_gbp'] == '29.99'
    assert rows[0]['departure'] == DAY + 'T07:00:00+00:00'
    assert rows[0]['arrival'] == DAY + 'T09:30:00+00:00'
    assert parse(page_row(3999))[0]['price_gbp'] == '39.99'
    assert parse(page_row(4000)) == []
    link = urlsplit(search_url('BUD', DAY))
    assert link.hostname == 'www.google.com'
    query = parse_qs(link.query)
    assert query['curr'] == ['GBP']
    wire = base64.urlsafe_b64decode(query['tfs'][0] + '===')
    assert b'MAN' in wire and b'BUD' in wire and DAY.encode() in wire and b'\x28\x00' in wire
    assert '/man/bud/260917/' in skyscanner_url('BUD', DAY)
    assert 'rtn=0' in skyscanner_url('BUD', DAY)


@pytest.mark.parametrize('issue', ['wrong-day', 'wrong-duration', 'stop', 'currency', 'other-airport', 'malformed'])
def test_unreliable_page_never_means_sold_out(issue):
    row = page_row()
    leg = row[0][2][0]
    if issue == 'wrong-day':
        leg[20][2] = 18
    if issue == 'wrong-duration':
        leg[11] = 60
    if issue == 'stop':
        row[0][2].append(leg)
    if issue == 'currency':
        row = page_row(currency='USD')
    if issue == 'other-airport':
        leg[6] = 'WAW'
    if issue == 'malformed':
        row = None
    with pytest.raises(PageError):
        parse(row)


@pytest.mark.parametrize('status,body,expected', [
    (302, '', 'blocked'), (429, '', 'blocked'), (403, '', 'blocked'),
    (200, 'consent.google.com', 'blocked'), (200, 'javascript only', 'format'),
    (200, 'oversize', 'format'), (503, '', 'network')])
def test_redirect_consent_and_size_limit_no_retry(status, body, expected):
    session = MagicMock()
    response = session.get.return_value.__enter__.return_value
    response.status_code = status
    response.headers = {'Content-Type': 'text/html'}
    response.iter_content.return_value = [b'a'*(MAX_BYTES+1) if body == 'oversize' else body.encode()]
    with pytest.raises(PageError) as err:
        fetch_google('BUD', DAY, now=NOW, session=session)
    assert err.value.code == expected
    assert session.get.call_count == 1 and session.get.call_args.kwargs['allow_redirects'] is False


def test_page_quota_isolated_and_shared_and_consent_stops_all_targets(tmp_path):
    store = FeederStore(tmp_path/'quotes.db')
    pages = GooglePageChecks(store)
    other = GooglePageChecks(FeederStore(store.path))
    def first(*a, **kw):
        assert 'already running' in other.check('WAW', DAY, now=NOW)
        return parse(page_row())
    pages.check('BUD', DAY, now=NOW, fetcher=first)
    assert len(store.list_offers()) == 1 and store.usage(NOW)['usage_24h'] == 0
    fetcher = Mock(side_effect=PageError('blocked'))
    assert 'returned 1' in other.check('BUD', DAY, now=NOW, fetcher=fetcher)
    assert 'browser' in pages.check('BUD', DAY, now=NOW+timedelta(hours=2), fetcher=fetcher)
    assert 'browser' in other.check('WAW', DAY, now=NOW+timedelta(hours=7), fetcher=fetcher)
    assert fetcher.call_count == 1 and len(store.list_offers()) == 1
    assert not pages.status(NOW+timedelta(hours=8))['pause']
    for n in range(6):
        pages.check('BUD', f'2026-09-{18+n}', now=NOW+timedelta(hours=8), fetcher=lambda *a,**kw: [])
    assert 'used' in pages.status(NOW+timedelta(hours=8))['pause']


def test_explicit_age_and_network_errors():
    session = MagicMock()
    response = session.get.return_value.__enter__.return_value
    response.status_code = 200
    response.headers = {'Content-Type': 'text/html', 'Age':'7200'}
    response.iter_content.return_value = [html(page_row()).encode()]
    result = fetch_google('BUD', DAY, now=NOW, session=session)
    assert result[0]['observed_at'] == (NOW - timedelta(hours=2)).isoformat()
    response.headers['Age'] = '21601'
    with pytest.raises(PageError, match='old result'):
        fetch_google('BUD', DAY, now=NOW, session=session)
    session.get.side_effect = requests.Timeout('sensitive details')
    with pytest.raises(PageError) as exc:
        fetch_google('BUD', DAY, now=NOW, session=session)
    assert 'sensitive' not in str(exc.value)


def test_new_google_price_remains_visible_when_it_no_longer_qualifies(tmp_path):
    from feeder_free_store import FreeFareFeed
    from manchester_planner import fare_board
    store = FeederStore(tmp_path/'quotes.db')
    free = FreeFareFeed(store)
    pages = GooglePageChecks(store)
    report = {'opportunities':[dict(hub='BUD', id='one', wizz_legs=1, oldest_checked=NOW.isoformat(),
                                   first_departure=DAY+'T14:00:00+00:00', final_arrival=DAY+'T17:00:00+00:00')]}
    pages.check('BUD', DAY, now=NOW, fetcher=lambda *a, **kw: parse(page_row(2999)))
    assert match_feeders(report, store.list_offers(), now=NOW)
    later = NOW + timedelta(hours=2)
    session = MagicMock()
    response = session.get.return_value.__enter__.return_value
    response.status_code = 200
    response.headers = {'Content-Type': 'text/html'}
    response.iter_content.return_value = [html(page_row(5250), page_row(1999, currency='EUR')).encode()]
    note = pages.check('BUD', DAY, now=later, fetcher=lambda *a, **kw: fetch_google(*a, session=session, **kw))
    assert '0 under £40' in note
    offers = store.list_offers()
    assert not match_feeders(report, offers, now=later)
    board = fare_board([DAY], {('BUD', DAY):{}}, offers, [], free.plan([DAY], later), now=later)
    assert board[0]['featured']['price'] == '52.50'
    assert board[0]['featured']['reason'] == 'Over budget'
    # A cached result from the first page cannot bring the cheap fare back.
    pages.check('BUD', DAY, now=later+timedelta(hours=2), fetcher=lambda *a, **kw: parse(page_row(2999)))
    assert store.list_offers() == offers


def test_gap_checks_use_selected_transfer_limits(tmp_path, monkeypatch):
    from feeder_free_store import FreeFareFeed
    store = FeederStore(tmp_path/'quotes.db')
    FreeFareFeed(store)
    pages = GooglePageChecks(store)
    store.save_offer(parse(page_row())[0])
    ranked = [dict(hub='BUD', date=DAY)]
    # 4h30 is enough for the default filter but not a requested six-hour change.
    report = {'opportunities':[dict(hub='BUD', id='one', wizz_legs=1, oldest_checked=NOW.isoformat(),
                                   first_departure=DAY+'T14:00:00+00:00', final_arrival=DAY+'T17:00:00+00:00')]}
    assert not pages.due_days(report, ranked, [DAY], now=NOW)
    report['min_transfer_minutes'] = 360
    assert pages.due_days(report, ranked, [DAY], now=NOW) == [DAY]
    monkeypatch.setattr(feeder_automation, 'rank_feeder_targets', lambda *a, **kw: ranked)
    api = Mock(return_value=[])
    feeder_automation.run_auto_checks(store, report, 'test-key', now=NOW, bundle=True, fetcher=api)
    assert api.call_count == 1


def test_combined_live_request_leases_quotas_and_exact_airports(tmp_path):
    store = FeederStore(tmp_path/'quotes.db')
    data = [offer() for _ in range(3)]
    for item, hub in zip(data, ('BUD','WAW','WMI')):
        item['flights'][0]['arrival_airport']['id'] = hub
    session = FakeSession({'best_flights':data})
    def search(hubs, day, api_key, now):
        assert store.refresh('WAW', day, 'key', now=NOW)['state'] == 'running'
        return fetch_serpapi_offers(hubs, day, api_key, session=session, now=now)
    result = store.refresh(('BUD', 'WAW'), DAY, 'key', fetcher=search, now=NOW)
    assert result['offers'] == 2
    assert len(session.calls) == 1
    assert session.calls[0][1]['params']['arrival_id'] == 'BUD,WAW'
    assert {o['destination'] for o in store.list_offers()} == {'WAW', 'BUD'}
    assert store.usage(NOW)['usage_24h'] == 1
    assert store.refresh('BUD', DAY, 'key', now=NOW)['cached']
    # A partial group must not invalidate a still-current positive observation.
    store.refresh(('WAW', 'BUD'), DAY, 'key', fetcher=lambda *a,**kw: [], now=NOW+timedelta(hours=1))
    assert len(store.list_offers()) == 2
    assert store.usage(NOW+timedelta(hours=1))['usage_24h'] == 2


def test_autocheck_two_days_five_hubs_each_and_skips_matched_pairs(tmp_path, monkeypatch):
    store = FeederStore(tmp_path/'quotes.db')
    hubs = ('BUD','WAW','MXP','BGY','PSA','RZE')
    ranked = [dict(hub=h, date=d) for d in (DAY,'2026-09-18') for h in hubs]
    monkeypatch.setattr(feeder_automation, 'rank_feeder_targets', lambda *a, **kw: ranked)
    store.save_offer(parse(page_row())[0])
    report = {'opportunities':[dict(hub='BUD', id='one', wizz_legs=1, oldest_checked=NOW.isoformat(),
                                   first_departure=DAY+'T14:00:00+00:00', final_arrival=DAY+'T17:00:00+00:00')]}
    assert match_feeders(report, store.list_offers(), now=NOW)
    fetcher = Mock(return_value=[])
    result = feeder_automation.run_auto_checks(store, report, 'key', now=NOW, bundle=True, fetcher=fetcher)
    assert result['checked_count'] == 2 and store.usage(NOW)['automatic_24h'] == 2
    assert [c.args[:2] for c in fetcher.call_args_list] == [(hubs[1:],DAY), (hubs[:5],'2026-09-18')]


def test_ryanair_mixed_response_preserves_good_row_and_old_price_time():
    data = payload()
    old = RYAN_NOW - timedelta(hours=8)
    data['fares'][0]['outbound']['priceUpdated'] = int(old.timestamp()*1000)
    data['fares'].append({'outbound': {'missing': True}})
    result, _ = fetch(data)
    assert result['partial']
    assert result['offers'][0]['observed_at'] == old.isoformat()


def test_card_arrival_window_intersects_uk_departure_day_and_transfer_limits():
    from manchester_planner import build_targets
    from tests.test_feeder_ranking import opportunity
    opts = [dict(opportunity(), wizz_legs=1)]
    rows = build_targets({'opportunities': opts}, now=NOW)
    windows = {r['date']:r['windows'][0] for r in rows}
    # The earliest arrival cannot precede departure from Manchester. On
    # the previous date the 8h feeder cap also tightens the latest arrival.
    assert windows[DAY]['earliest'] == '2026-09-17T02:00:00+02:00'
    assert windows[DAY]['latest'] == '2026-09-17T14:00:00+02:00'
    assert windows['2026-09-16']['latest'] == '2026-09-17T08:59:00+02:00'
    # British summer time finishes on the 25th, making a 25-hour UK day.
    dst = dict(opportunity(departure='2026-10-26T14:00Z', dates=['2026-10-25']), wizz_legs=1)
    card = build_targets({'opportunities':[dst]}, now=NOW)[0]
    assert card['windows'][0]['latest'] == '2026-10-26T08:59:00+01:00'


def test_multi_airport_google_page_checks_pence_day_and_exact_destination():
    hubs = ('BUD', 'WAW', 'BGY', 'GDN', 'MXP')
    query = parse_qs(urlsplit(search_url(hubs, DAY)).query)
    wire = base64.urlsafe_b64decode(query['tfs'][0] + '===')
    assert wire[5] == 23 + 9 * len(hubs)
    assert all(b'\x72\x07\x08\x01\x12\x03' + code.encode() in wire for code in hubs)
    with pytest.raises(ValueError):
        search_url(hubs+('PSA',), DAY)
    data = html(page_row(hub='WMI'), page_row(hub='WAW'), page_row(hub='BUD'),
                page_row(hub='MXP', pence=4999), page_row(hub='BGY', currency='EUR'))
    offers = parse_page(data, hubs, DAY, NOW.isoformat(), NOW)
    assert {o['destination'] for o in offers} == {'BUD', 'WAW'}
    assert all(o['booking_url'] == search_url(o['destination'], DAY) for o in offers)


def test_automatic_page_checks_rotate_unmatched_groups_and_reserve_manual_capacity(tmp_path):
    from feeder_free_store import FreeFareFeed
    store = FeederStore(tmp_path/'quotes.db')
    control = FreeFareFeed(store)
    pages = GooglePageChecks(store)
    days = ['2026-09-16', DAY, '2026-09-18', '2026-09-19']
    hubs = ('BUD','WAW','BGY','GDN','MXP','PSA','RZE')
    ranked = [dict(hub=h, date=d) for d in days for h in hubs]
    report = {'opportunities':[dict(hub='BUD', id='one', wizz_legs=1, oldest_checked=NOW.isoformat(),
                                   first_departure=DAY+'T14:00:00+00:00', final_arrival=DAY+'T17:00:00+00:00')]}
    store.save_offer(parse(page_row())[0])
    fetch = Mock(return_value=[])
    control.set_google_enabled(False)
    assert not pages.due_days(report, ranked, days, now=NOW)
    assert pages.fill_gaps(report, ranked, days, now=NOW, fetcher=fetch) == []
    control.set_google_enabled(True)
    control.set_enabled(False)
    assert not pages.due_days(report, ranked, days, now=NOW)
    assert pages.fill_gaps(report, ranked, days, now=NOW, fetcher=fetch) == []
    control.set_enabled(True)
    assert pages.due_days(report, ranked, days, now=NOW) == days
    assert pages.status(NOW)['usage'] == 0
    checks = pages.fill_gaps(report, ranked, days, now=NOW, fetcher=fetch)
    assert [r['date'] for r in checks] == days
    assert checks[1]['hubs'] == list(hubs[1:6])  # already connected via BUD
    assert all(len(r['hubs']) == 5 for r in checks)
    assert not pages.due_days(report, ranked, days, now=NOW)
    assert not pages.fill_gaps(report, ranked, days, now=NOW, fetcher=fetch)
    assert fetch.call_count == 4 and not store.usage(NOW)['usage_24h']
    later = NOW + timedelta(hours=2)
    assert pages.due_days(report, ranked, days, now=later) == days[:2]
    more = pages.fill_gaps(report, ranked, days, now=later, fetcher=fetch)
    assert len(more) == 2 and more[0]['hubs'][:2] == ['PSA','RZE']
    assert pages.status(later)['usage'] == 6
    assert not pages.due_days(report, ranked, days, now=later)
    assert not pages.fill_gaps(report, ranked, days, now=later, fetcher=fetch)
    pages.check('WRO', DAY, now=later, fetcher=fetch)
    assert fetch.call_count == 7


def test_broad_gap_checks_prefer_selected_and_poorly_covered_days(tmp_path):
    from feeder_free_store import FreeFareFeed
    store = FeederStore(tmp_path/'quotes.db')
    FreeFareFeed(store)
    pages = GooglePageChecks(store)
    days = [DAY, '2026-09-18', '2026-09-19', '2026-09-20']
    hubs = ('BUD', 'WAW', 'BGY', 'GDN', 'MXP', 'PSA', 'RZE', 'KRK')
    ranked = [dict(hub=h, date=d) for d in days for h in hubs]
    report = dict(opportunities=[], all_destinations=True)
    covered = set()
    # The first two dates have two connected airports and the third has
    # one. On the fourth, a quote exists but its flight arrives too late.
    for day in days:
        for hub in (hubs[:2] if day in days[:2] else hubs[:1]):
            arrival = 'T15:00:00+00:00' if day == days[-1] else 'T09:30:00+00:00'
            store.save_offer(dict(parse(page_row())[0], destination=hub,
                                  departure=day+'T07:00:00+00:00', arrival=day+arrival))
            report['opportunities'].append(dict(
                hub=hub, id=hub+day, wizz_legs=1, oldest_checked=NOW.isoformat(),
                first_departure=day+'T14:00:00+00:00', final_arrival=day+'T17:00:00+00:00'))
            if day != days[-1]:
                covered.add((hub, day))
    order = [days[3], days[2], days[0], days[1]]
    assert pages.due_days(report, ranked, days, now=NOW, covered=covered) == order
    assert pages.due_days(report, ranked, days, now=NOW) == order
    report['preferred_day'] = days[1]
    assert pages.due_days(report, ranked, days, now=NOW) == [days[1], *order[:3]]
    assert pages.status(NOW)['usage'] == 0
    fetch = Mock(return_value=[])
    first = pages.fill_gaps(report, ranked, days, now=NOW, fetcher=fetch, limit=1)
    assert first[0]['date'] == days[1] and first[0]['hubs'] == list(hubs[2:7])
    # An explicit date cannot override the day cooldown.
    assert pages.due_days(report, ranked, days, now=NOW) == order[:3]
    pages.fill_gaps(report, ranked, days, now=NOW, fetcher=fetch)
    del report['preferred_day']
    later = NOW + timedelta(hours=2)
    last = pages.fill_gaps(report, ranked, days, now=later, fetcher=fetch)
    assert [r['date'] for r in last] == order[:2]
    assert last[0]['hubs'][:3] == list(hubs[5:])
    assert fetch.call_count == pages.status(later)['automatic'] == 6
    assert not pages.due_days(report, ranked, days, now=later)


def test_manual_groups_reuse_each_recent_pair_under_the_shared_lock(tmp_path):
    store = FeederStore(tmp_path/'quotes.db')
    pages, other = GooglePageChecks(store), GooglePageChecks(store)
    fetch = Mock(return_value=[])
    pages.check(('BUD', 'WAW'), DAY, now=NOW, fetcher=fetch)
    # Cached airports at the start and middle must neither suppress
    # unqueried airports nor consume any more slots themselves.
    result = other.check(['WAW', 'GDN', 'BUD', 'MXP', 'GDN'], DAY, now=NOW, fetcher=fetch)
    assert fetch.call_args.args == (('GDN', 'MXP'), DAY) and 'GDN / MXP' in result
    note = pages.check(('GDN', 'BUD', 'MXP'), DAY, now=NOW, fetcher=fetch)
    assert 'recently' in note and other.check('GDN', DAY, now=NOW, fetcher=fetch) == result
    with pytest.raises(ValueError):
        pages.check(('BUD', 'WAW', 'MXP', 'GDN', 'PSA', 'BGY'), DAY, now=NOW, fetcher=fetch)
    assert fetch.call_count == pages.status(NOW)['usage'] == 2
    assert pages.status(NOW)['automatic'] == 0
    # A refusal for the one remaining airport also pauses other manual groups.
    fetch.side_effect = PageError('blocked')
    pages.check(('BGY', 'GDN', 'BUD'), DAY, now=NOW, fetcher=fetch)
    assert fetch.call_args.args == ('BGY', DAY)
    assert 'browser' in other.check(('BUD', 'PSA'), DAY, now=NOW, fetcher=fetch)
    assert fetch.call_count == 3


def test_consent_stops_automatic_groups_and_optional_api_still_covers_four_days(tmp_path, monkeypatch):
    from feeder_free_store import FreeFareFeed
    store = FeederStore(tmp_path/'quotes.db')
    FreeFareFeed(store)
    pages = GooglePageChecks(store)
    days = ['2026-09-16', DAY, '2026-09-18', '2026-09-19']
    ranked = [dict(hub=h, date=d) for d in days for h in ('BUD','WAW','BGY','GDN','MXP','PSA')]
    report = dict(window_start=days[0], window_end=days[-1], opportunities=[dict(hub='BUD')])
    fetch = Mock(side_effect=PageError('blocked'))
    result = pages.fill_gaps(report, ranked, days, now=NOW, fetcher=fetch)
    assert len(result) == 1 and fetch.call_count == 1 and result[0]['state'] == 'blocked'
    assert not pages.due_days(report, ranked, days, now=NOW+timedelta(hours=5))
    assert not pages.fill_gaps(report, ranked, days, now=NOW+timedelta(hours=5), fetcher=fetch)
    api = Mock(return_value=[])
    monkeypatch.setattr(feeder_automation, 'rank_feeder_targets', lambda *a, **kw: ranked)
    summary = feeder_automation.run_auto_checks(store, report, 'test-key', now=NOW, bundle=True, fetcher=api)
    assert summary['checked_count'] == 4 and summary['automatic_24h'] == 4
    assert [c.args[1] for c in api.call_args_list] == days
    assert all(len(c.args[0]) == 5 for c in api.call_args_list)
    again = feeder_automation.run_auto_checks(store, report, 'test-key', now=NOW+timedelta(hours=6),
                                               bundle=True, fetcher=api)
    assert again['checked_count'] == 2 and api.call_count == 6


def test_successful_google_group_leaves_api_to_discover_the_other_hubs(tmp_path, monkeypatch):
    from feeder_free_store import FreeFareFeed
    store = FeederStore(tmp_path/'quotes.db')
    FreeFareFeed(store)
    pages = GooglePageChecks(store)
    ranked = [dict(hub=hub, date=DAY) for hub in ('BUD','WAW','BGY','GDN','MXP','PSA','RZE')]
    report = dict(window_start='2026-09-16', window_end='2026-09-19', opportunities=[dict(hub='BUD')])
    pages.fill_gaps(report, ranked, [DAY], now=NOW, fetcher=Mock(return_value=[]))
    monkeypatch.setattr(feeder_automation, 'rank_feeder_targets', lambda *a, **kw: ranked)
    api = Mock(return_value=[])
    feeder_automation.run_auto_checks(store, report, 'test-key', now=NOW, bundle=True, fetcher=api)
    assert api.call_args.args[0][:2] == ('PSA', 'RZE')


def test_legacy_page_cache_keeps_manual_reservations_and_pause_after_update(tmp_path):
    from feeder_free_store import FreeFareFeed
    store = FeederStore(tmp_path/'quotes.db')
    with store._connection() as db:
        db.execute('''CREATE TABLE google_page_checks (
            id INTEGER PRIMARY KEY, hub TEXT NOT NULL, day TEXT NOT NULL,
            started REAL NOT NULL, until REAL NOT NULL, state TEXT NOT NULL, note TEXT NOT NULL)''')
        db.execute('''INSERT INTO google_page_checks(hub,day,started,until,state,note)
            VALUES('BUD',?,?,?,'blocked','Paused by Google')''', (DAY, NOW.timestamp(), NOW.timestamp()+3600))
    control = FreeFareFeed(store)
    control.set_google_enabled(False)
    pages = GooglePageChecks(store)
    assert pages.status(NOW)['usage'] == 1 and pages.status(NOW)['automatic'] == 0
    assert GooglePageChecks(store).status(NOW)['pause'] == 'Paused by Google'
    assert not FreeFareFeed(store).status(NOW)['google_enabled']
