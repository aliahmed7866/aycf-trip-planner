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
