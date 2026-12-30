"""One user-requested, read-only flight search via Kiwi.com's public MCP service.

Only fixed protocol messages are sent. Never forward Wizz data, cookies, keys,
provider instructions, arbitrary methods or URLs supplied by the service.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
import re
import time

import requests

from feeder_catalog import BY_CODE, PROVIDER_NAMES, fare_airports, fare_zone
from feeder_provider import _local_clock
from feeder_ryanair import FreeFeedError, _observation
from feeder_store import _departure_date, _utc_now
from feeder_trips import KIWI_SOURCE, KIWI_TTL, MANCHESTER_DAYS, normalize_offer
from short_trips import UK_ZONE

ENDPOINT = 'https://mcp.kiwi.com/'
PROTOCOL = '2025-06-18'
MAX_BYTES = 1024 * 1024
UTC = timezone.utc
MESSAGES = {
    'blocked': 'Kiwi.com declined the search. Checks will pause for six hours. Saved fares are unchanged.',
    'network': 'Kiwi.com could not be reached. Saved fares are unchanged.',
    'format': 'Kiwi.com did not return verifiable flight details. Saved fares are unchanged.',
    'stale': 'Kiwi.com returned an old search. Saved fares are unchanged.',
}


class LookupError(Exception):
    def __init__(self, code='format'):
        self.code = code
        super().__init__(MESSAGES[code])


def lookup_days(now=None):
    today = _utc_now(now).astimezone(UK_ZONE).date()
    return [(today + timedelta(days=i)).isoformat() for i in range(MANCHESTER_DAYS)]


def _rpc(session, method, params, request_id, started):
    packet = {'jsonrpc': '2.0', 'method': method, 'params': params}
    if request_id is not None:
        packet['id'] = request_id
    with session.post(ENDPOINT, json=packet, stream=True, timeout=(4, 16),
                      allow_redirects=False) as response:
        if 300 <= response.status_code < 400 or response.status_code in (401, 403, 429):
            raise LookupError('blocked')
        if request_id is None and response.status_code in (200, 202, 204):
            return
        if response.status_code != 200:
            raise LookupError('network')
        mime = response.headers.get('Content-Type', '').split(';')[0].strip().lower()
        if mime not in ('application/json', 'text/event-stream'):
            raise LookupError()
        body = bytearray()
        for chunk in response.iter_content(16384):
            if time.monotonic() - started > 30 or len(body) + len(chunk) > MAX_BYTES:
                raise LookupError('network')
            body.extend(chunk)
        raw = body.decode('utf-8')
        if mime == 'text/event-stream':
            # Only consume the response to this request, never server requests.
            payloads = ['\n'.join(line[5:].lstrip() for line in event.splitlines()
                                  if line.startswith('data:'))
                        for event in raw.replace('\r\n', '\n').split('\n\n')]
        else:
            payloads = [raw]
        for payload in payloads:
            if not payload:
                continue
            reply = json.loads(payload)
            if not isinstance(reply, dict) or reply.get('id') != request_id:
                continue
            result = reply.get('result')
            if (reply.get('jsonrpc') != '2.0' or 'error' in reply or not isinstance(result, dict)
                    or result.get('isError')):
                raise LookupError()
            return result, response.headers
        raise LookupError()


def _offer(row, hub, days, observed, now, inbound):
    start, end = (hub, 'MAN') if inbound else ('MAN', hub)
    if (not isinstance(row, dict) or row.get('tripType') != 'oneway' or row.get('inbound')
            or row.get('currency', 'GBP') != 'GBP' or type(row.get('price')) not in (int, float)):
        raise ValueError
    leg = row['outbound']
    if (not isinstance(leg, dict) or leg['route'] != [start, end] or leg['stops'] != 0
            or not isinstance(leg['segments'], list) or len(leg['segments']) != 1):
        raise ValueError
    segment = leg['segments'][0]
    if not isinstance(segment, dict):
        raise ValueError
    for part in (leg, segment):
        if (part['from'] != start or part['to'] != end or part['cabinClass'] != 'Economy'
                or part['departureTime'] != leg['departureTime'] or part['arrivalTime'] != leg['arrivalTime']
                or type(part['durationSeconds']) is not int or part['durationSeconds'] != row['totalDurationSeconds']):
            raise ValueError
    departure = _local_clock(leg['departureTime'], fare_zone(hub) if inbound else UK_ZONE)
    arrival = _local_clock(leg['arrivalTime'], UK_ZONE if inbound else fare_zone(hub))
    if (departure.date().isoformat() not in days or
            (arrival.astimezone(UTC) - departure.astimezone(UTC)).total_seconds() != leg['durationSeconds']):
        raise ValueError
    code = segment['carrier']
    number = ''.join(segment['flightNumber'].upper().split())
    if not re.fullmatch(r'[A-Z0-9]{2}[0-9]{1,4}', number) or number[:2] != code:
        raise ValueError
    if departure <= now or code not in BY_CODE:
        return None
    airline = PROVIDER_NAMES.get(str(segment.get('carrierName', '')).strip().casefold())
    if not airline or code not in airline[1]:
        raise ValueError
    # Keep only the provider's short links. Never follow, log or embed them.
    url = row.get('bookingUrl')
    if not isinstance(url, str) or not re.fullmatch(r'https://(?:www\.)?kiwi\.com/u/[a-zA-Z0-9_-]{1,80}', url):
        url = ''
    return normalize_offer(dict(origin=start, destination=end, airline=BY_CODE[code],
        flight_number=number, departure=departure.isoformat(), arrival=arrival.isoformat(),
        price_gbp=row['price'], currency='GBP', source=KIWI_SOURCE, observed_at=observed,
        baggage=row.get('baggage'), booking_url=url), now=now, inbound=inbound)


def parse_results(data, hub, days, observed, now, *, inbound=False):
    """Treat an empty set, a partial list and a schema failure differently."""
    if (not isinstance(data, dict) or data.get('error') or data.get('currency') != 'GBP'
            or data.get('passengers') != {'adults': 1, 'children': 0, 'infants': 0}
            or not isinstance(data.get('itineraries'), list)
            or data.get('resultsCount') != len(data['itineraries']) or len(data['itineraries']) > 200):
        raise LookupError()
    offers, invalid = {}, 0
    for row in data['itineraries']:
        try:
            item = _offer(row, hub, days, observed, now, inbound)
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
            invalid += 1
            continue
        if not item:
            continue
        identity = (item['flight_number'], item['departure'], item['arrival'])
        if identity not in offers or Decimal(item['price_gbp']) < Decimal(offers[identity]['price_gbp']):
            offers[identity] = item
    if invalid and not offers:
        raise LookupError()
    return list(offers.values()), bool(invalid)


def _validate_search(hub, days, current, inbound=False):
    window = lookup_days(current)
    if inbound and hub in fare_airports() and fare_zone(hub):
        today = current.astimezone(fare_zone(hub)).date()
        if len(days) != 1 or days[0] not in [(today + timedelta(days=i)).isoformat() for i in range(MANCHESTER_DAYS)]:
            raise ValueError('Choose one of the next four local departure dates.')
        return
    if hub not in fare_airports() or (list(days) != window and (len(days) != 1 or days[0] not in window)):
        raise ValueError('Choose a listed airport and a current Manchester departure date.')


def fetch_kiwi(hub, days, *, now=None, session=None, inbound=False):
    current = _utc_now(now)
    _validate_search(hub, days, current, inbound)
    arguments = dict(flyFrom=hub if inbound else 'MAN', flyTo='MAN' if inbound else hub, departureDate=date.fromisoformat(days[0]).strftime('%d/%m/%Y'),
                     adults=1, currency='GBP', cabinClass='M', max_sector_stopovers=0)
    if len(days) > 1:
        arguments['departureDateTo'] = date.fromisoformat(days[-1]).strftime('%d/%m/%Y')
    started = time.monotonic()
    client = session or requests.Session()
    try:
        client.headers.update({'Accept': 'application/json, text/event-stream',
                               'User-Agent': 'AYCF-Personal-Planner/1.0'})
        info, headers = _rpc(client, 'initialize', {
            'protocolVersion': PROTOCOL, 'capabilities': {},
            'clientInfo': {'name': 'AYCF-personal-planner', 'version': '1.0'}}, 1, started)
        if info.get('protocolVersion') != PROTOCOL or 'tools' not in info.get('capabilities', {}):
            raise LookupError()
        client.headers['MCP-Protocol-Version'] = PROTOCOL
        if headers.get('Mcp-Session-Id'):
            client.headers['Mcp-Session-Id'] = headers['Mcp-Session-Id']
        _rpc(client, 'notifications/initialized', {}, None, started)
        result, headers = _rpc(client, 'tools/call', {'name': 'search-flight', 'arguments': arguments}, 2, started)
        observed = _observation(headers, current)
        if current - datetime.fromisoformat(observed) >= KIWI_TTL:
            raise LookupError('stale')
        return parse_results(result.get('structuredContent'), hub, days, observed, current, inbound=inbound)
    except requests.RequestException:
        raise LookupError('network') from None
    except (ValueError, TypeError, OverflowError, RecursionError, FreeFeedError):
        raise LookupError() from None
    finally:
        if session is None:
            client.close()


class KiwiChecks:
    """One search at a time across tabs. No scheduled work or API credits."""
    LIMIT = 24
    LEASE = 90

    def __init__(self, store):
        self.store = store
        with store._connection() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS kiwi_home (
                hub TEXT NOT NULL, day TEXT NOT NULL, expires REAL NOT NULL,
                offers TEXT NOT NULL, PRIMARY KEY (hub,day))''')
            db.execute('''CREATE TABLE IF NOT EXISTS kiwi_checks (
                id INTEGER PRIMARY KEY, hub TEXT NOT NULL, first_day TEXT NOT NULL,
                last_day TEXT NOT NULL, started REAL NOT NULL, until REAL NOT NULL,
                state TEXT NOT NULL, note TEXT NOT NULL)''')

    def _status(self, db, hub, days, stamp):
        rows = db.execute('''SELECT * FROM kiwi_checks WHERE started > ? OR until > ?
                           ORDER BY id DESC''', (stamp-86400, stamp)).fetchall()
        item = next((row for row in rows if (row['hub'], row['first_day'], row['last_day'])
                     == (hub, days[0], days[-1])), None)
        pause = next((row['note'] for row in rows if row['until'] > stamp
                      and row['state'] in ('running', 'blocked', 'error')), '')
        if not pause and len(rows) >= self.LIMIT:
            pause = 'The daily Kiwi.com search limit has been reached. Saved fares remain available.'
        if not pause and rows and stamp - rows[0]['started'] < 3:
            pause = 'Please allow three seconds between Kiwi.com searches.'
        active = item and item['until'] > stamp
        cached = bool(active and item['state'] == 'complete')
        return dict(usage=len(rows), limit=self.LIMIT, pause=pause, cached=cached,
                    note=item['note'] if active else '',
                    checked=datetime.fromtimestamp(item['started'], UTC).isoformat() if cached else None)

    def status(self, hub, days, *, now=None):
        with self.store._connection() as db:
            return self._status(db, hub, days, _utc_now(now).timestamp())

    def home_fares(self, hub, day, *, now=None):
        current = _utc_now(now)
        with self.store._connection() as db:
            row = db.execute('SELECT offers FROM kiwi_home WHERE hub=? AND day=? AND expires>?',
                             (hub, day, current.timestamp())).fetchone()
        if not row:
            return []
        return [item for item in json.loads(row['offers'])
                if datetime.fromisoformat(item['departure']) > current and
                current - datetime.fromisoformat(item['observed_at']) < KIWI_TTL]

    def check(self, hub, days, *, now=None, fetcher=None, inbound=False):
        current = _utc_now(now)
        _validate_search(hub, days, current, inbound)
        stamp = current.timestamp()
        # Distinct search identities, one shared request allowance and cooldown.
        key = 'home:' + hub if inbound else hub
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            status = self._status(db, key, days, stamp)
            if status['cached'] or status['pause']:
                return status['note'] if status['cached'] else status['pause']
            db.execute('DELETE FROM kiwi_checks WHERE started <= ? AND until <= ?', (stamp-86400, stamp))
            reservation = db.execute('''INSERT INTO kiwi_checks
                (hub,first_day,last_day,started,until,state,note)
                VALUES(?,?,?,?,?,'running','A Kiwi.com search is already in progress.')''',
                (key, days[0], days[-1], stamp, stamp+self.LEASE)).lastrowid
        try:
            options = {'inbound': True} if inbound else {}
            offers, partial = (fetcher or fetch_kiwi)(hub, days, now=current, **options)
            offers = [normalize_offer(item, now=current, inbound=inbound) for item in offers]
            def departure_day(item):
                if inbound:
                    return datetime.fromisoformat(item['departure']).astimezone(fare_zone(hub)).date().isoformat()
                return _departure_date(item)
            if any(item['origin' if inbound else 'destination'] != hub or departure_day(item) not in days
                   or item['source'] != KIWI_SOURCE for item in offers):
                raise LookupError()
            state = 'complete'
            until = stamp + KIWI_TTL.total_seconds()
            note = (f"Kiwi.com returned {len(offers)} direct fare{'s' if len(offers) != 1 else ''}."
                    if offers else 'Kiwi.com returned no matching direct fares. Other flights may be available.')
            if partial:
                note += ' Some results could not be verified.'
        except LookupError as exc:
            state, offers, note = ('blocked' if exc.code == 'blocked' else 'error'), [], str(exc)
        except Exception:
            state, offers, note = 'error', [], MESSAGES['format']
        finished = current if now is not None else _utc_now()
        if state != 'complete':
            until = finished.timestamp() + (21600 if state == 'blocked' else 300)
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            if not db.execute('''UPDATE kiwi_checks SET state=?, until=?, note=?
                    WHERE id=? AND state='running' AND until>?''',
                    (state, until, note, reservation, finished.timestamp())).rowcount:
                return 'The search expired. Saved fares are unchanged.'
            if inbound:
                db.execute('DELETE FROM kiwi_home WHERE expires<=?', (finished.timestamp(),))
                if state == 'complete':
                    expiry = min([until] + [(datetime.fromisoformat(item['observed_at']) + KIWI_TTL).timestamp()
                                            for item in offers])
                    db.execute('INSERT OR REPLACE INTO kiwi_home VALUES (?,?,?,?)',
                               (hub, days[0], expiry, json.dumps(offers)))
                    db.execute("UPDATE kiwi_checks SET until=? WHERE id=?", (expiry, reservation))
                return note
            # Results are a selection. A missing row is not a sold-out signal.
            for item in offers:
                key = 'kiwi:MAN:' + hub + ':' + _departure_date(item)
                self.store._put_offer(db, item, key, keep_newer=True)
        return note
