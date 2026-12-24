"""Read one public Google Flights page. No sign-in, script execution or retries."""
import base64
import binascii
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import re
import time
from urllib.parse import urlencode

import requests

from feeder_ryanair import _observation, FreeFeedError
from feeder_store import _query
from feeder_trips import normalize_offer
from short_trips import airport_zone

SOURCE = 'Google Flights (indicative)'
MAX_BYTES = 5 * 1024 * 1024
CARRIERS = {code: 'Ryanair' for code in ('FR', 'RK', 'RR', 'AL', 'OE')}
CARRIERS.update({code: 'easyJet' for code in ('U2', 'EC', 'DS')})
MESSAGES = {
    'blocked': 'Google needs a browser or has limited checks. Use the dated links below. Direct Google page checks pause for six hours.',
    'network': 'Google Flights could not be reached. Saved fares are unchanged.',
    'format': 'The page did not show verifiable flight data. Open the dated search to check it yourself.',
    'stale': 'Google returned an old result. Saved prices have been left alone.',
}


class PageError(Exception):
    def __init__(self, code='format'):
        self.code = code
        super().__init__(MESSAGES[code])


def search_url(hub, day):
    """Fixed-size fields for one adult, one way, economy, no stops, exact IATA codes."""
    hub, day, _ = _query(hub, day)
    # tfs uses length-delimited fields. The date and both airport codes have
    # fixed ASCII lengths, so every length in this specific query fits one byte.
    segment = (b'\x12\x0a' + day.encode('ascii') + b'\x28\x00'
               + b'\x6a\x07\x08\x01\x12\x03MAN'
               + b'\x72\x07\x08\x01\x12\x03' + hub.encode('ascii'))
    query = (b'\x08\x1c\x10\x02\x1a' + bytes([len(segment)]) + segment
             + b'\x40\x01\x48\x01\x70\x01\x98\x01\x02')
    return 'https://www.google.com/travel/flights?' + urlencode({
        'tfs': base64.urlsafe_b64encode(query).decode().rstrip('='),
        'hl': 'en-GB', 'gl': 'GB', 'curr': 'GBP'})


def skyscanner_url(hub, day):
    hub, day, _ = _query(hub, day)
    stamp = date.fromisoformat(day).strftime('%y%m%d')
    return f'https://www.skyscanner.net/transport/flights/man/{hub.lower()}/{stamp}/?' + urlencode({
        'adultsv2': 1, 'cabinclass': 'economy', 'rtn': 0, 'preferdirects': 'true',
        'outboundaltsenabled': 'false', 'inboundaltsenabled': 'false', 'currency': 'GBP'})


def _pounds(price):
    """The display value is rounded. Verify GBP and pence in the same price block."""
    rounded, token = price[0][1], price[1]
    if type(rounded) is not int or not isinstance(token, str) or len(token) > 8192:
        raise ValueError
    raw = base64.b64decode(token + '=' * (-len(token) % 4), altchars=b'-_', validate=True)
    amounts = re.findall(rb'\x08((?:[\x80-\xff]{0,4})[\x00-\x7f])\x10\x02\x1a\x03([A-Z]{3})', raw)
    if len(amounts) != 1 or amounts[0][1] != b'GBP':
        raise ValueError
    pennies = sum((byte & 127) << (index * 7) for index, byte in enumerate(amounts[0][0]))
    if pennies <= 0 or abs(rounded * 100 - pennies) > 99:
        raise ValueError
    return Decimal(pennies) / 100


def _clock(calendar, clock):
    if not isinstance(calendar, list) or len(calendar) != 3 or any(type(x) is not int for x in calendar):
        raise ValueError
    if not isinstance(clock, list) or len(clock) not in (1, 2):
        raise ValueError
    # Midnight and zero minutes can be omitted/defaulted in the page data.
    hour = 0 if clock[0] is None else clock[0]
    minute = clock[1] if len(clock) == 2 else 0
    if type(hour) is not int or type(minute) is not int:
        raise ValueError
    return datetime(*calendar, hour, minute).isoformat()


_DATA = re.compile(r"""AF_initDataCallback\(\s*\{\s*key\s*:\s*['"]ds:1['"][^{}]{0,250}?\bdata\s*:\s*""")


def parse_page(html, hub, day, observed, now):
    """Read only JSON from the page. Unrecognised data is never treated as sold out."""
    match = _DATA.search(html)
    if not match:
        if any(marker in html.lower() for marker in ('consent.google', 'unusual traffic', 'recaptcha', 'before you continue')):
            raise PageError('blocked')
        raise PageError()
    try:
        data = json.JSONDecoder().raw_decode(html, match.end())[0]
        if not isinstance(data, list):
            raise ValueError
        rows = []
        for group in data[2:4]:
            if group:
                if not isinstance(group, list) or not isinstance(group[0], list):
                    raise ValueError
                rows.extend(group[0])
        if not rows or len(rows) > 500:
            raise ValueError
    except (ValueError, IndexError, TypeError, RecursionError):
        raise PageError() from None

    offers, verified = {}, 0
    for row in rows:
        try:
            legs = row[0][2]
            if not isinstance(legs, list) or len(legs) != 1:
                continue
            leg = legs[0]
            if leg[3] != 'MAN' or leg[6] != hub:
                continue
            departure = _clock(leg[20], leg[8])
            if departure[:10] != day:
                continue
            arrival = _clock(leg[21], leg[10])
            code, number = leg[22][:2]
            if not re.fullmatch(r'[A-Z0-9]{2}', code) or not re.fullmatch(r'[0-9]{1,4}', number):
                continue
            price = _pounds(row[1])
            if code not in CARRIERS or price >= 40:
                verified += 1
                continue
            item = normalize_offer({
                'origin': 'MAN', 'destination': hub, 'airline': CARRIERS[code],
                'flight_number': code + number, 'departure': departure, 'arrival': arrival,
                'price_gbp': price, 'currency': 'GBP', 'observed_at': observed,
                'source': SOURCE, 'booking_url': search_url(hub, day)}, now=now)
            dep, arr = (datetime.fromisoformat(item[k]) for k in ('departure', 'arrival'))
            if type(leg[11]) is not int or (arr - dep).total_seconds() != leg[11] * 60:
                continue
            verified += 1
            if dep <= now:
                continue
            key = (item['flight_number'], item['departure'], item['arrival'])
            if key not in offers or price < Decimal(offers[key]['price_gbp']):
                offers[key] = item
        except (ValueError, TypeError, IndexError, KeyError, OverflowError, binascii.Error):
            continue
    if not verified:
        raise PageError()
    return list(offers.values())


def fetch_google(hub, day, *, now=None, session=None):
    now = now or datetime.now(timezone.utc)
    if not airport_zone(hub):
        raise PageError()
    started = time.monotonic()
    try:
        with (session or requests).get(search_url(hub, day), stream=True, timeout=(4, 9),
                allow_redirects=False, headers={'Accept': 'text/html',
                'User-Agent': 'AYCF-Personal-Planner/1.0'}) as response:
            if 300 <= response.status_code < 400 or response.status_code in (401, 403, 429):
                raise PageError('blocked')
            if response.status_code != 200:
                raise PageError('network')
            if 'text/html' not in response.headers.get('Content-Type', '').lower():
                raise PageError()
            observed = _observation(response.headers, now)
            if (now - datetime.fromisoformat(observed)).total_seconds() >= 21600:
                raise PageError('stale')
            body = bytearray()
            for chunk in response.iter_content(65536):
                if len(body) + len(chunk) > MAX_BYTES or time.monotonic() - started > 16:
                    raise PageError()
                body.extend(chunk)
            return parse_page(body.decode('utf-8'), hub, day, observed, now)
    except requests.RequestException:
        raise PageError('network') from None
    except (UnicodeError, FreeFeedError, OverflowError):
        raise PageError() from None


class GooglePageChecks:
    """On-demand checks only. Share reservations and any refusal across tabs."""
    LIMIT = 8
    CACHE = 2 * 3600

    def __init__(self, store):
        self.store = store
        with store._connection() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS google_page_checks (
                id INTEGER PRIMARY KEY, hub TEXT NOT NULL, day TEXT NOT NULL,
                started REAL NOT NULL, until REAL NOT NULL,
                state TEXT NOT NULL, note TEXT NOT NULL)''')

    def _plan(self, db, stamp):
        rows = db.execute('''SELECT * FROM google_page_checks
            WHERE started>? OR until>? ORDER BY id DESC''', (stamp-86400, stamp)).fetchall()
        recent = {(r['hub'], r['day']): r['note'] for r in reversed(rows)
                  if r['until'] > stamp and r['state'] == 'complete'}
        pause = next((r['note'] for r in rows if r['until'] > stamp and r['state'] != 'complete'), '')
        if not pause and len(rows) >= self.LIMIT:
            pause = 'Today’s Google page checks are used. Open the dated search directly.'
        return dict(usage=len(rows), limit=self.LIMIT, pause=pause, recent=recent)

    def status(self, now=None):
        now = now or datetime.now(timezone.utc)
        with self.store._connection() as db:
            return self._plan(db, now.timestamp())

    def check(self, hub, day, *, now=None, fetcher=None):
        current = now or datetime.now(timezone.utc)
        stamp = current.timestamp()
        hub, day, key = _query(hub, day)
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            plan = self._plan(db, stamp)
            note = plan['recent'].get((hub, day)) or plan['pause']
            if note:
                return note
            db.execute('DELETE FROM google_page_checks WHERE started<=? AND until<=?', (stamp-86400, stamp))
            reservation = db.execute('''INSERT INTO google_page_checks(hub,day,started,until,state,note)
                VALUES(?,?,?,?,'running','A Google Flights check is already running.')''',
                (hub, day, stamp, stamp+90)).lastrowid
        try:
            offers = (fetcher or fetch_google)(hub, day, now=current)
            state, cooldown = 'complete', self.CACHE
            note = (f'Google Flights returned {len(offers)} qualifying fare(s) to {hub}. Only flights that fit appear in connections.'
                    if offers else f'No qualifying fare to {hub} in the returned results. Other times may still be available.')
        except PageError as exc:
            offers, state, note = [], exc.code, str(exc)
            cooldown = 21600 if exc.code == 'blocked' else 1800
        except Exception:
            offers, state, note, cooldown = [], 'format', MESSAGES['format'], 1800
        finished = stamp if now is not None else time.time()
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            if not db.execute('''UPDATE google_page_checks SET state=?, until=?, note=?
                    WHERE id=? AND state='running' AND until>?''',
                    (state, finished+cooldown, note, reservation, finished)).rowcount:
                return 'The check expired. Saved fares are unchanged.'
            # A public page may show a subset. Never delete missing observations.
            for item in offers:
                self.store._put_offer(db, item, 'page:' + key)
        return note
