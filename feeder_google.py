"""Read one public Google Flights page. No sign-in, script execution or retries."""
import base64
import binascii
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import re
import time
from urllib.parse import urlencode

import requests

from feeder_catalog import BY_CODE as CARRIERS, fare_zone
from feeder_ryanair import _observation, FreeFeedError
from feeder_store import _departure_date, _query
from feeder_trips import match_feeders, normalize_offer
from short_trips import UK_ZONE

SOURCE = 'Google Flights (indicative)'
MAX_BYTES = 5 * 1024 * 1024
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


def _airports(hub, day):
    hubs = hub if isinstance(hub, (list, tuple)) else (hub,)
    if not 1 <= len(hubs) <= 5:
        raise ValueError('Choose between one and five airports.')
    return tuple(dict.fromkeys(_query(code, day)[0] for code in hubs))


def search_url(hub, day):
    """Fixed-size fields for one adult, one way, economy, no stops, exact IATA codes."""
    hubs = _airports(hub, day)
    # One repeated arrival field per airport. At most five fit this search
    # and keep every length in this particular encoding below 128 bytes.
    segment = (b'\x12\x0a' + day.encode('ascii') + b'\x28\x00'
               + b'\x6a\x07\x08\x01\x12\x03MAN'
               + b''.join(b'\x72\x07\x08\x01\x12\x03' + code.encode('ascii') for code in hubs))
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


def parse_page(html, hub, day, observed, now, *, include_over_budget=False):
    """Validate exact flights before selecting prices for matching or display."""
    hubs = _airports(hub, day)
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
            if leg[3] != 'MAN' or leg[6] not in hubs:
                continue
            destination = leg[6]
            departure = _clock(leg[20], leg[8])
            if departure[:10] != day:
                continue
            arrival = _clock(leg[21], leg[10])
            code, number = leg[22][:2]
            if not re.fullmatch(r'[A-Z0-9]{2}', code) or not re.fullmatch(r'[0-9]{1,4}', number):
                continue
            price = _pounds(row[1])
            if code not in CARRIERS:
                verified += 1
                continue
            item = normalize_offer({
                'origin': 'MAN', 'destination': destination, 'airline': CARRIERS[code],
                'flight_number': code + number, 'departure': departure, 'arrival': arrival,
                'price_gbp': price, 'currency': 'GBP', 'observed_at': observed,
                'source': SOURCE, 'booking_url': search_url(destination, day)}, now=now)
            dep, arr = (datetime.fromisoformat(item[k]) for k in ('departure', 'arrival'))
            if type(leg[11]) is not int or (arr - dep).total_seconds() != leg[11] * 60:
                continue
            verified += 1
            if dep <= now or (price >= 40 and not include_over_budget):
                continue
            key = (destination, item['flight_number'], item['departure'], item['arrival'])
            if key not in offers or price < Decimal(offers[key]['price_gbp']):
                offers[key] = item
        except (ValueError, TypeError, IndexError, KeyError, OverflowError, binascii.Error):
            continue
    if not verified:
        raise PageError()
    return list(offers.values())


def fetch_google(hub, day, *, now=None, session=None):
    now = now or datetime.now(timezone.utc)
    if not all(fare_zone(code) for code in _airports(hub, day)):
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
            # The board needs prices outside the connection budget too. In
            # particular a newer, higher price can supersede a cheap quote.
            return parse_page(body.decode('utf-8'), hub, day, observed, now, include_over_budget=True)
    except requests.RequestException:
        raise PageError('network') from None
    except (UnicodeError, FreeFeedError, OverflowError):
        raise PageError() from None


class GooglePageChecks:
    """Share public page checks and refusals across Termux and browser tabs."""
    LIMIT = 8
    AUTOMATIC_LIMIT = 6
    CACHE = 2 * 3600

    def __init__(self, store):
        self.store = store
        with store._connection() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS google_page_checks (
                id INTEGER PRIMARY KEY, hub TEXT NOT NULL, day TEXT NOT NULL,
                started REAL NOT NULL, until REAL NOT NULL,
                state TEXT NOT NULL, note TEXT NOT NULL)''')
            db.execute('BEGIN IMMEDIATE')
            if 'automatic' not in {r['name'] for r in db.execute('PRAGMA table_info(google_page_checks)')}:
                db.execute('ALTER TABLE google_page_checks ADD COLUMN automatic INTEGER NOT NULL DEFAULT 0')

    def _plan(self, db, stamp):
        rows = db.execute('''SELECT * FROM google_page_checks
            WHERE started>? OR until>? ORDER BY id DESC''', (stamp-86400, stamp)).fetchall()
        recent, attempts, checked_days = {}, {}, set()
        for row in reversed(rows):
            for hub in row['hub'].split(','):
                pair = hub, row['day']
                attempts[pair] = row['started']
                if row['until'] > stamp and row['state'] == 'complete':
                    recent[pair] = row['note']
                    if row['automatic']:
                        checked_days.add(row['day'])
        pause = next((r['note'] for r in rows if r['until'] > stamp and r['state'] != 'complete'), '')
        if not pause and len(rows) >= self.LIMIT:
            pause = 'Today’s Google page checks are used. Open the dated search directly.'
        return dict(usage=len(rows), limit=self.LIMIT, pause=pause, recent=recent,
                    attempts=attempts, checked_days=checked_days,
                    automatic=sum(row['automatic'] for row in rows))

    def status(self, now=None):
        now = now or datetime.now(timezone.utc)
        with self.store._connection() as db:
            return self._plan(db, now.timestamp())

    def check(self, hub, day, *, now=None, fetcher=None):
        return self._check(hub, day, now=now, fetcher=fetcher, automatic=False)['message']

    @staticmethod
    def _automatic_enabled(db):
        # Until FreeFareFeed has initialised the shared switches, only explicit
        # page checks are allowed. Planning must not set up or change settings.
        if not any(row['name'] == 'google_enabled' for row in db.execute('PRAGMA table_info(free_fare_settings)')):
            return False
        row = db.execute('SELECT enabled AND google_enabled FROM free_fare_settings WHERE id=1').fetchone()
        return bool(row and row[0])

    def _due_groups(self, report, ranked, days, current, *, covered=None):
        with self.store._connection() as db:
            if not self._automatic_enabled(db):
                return []
            status = self._plan(db, current.timestamp())
        slots = min(self.LIMIT - status['usage'], self.AUTOMATIC_LIMIT - status['automatic'])
        if not days or status['pause'] or slots <= 0:
            return []
        # The status page already matched its entire saved snapshot. A live
        # check always recomputes coverage independently before reservation.
        if covered is None:
            saved = self.store.list_offers(from_day=current.astimezone(UK_ZONE).date().isoformat(),
                                           include_past_manual=False)
            matches = match_feeders(report, saved, now=current,
                                    min_transfer_minutes=report.get('min_transfer_minutes', 180),
                                    max_layover_minutes=report.get('max_layover_minutes', 1440))
            covered = {(m['hub'], _departure_date(m['feeder'])) for m in matches}
        groups = {}
        for target in ranked:
            pair = hub, day = target['hub'], target['date']
            if (day in days and day not in status['checked_days'] and pair not in covered
                    and pair not in status['recent'] and fare_zone(hub)):
                groups.setdefault(day, {})[hub] = status['attempts'].get(pair, 0)
        # Only a usable connection covers a hub. Multiple onward routes from
        # it still count as one Manchester arrival. Spend scarce checks on
        # the requested date, then on dates with the fewest covered hubs.
        preferred = report.get('preferred_day')
        coverage = Counter(day for _, day in covered) if report.get('all_destinations') else Counter()
        ordered = sorted(groups, key=lambda d: (d != preferred, coverage[d], min(groups[d].values())))
        return [(day, sorted(groups[day], key=groups[day].get)[:5]) for day in ordered[:slots]]

    def due_days(self, report, ranked, days, *, now=None, covered=None):
        """List eligible automatic checks in priority order without reserving them."""
        current = now or datetime.now(timezone.utc)
        return [day for day, _ in self._due_groups(report, ranked, days, current, covered=covered)]

    def fill_gaps(self, report, ranked, days, *, now=None, fetcher=None, cancelled=None, limit=None):
        """Try one page per missing day, rotating airports before repeating a group."""
        current = now or datetime.now(timezone.utc)
        results = []
        for day, hubs in self._due_groups(report, ranked, days, current)[:limit]:
            if cancelled and cancelled():
                break
            result = self._check(hubs, day, now=now, fetcher=fetcher, automatic=True)
            if result['state'] == 'skipped':
                break
            results.append(result)
            if result['state'] != 'complete':
                break
        return results

    def _check(self, hub, day, *, now, fetcher, automatic):
        current = now or datetime.now(timezone.utc)
        stamp = current.timestamp()
        requested = _airports(hub, day)
        with self.store._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            plan = self._plan(db, stamp)
            if automatic and (not self._automatic_enabled(db) or day in plan['checked_days']
                              or plan['automatic'] >= self.AUTOMATIC_LIMIT):
                return {'state':'skipped'}
            # Another tab may have checked any part of a group while the
            # picker was open. Reuse those pairs regardless of input order.
            hubs = tuple(h for h in requested if (h, day) not in plan['recent'])
            if not hubs:
                note = (plan['recent'][(requested[0], day)] if len(requested) == 1 else
                        'Google Flights checked these airports recently. No new check was needed.')
                return {'state':'skipped', 'message':note}
            if plan['pause']:
                return {'state':'skipped', 'message':plan['pause']}
            db.execute('DELETE FROM google_page_checks WHERE started<=? AND until<=?', (stamp-86400, stamp))
            reservation = db.execute('''INSERT INTO google_page_checks(hub,day,started,until,state,note,automatic)
                VALUES(?,?,?,?,'running','A Google Flights check is already running.',?)''',
                (','.join(hubs), day, stamp, stamp+90, int(automatic))).lastrowid
        try:
            offers = (fetcher or fetch_google)(hubs if len(hubs) > 1 else hubs[0], day, now=current)
            if any(item['destination'] not in hubs or _departure_date(item) != day for item in offers):
                raise PageError()
            state, cooldown = 'complete', self.CACHE
            label = ' / '.join(hubs)
            cheap = sum(Decimal(item['price_gbp']) < 40 for item in offers)
            note = (f'Google Flights returned {len(offers)} fare(s) for {label}, {cheap} under £40.'
                    if offers else f'No supported direct fares for {label} in these results. Other times may still be available.')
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
                return {'state':'expired', 'message':'The check expired. Saved fares are unchanged.'}
            # A public page may show a subset. Never delete missing observations.
            for item in offers:
                self.store._put_offer(db, item, 'page:' + _query(item['destination'], day)[2], keep_newer=True)
        return {'state':state, 'message':note, 'date':day, 'hubs':list(hubs), 'offers':len(offers)}
