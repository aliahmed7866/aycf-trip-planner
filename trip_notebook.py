"""Local itinerary snapshots and portable exports; no network or extra packages."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
import math
import os
import re
from pathlib import Path
import sqlite3

from airport_catalog import airport_code, country_for
from short_trips import estimate_aycf_fees, flight_local_times, leg_evidence
from scan_scope import AIRPORT_GROUPS, normalize_name

UTC = timezone.utc
MAX_TRIPS = 100
PAIR_MIN_HOURS = 2


def _text(value, limit=120):
    if not isinstance(value, str):
        raise ValueError('Invalid trip text. Search again and save a current result.')
    return ' '.join(value.split())[:limit]


def _aware(value):
    if not isinstance(value, str) or len(value) > 40:
        raise ValueError('Missing timezone information.')
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None or stamp.utcoffset() is None:
        raise ValueError('Missing timezone information.')
    try:
        stamp.astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ValueError('Flight date is out of range.') from exc
    return stamp


def _number(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 10000 or not math.isfinite(value):
        raise ValueError('Invalid trip duration.')
    return round(value, 1)


def _money(value):
    amount = str(value)
    if not re.fullmatch(r'[0-9]{1,6}(?:[.][0-9]{1,2})?', amount):
        raise ValueError('Invalid saved fare.')
    return amount


def normalize_snapshot(value):
    if not isinstance(value, dict) or value.get('kind') not in {'route', 'roundtrip', 'manchester'}:
        raise ValueError('Choose a route or short trip to save.')
    raw = value.get('legs')
    if not isinstance(raw, list) or not 1 <= len(raw) <= 6:
        raise ValueError('A saved trip must contain between one and six flights.')
    legs = []
    for item in raw:
        if not isinstance(item, dict):
            raise ValueError('Invalid flight details.')
        leg = {key: _text(item.get(key, '')) for key in ('origin', 'destination', 'flight_code', 'departure', 'arrival')}
        if not all(leg[key] for key in ('origin', 'destination', 'departure', 'arrival')):
            raise ValueError('Flight details are incomplete.')
        dep, arr = item.get('departure_iso'), item.get('arrival_iso')
        if dep or arr:
            start, end = _aware(dep), _aware(arr)
            if not timedelta(0) < end - start <= timedelta(hours=18):
                raise ValueError('Flight times are inconsistent.')
            leg.update(departure_iso=start.isoformat(), arrival_iso=end.isoformat(),
                       departure=start.strftime('%a %d %b %Y %H:%M'), arrival=end.strftime('%a %d %b %Y %H:%M'))
        else:
            leg.update(departure_iso=None, arrival_iso=None)
        checked = item.get('checked_utc')
        try:
            checked = _aware(checked).astimezone(UTC).isoformat() if checked else None
        except ValueError:
            checked = None
        leg['checked_utc'] = checked
        leg['check_complete'] = item.get('check_complete') is True
        legs.append(leg)
    # Reject overlapping or reversed legs when exact instants are available.
    for previous, following in zip(legs, legs[1:]):
        if previous['arrival_iso'] and following['departure_iso']:
            if _aware(following['departure_iso']) < _aware(previous['arrival_iso']):
                raise ValueError('Flights must be in travel order without overlaps.')
    outbound_count = value.get('outbound_count', len(legs))
    if type(outbound_count) is not int or not 1 <= outbound_count <= len(legs):
        raise ValueError('Invalid outbound flights.')
    if value['kind'] == 'roundtrip' and outbound_count == len(legs):
        raise ValueError('A round trip needs return flights.')
    title = (legs[outbound_count - 1]['destination'] + ' return trip' if value['kind'] == 'roundtrip'
             else legs[0]['origin'] + ' → ' + legs[-1]['destination'])
    snapshot = {'version': 1, 'kind': value['kind'], 'title': title, 'legs': legs,
                'outbound_count': outbound_count,
                'stay_hours': _number(value.get('stay_hours')),
                'daytime_hours': _number(value.get('daytime_hours')),
                'travel_hours': _number(value.get('travel_hours'))}
    snapshot['has_return'] = outbound_count < len(legs)
    if value['kind'] == 'roundtrip' and value.get('change_minutes'):
        minutes = value['change_minutes']
        if type(minutes) is not int or minutes < 1 or minutes > 1440:
            raise ValueError('Invalid ground transfer time.')
        snapshot['change_minutes'] = minutes
        if value.get('change_cost'):
            snapshot['change_cost'] = _money(value['change_cost'])
        cost = '£' + snapshot['change_cost'] + ' estimated' if snapshot.get('change_cost') else 'cost unknown'
        snapshot['change_note'] = (f"Ground transfer from {legs[outbound_count-1]['destination']} to "
                                   f"{legs[outbound_count]['origin']} · {minutes} min allowed, {cost}. Check your route.")
    if value['kind'] == 'manchester':
        if (not 2 <= outbound_count <= 3 or len(legs) > outbound_count + 3 or airport_code(legs[0]['origin']) != 'MAN'
                or not all(leg['departure_iso'] for leg in legs)):
            raise ValueError('Choose a complete Manchester outbound.')
        snapshot.update(airline=_text(value.get('airline', ''), 60),
                        price_gbp=_money(value.get('price_gbp')),
                        aycf_total_eur=_money(value.get('aycf_total_eur')))
        if snapshot['has_return']:
            _validate_home(snapshot, value)
    return snapshot


def _validate_home(snapshot, value):
    legs = snapshot['legs']
    home = legs[-1]
    if any(not airport_code(a['destination']) or airport_code(a['destination']) != airport_code(b['origin'])
           for a, b in zip(legs, legs[1:])):
        raise ValueError('Return flights must use the exact arrival airport.')
    split = snapshot['outbound_count']
    stay = _aware(legs[split]['departure_iso']) - _aware(legs[split - 1]['arrival_iso'])
    if stay < timedelta(minutes=210):
        raise ValueError('Allow 3½ hours or more at your destination.')
    paid = bool(value.get('return_gbp'))
    if paid:
        if len(legs) != split + 1:
            raise ValueError('Choose a direct paid return to Manchester.')
        from feeder_trips import normalize_offer
        fare = normalize_offer(dict(home, airline=value.get('return_airline'), flight_number=home['flight_code'],
                                    price_gbp=value['return_gbp'], departure=home['departure_iso'],
                                    arrival=home['arrival_iso'], observed_at=home['checked_utc']), inbound=True)
        snapshot.update(return_airline=fare['airline'], return_gbp=fare['price_gbp'],
                        return_source='manual' if value.get('return_source') == 'manual' else 'agency')
    elif country_for(home['destination']) != 'United Kingdom':
        raise ValueError('Choose a return to the UK.')
    elif any(country_for(leg['destination']) == 'United Kingdom' or
             _aware(nxt['departure_iso']) - _aware(leg['arrival_iso']) < timedelta(hours=3)
             for leg, nxt in zip(legs[split:-1], legs[split+1:])):
        raise ValueError('Allow at least three hours for each connection on the way home.')
    pass_legs = legs[1:-1] if paid else legs[1:]
    days = [leg['departure_iso'][:10] for leg in pass_legs]
    if any(days.count(day) > 3 for day in days):
        raise ValueError('Choose at most three AYCF flights per day.')
    extras = _money(value.get('extras_gbp') or '0')
    total = Decimal(snapshot['price_gbp']) + Decimal(snapshot.get('return_gbp', '0')) + Decimal(extras)
    snapshot.update(title=legs[split - 1]['destination'] + ' return trip from Manchester',
                    aycf_total_eur=estimate_aycf_fees(len(pass_legs)), extras_gbp=extras,
                    total_gbp=format(total, '.2f'), stay_hours=round(stay.total_seconds() / 3600, 1))


def is_cash_leg(snapshot, index):
    return snapshot['kind'] == 'manchester' and (index == 0 or
            (bool(snapshot.get('return_gbp')) and index == len(snapshot['legs']) - 1))


def pair_routes(outbound, inbound):
    """Revalidate the two selected one-way snapshots before creating one plan."""
    out, back = normalize_snapshot(outbound), normalize_snapshot(inbound)
    first, second = out['legs'], back['legs']
    legs = first + second

    def code(name):
        return '' if normalize_name(name) in AIRPORT_GROUPS else airport_code(name)

    if (out['kind'] != 'route' or back['kind'] != 'route' or
            not all(leg['departure_iso'] and code(leg['origin']) and code(leg['destination']) for leg in legs)):
        raise ValueError('Confirm exact airports and times before pairing these flights.')
    if (code(first[0]['origin']) != code(second[-1]['destination']) or
            any(code(a['destination']) != code(b['origin']) for a, b in zip(legs, legs[1:]))):
        raise ValueError('Choose a return between the same airports.')
    stay = _aware(second[0]['departure_iso']) - _aware(first[-1]['arrival_iso'])
    if stay < timedelta(hours=PAIR_MIN_HOURS):
        raise ValueError(f'Allow at least {PAIR_MIN_HOURS} hours at the destination.')
    days = [leg['departure_iso'][:10] for leg in legs]
    if any(days.count(day) > 3 for day in days):
        raise ValueError('Choose at most three AYCF flights per day.')
    travel = sum((_aware(path[-1]['arrival_iso']) - _aware(path[0]['departure_iso'])).total_seconds()
                 for path in (first, second))
    return normalize_snapshot({'kind': 'roundtrip', 'legs': legs, 'outbound_count': len(first),
                               'stay_hours': stay.total_seconds() / 3600, 'travel_hours': travel / 3600})


def snapshot_for_result(result, kind='route'):
    """Resolve clocks using the same strict conversion as short-trip search.

    Uncertain legacy route times remain saveable as text, but never receive a
    guessed calendar timestamp. Existing search eligibility/ranking is untouched.
    """
    try:
        if kind == 'roundtrip' and result.get('fare'):
            return normalize_snapshot(dict(kind='manchester', legs=result['outbound'] + result['return_legs'],
                outbound_count=len(result['outbound']), airline=result['fare']['airline'],
                price_gbp=result['fare']['price_gbp'], aycf_total_eur=result['aycf_total_eur'],
                daytime_hours=result['daytime_hours'], travel_hours=result['travel_hours']))
        source = result.get('legs', []) if kind == 'route' else result['outbound'] + result['return_legs']
        legs = []
        groups = {normalize_name(name) for name in AIRPORT_GROUPS}
        for item in source:
            leg = {key: item.get(key, '') for key in ('origin', 'destination', 'flight_code', 'departure', 'arrival')}
            leg['checked_utc'] = item.get('checked_utc')
            leg['check_complete'] = item.get('check_complete') is True
            if kind == 'route' and any(normalize_name(leg[key]) in groups for key in ('origin', 'destination')):
                leg.update(departure_iso=None, arrival_iso=None)
            elif kind == 'roundtrip' or 'departure_iso' in item:
                leg.update(departure_iso=item.get('departure_iso'), arrival_iso=item.get('arrival_iso'))
            else:
                try:
                    row = dict(item, travel_date=item['departure'][:10])
                    dep, arr = flight_local_times(row, leg['origin'], leg['destination'])
                    leg.update(departure_iso=dep.isoformat(), arrival_iso=arr.isoformat(),
                               departure=dep.strftime('%a %d %b %Y %H:%M'), arrival=arr.strftime('%a %d %b %Y %H:%M'))
                except (ValueError, TypeError, KeyError, OverflowError):
                    leg.update(departure_iso=None, arrival_iso=None)
            legs.append(leg)
        duration = None
        if kind == 'roundtrip':
            duration = result.get('travel_hours')
        elif legs and all(leg.get('departure_iso') and leg.get('arrival_iso') for leg in legs):
            duration = (_aware(legs[-1]['arrival_iso']) - _aware(legs[0]['departure_iso'])).total_seconds() / 3600
        return normalize_snapshot({'kind': kind, 'legs': legs, 'outbound_count': len(result['outbound']) if kind == 'roundtrip' else len(legs),
                                   'change_minutes': result.get('change_minutes'), 'change_cost': result.get('change_cost'), 'stay_hours': result.get('stay_hours'), 'daytime_hours': result.get('daytime_hours'), 'travel_hours': duration})
    except (ValueError, KeyError, TypeError, OverflowError):
        return None


def trip_id(snapshot):
    signature = [snapshot['kind'], snapshot['outbound_count'], [
        [leg['origin'], leg['destination'], leg['flight_code'],
         _aware(leg['departure_iso']).astimezone(UTC).isoformat() if leg['departure_iso'] else leg['departure'],
         _aware(leg['arrival_iso']).astimezone(UTC).isoformat() if leg['arrival_iso'] else leg['arrival']]
        for leg in snapshot['legs']]]
    return sha256(json.dumps(signature, ensure_ascii=False).encode()).hexdigest()[:24]


def _notebook_path():
    return Path(os.environ.get('AYCF_STATE_DIR', Path.home() / '.local/share/aycf')) / 'saved-trips.sqlite3'


@contextmanager
def _connection():
    root = _notebook_path().parent
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = root / 'saved-trips.sqlite3'
    fd = os.open(path, os.O_CREAT | os.O_WRONLY, 0o600)
    os.close(fd)
    db = sqlite3.connect(path, timeout=3)
    db.row_factory = sqlite3.Row
    try:
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS saved_trips (id TEXT PRIMARY KEY, snapshot TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)')
            db.execute('''CREATE TABLE IF NOT EXISTS trip_alerts (
                id TEXT PRIMARY KEY, matched_at TEXT, sent_at TEXT,
                lease_until REAL NOT NULL DEFAULT 0, error TEXT)''')
            yield db
    finally:
        db.close()



def _plan_status(snapshot, now):
    # Evaluate the saved evidence against the clock each time the plan opens.
    # The paid Manchester flight is outside the AYCF booking window rules.
    messages = []
    for i, leg in enumerate(snapshot['legs']):
        dep = _aware(leg['departure_iso']).astimezone(UTC) if leg['departure_iso'] else None
        cash = is_cash_leg(snapshot, i)
        notes = []
        if not dep:
            notes.append('Verify times')
        elif dep <= now:
            notes.append('Departed')
        elif cash:
            notes.append('Check airline fare')
        else:
            evidence = leg_evidence(dep, leg['checked_utc'], now)
            if evidence['window'] == 'closed':
                notes.append('Booking closed')
            elif evidence['window'] == 'later':
                notes.append('Opens ' + evidence['opens_at'])
            if not leg['check_complete']:
                notes.append('Awaiting refresh')
            if evidence['freshness'] == 'stale':
                notes.append('Recheck needed')
            elif evidence['freshness'] == 'unknown':
                notes.append('Check time unknown')
        if not leg['checked_utc'] and 'Check time unknown' not in notes:
            notes.append('Check time unknown')
        leg['status'] = ' · '.join(notes) or 'Available when checked'
        messages.extend('Opens later' if note.startswith('Opens ') else note for note in notes)
    return ' · '.join(dict.fromkeys(messages)) or 'Available when checked'


def watchable(snapshot):
    return (snapshot['kind'] in ('roundtrip', 'manchester') and snapshot['has_return']
            and all(leg['departure_iso'] and leg['flight_code'].strip() and airport_code(leg['origin'])
                    and airport_code(leg['destination']) for leg in snapshot['legs']))


def set_trip_alert(identity, enabled):
    with _connection() as db:
        db.execute('BEGIN IMMEDIATE')
        if enabled:
            row = db.execute('SELECT snapshot FROM saved_trips WHERE id=?', (identity,)).fetchone()
            if not row or not watchable(normalize_snapshot(json.loads(row['snapshot']))):
                raise ValueError('Choose a return trip with exact times and flight numbers.')
            db.execute('INSERT OR IGNORE INTO trip_alerts(id) VALUES (?)', (identity,))
        else:
            db.execute('DELETE FROM trip_alerts WHERE id=?', (identity,))


def save_trip(value, *, watch=False):
    snapshot = normalize_snapshot(value)
    if watch and not watchable(snapshot):
        raise ValueError('Choose a return trip with exact times and flight numbers.')
    identity = trip_id(snapshot)
    from flight_eligibility import now_utc
    instant = now_utc()
    for index, leg in enumerate(snapshot['legs']):
        if not leg['departure_iso']:
            continue
        dep = _aware(leg['departure_iso']).astimezone(UTC)
        cash = is_cash_leg(snapshot, index)
        closed = dep <= instant if cash else leg_evidence(dep, leg['checked_utc'], instant)['window'] == 'closed'
        if closed:
            raise ValueError('A flight has departed or booking has closed. Search again.')
    now = instant.isoformat()
    with _connection() as db:
        db.execute('BEGIN IMMEDIATE')
        exists = db.execute('SELECT 1 FROM saved_trips WHERE id=?', (identity,)).fetchone()
        if not exists and db.execute('SELECT COUNT(*) FROM saved_trips').fetchone()[0] >= MAX_TRIPS:
            raise ValueError('Your shortlist has 100 trips. Remove one before saving another.')
        db.execute('INSERT INTO saved_trips VALUES (?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET snapshot=excluded.snapshot, updated_at=excluded.updated_at',
                   (identity, json.dumps(snapshot, ensure_ascii=False), now, now))
        if watch:
            db.execute('INSERT OR IGNORE INTO trip_alerts(id) VALUES (?)', (identity,))
    return identity, bool(exists)


def list_trips():
    with _connection() as db:
        rows = db.execute('''SELECT s.*, a.id AS watched, a.sent_at, a.error FROM saved_trips s
                             LEFT JOIN trip_alerts a ON a.id=s.id ORDER BY s.updated_at DESC, s.id LIMIT ?''', (MAX_TRIPS,)).fetchall()
    result = []
    from flight_eligibility import now_utc
    now = now_utc()
    for row in rows:
        try:
            snapshot = normalize_snapshot(json.loads(row['snapshot']))
            legs = snapshot['legs']
            if snapshot['kind'] != 'manchester':
                snapshot['aycf_total_eur'] = estimate_aycf_fees(len(legs))
            calendar_ready = all(leg['departure_iso'] and leg['arrival_iso'] for leg in legs)
            past = bool(calendar_ready and _aware(legs[-1]['arrival_iso']) < now)
            result.append(dict(snapshot, id=row['id'], created_at=row['created_at'], updated_at=row['updated_at'],
                               watchable=watchable(snapshot) and _aware(legs[0]['departure_iso']) > now,
                               watching=bool(row['watched']), alerted=row['sent_at'], alert_error=row['error'],
                               calendar_ready=calendar_ready, past=past, status=_plan_status(snapshot, now)))
        except (ValueError, TypeError, KeyError):
            continue
    return result


def attach_current_fares(trips, store):
    """Compare like-for-like cash quotes without rewriting the original plan."""
    saved = [trip for trip in trips if trip['kind'] == 'manchester' and not trip['past']]
    if not store or not saved:
        return
    from feeder_trips import current_fares
    from short_trips import UK_ZONE
    from flight_eligibility import now_utc
    now = now_utc()
    try:
        quotes = current_fares(store.list_offers(from_day=now.astimezone(UK_ZONE).date().isoformat(),
                                                 include_past_manual=False), now=now)
        prices = {(q['destination'], q['airline'], ''.join(q['flight_number'].split()),
                   _aware(q['departure']), _aware(q['arrival'])): q for q in quotes}
        for trip in saved:
            leg = trip['legs'][0]
            trip['current_fare'] = prices.get((airport_code(leg['destination']), trip['airline'],
                                              ''.join(leg['flight_code'].split()), _aware(leg['departure_iso']),
                                              _aware(leg['arrival_iso'])))
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
        # A missing/corrupt fare store must never hide saved snapshots.
        return


def remove_trip(identity):
    with _connection() as db:
        db.execute('DELETE FROM trip_alerts WHERE id=?', (identity,))
        return db.execute('DELETE FROM saved_trips WHERE id=?', (identity,)).rowcount > 0


def itinerary_text(trip):
    confirmation = ('Recheck both airlines before paying.' if trip['kind'] == 'manchester'
                    else 'Recheck each flight in Wizz.')
    rows = [trip['title'], 'Saved plan, not a booking. ' + confirmation,
            'Saved: ' + trip['updated_at'], 'Times below are local to each airport.', '']
    if trip.get('change_note'):
        rows.extend([trip['change_note'], ''])
    if trip.get('total_gbp'):
        rows.extend([f"Outbound {trip['airline']} £{trip['price_gbp']}",
                     f"Return {trip['return_airline']} £{trip['return_gbp']}" if trip.get('return_gbp') else 'AYCF return',
                     f"Added costs £{trip['extras_gbp']} · Combined £{trip['total_gbp']} + €{trip['aycf_total_eur']} AYCF",
                     'Separate tickets. Self-transfer. Recheck every fare.', ''])
    elif trip['kind'] == 'manchester':
        rows.extend([f"Saved outbound: {trip['airline']} £{trip['price_gbp']} + €{trip['aycf_total_eur']} AYCF",
                     'Separate tickets. Self-transfer. No return included. Recheck the airline fare.', ''])
    else:
        rows.extend([f"Est. AYCF fees €{estimate_aycf_fees(len(trip['legs']))} per person, extras excluded.", ''])
    for index, leg in enumerate(trip['legs']):
        if index == 0:
            rows.append('Outbound' if trip.get('has_return') else 'Route')
        elif index == trip['outbound_count']:
            rows.append('Return')
        rows.extend([f"{leg['flight_code'] or 'Flight'} · {leg['origin']} → {leg['destination']}",
                     f"{leg['departure']} → {leg['arrival']}"])
        if leg['departure_iso']:
            rows.append(f"Exact times: {leg['departure_iso']} → {leg['arrival_iso']}")
        else:
            rows.append('Timezone not established; confirm the displayed times with Wizz.')
        if leg['checked_utc']:
            rows.append('Last check: ' + leg['checked_utc'])
        if leg.get('status'):
            rows.append(leg['status'])
        rows.append('')
    return '\n'.join(rows)


def _ical_text(value):
    return str(value).replace('\\', '\\\\').replace('\r\n', '\n').replace('\r', '\n').replace('\n', '\\n').replace(';', '\\;').replace(',', '\\,')


def _fold(line):
    rows, current = [], ''
    for char in line:
        if len((current + char).encode('utf-8')) > 75:
            rows.append(current)
            current = ' '
        current += char
    rows.append(current)
    return '\r\n'.join(rows)


def calendar_text(trip):
    if not all(leg.get('departure_iso') and leg.get('arrival_iso') for leg in trip['legs']):
        raise ValueError('Exact timezones are unavailable for this route. Download the itinerary instead.')
    utc = lambda stamp: _aware(stamp).astimezone(UTC).strftime('%Y%m%dT%H%M%SZ')
    lines = ['BEGIN:VCALENDAR', 'VERSION:2.0', 'PRODID:-//AYCF//Saved trips//EN', 'CALSCALE:GREGORIAN']
    for index, leg in enumerate(trip['legs']):
        lines.extend(['BEGIN:VEVENT', f"UID:{trip['id']}-{index}@aycf.local",
                      'DTSTAMP:' + utc(trip['updated_at']), 'DTSTART:' + utc(leg['departure_iso']), 'DTEND:' + utc(leg['arrival_iso']),
                      'SUMMARY:' + _ical_text(f"Planned: {leg['origin']} → {leg['destination']} ({leg['flight_code'] or 'flight'})"),
                      'LOCATION:' + _ical_text(leg['origin']),
                      'DESCRIPTION:' + _ical_text('Saved AYCF plan, not a booking. Confirm the times and availability with the airline.\n' + leg['departure'] + ' → ' + leg['arrival'] + ' (airport local times)' + ('\n' + trip['change_note'] if trip.get('change_note') and index == trip['outbound_count'] else '')),
                      'STATUS:TENTATIVE', 'TRANSP:TRANSPARENT', 'END:VEVENT'])
    lines.append('END:VCALENDAR')
    return '\r\n'.join(_fold(line) for line in lines) + '\r\n'
