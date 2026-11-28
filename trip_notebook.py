"""Local itinerary snapshots and portable exports; no network or extra packages."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import sqlite3

from short_trips import flight_local_times
from scan_scope import AIRPORT_GROUPS, normalize_name

UTC = timezone.utc
MAX_TRIPS = 100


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


def normalize_snapshot(value):
    if not isinstance(value, dict) or value.get('kind') not in {'route', 'roundtrip'}:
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
    return {'version': 1, 'kind': value['kind'], 'title': title, 'legs': legs,
            'outbound_count': outbound_count,
            'stay_hours': _number(value.get('stay_hours')),
            'daytime_hours': _number(value.get('daytime_hours')),
            'travel_hours': _number(value.get('travel_hours'))}


def snapshot_for_result(result, kind='route'):
    """Resolve clocks using the same strict conversion as short-trip search.

    Uncertain legacy route times remain saveable as text, but never receive a
    guessed calendar timestamp. Existing search eligibility/ranking is untouched.
    """
    try:
        source = result.get('legs', []) if kind == 'route' else result['outbound'] + result['return_legs']
        legs = []
        groups = {normalize_name(name) for name in AIRPORT_GROUPS}
        for item in source:
            leg = {key: item.get(key, '') for key in ('origin', 'destination', 'flight_code', 'departure', 'arrival')}
            leg['checked_utc'] = item.get('checked_utc')
            if kind == 'roundtrip':
                leg.update(departure_iso=item.get('departure_iso'), arrival_iso=item.get('arrival_iso'))
            else:
                try:
                    if any(normalize_name(leg[key]) in groups for key in ('origin', 'destination')):
                        raise ValueError('Grouped airport')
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
                                   'stay_hours': result.get('stay_hours'), 'daytime_hours': result.get('daytime_hours'), 'travel_hours': duration})
    except (ValueError, KeyError, TypeError, OverflowError):
        return None


def trip_id(snapshot):
    signature = [snapshot['kind'], snapshot['outbound_count'], [
        [leg['origin'], leg['destination'], leg['flight_code'],
         _aware(leg['departure_iso']).astimezone(UTC).isoformat() if leg['departure_iso'] else leg['departure'],
         _aware(leg['arrival_iso']).astimezone(UTC).isoformat() if leg['arrival_iso'] else leg['arrival']]
        for leg in snapshot['legs']]]
    return sha256(json.dumps(signature, ensure_ascii=False).encode()).hexdigest()[:24]


@contextmanager
def _connection():
    root = Path(os.environ.get('AYCF_STATE_DIR', Path.home() / '.local/share/aycf'))
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = root / 'saved-trips.sqlite3'
    fd = os.open(path, os.O_CREAT | os.O_WRONLY, 0o600)
    os.close(fd)
    db = sqlite3.connect(path, timeout=3)
    db.row_factory = sqlite3.Row
    try:
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS saved_trips (id TEXT PRIMARY KEY, snapshot TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)')
            yield db
    finally:
        db.close()



def save_trip(value):
    snapshot = normalize_snapshot(value)
    identity = trip_id(snapshot)
    now = datetime.now(UTC).isoformat()
    with _connection() as db:
        db.execute('BEGIN IMMEDIATE')
        exists = db.execute('SELECT 1 FROM saved_trips WHERE id=?', (identity,)).fetchone()
        if not exists and db.execute('SELECT COUNT(*) FROM saved_trips').fetchone()[0] >= MAX_TRIPS:
            raise ValueError('Your shortlist has 100 trips. Remove one before saving another.')
        db.execute('INSERT INTO saved_trips VALUES (?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET snapshot=excluded.snapshot, updated_at=excluded.updated_at',
                   (identity, json.dumps(snapshot, ensure_ascii=False), now, now))
    return identity, bool(exists)


def list_trips():
    with _connection() as db:
        rows = db.execute('SELECT * FROM saved_trips ORDER BY updated_at DESC, id LIMIT ?', (MAX_TRIPS,)).fetchall()
    result = []
    now = datetime.now(UTC)
    for row in rows:
        try:
            snapshot = normalize_snapshot(json.loads(row['snapshot']))
            legs = snapshot['legs']
            calendar_ready = all(leg['departure_iso'] and leg['arrival_iso'] for leg in legs)
            past = bool(calendar_ready and _aware(legs[-1]['arrival_iso']) < now)
            result.append(dict(snapshot, id=row['id'], created_at=row['created_at'], updated_at=row['updated_at'],
                               calendar_ready=calendar_ready, past=past))
        except (ValueError, TypeError, KeyError):
            continue
    return result


def remove_trip(identity):
    with _connection() as db:
        return db.execute('DELETE FROM saved_trips WHERE id=?', (identity,)).rowcount > 0


def itinerary_text(trip):
    rows = [trip['title'], 'Saved plan, not a booking. Recheck each flight in Wizz.',
            'Saved: ' + trip['updated_at'], 'Times below are local to each airport.', '']
    for index, leg in enumerate(trip['legs']):
        if index == 0:
            rows.append('Outbound' if trip['kind'] == 'roundtrip' else 'Route')
        elif index == trip['outbound_count']:
            rows.append('Return')
        rows.extend([f"{leg['flight_code'] or 'Flight'} · {leg['origin']} → {leg['destination']}",
                     f"{leg['departure']} → {leg['arrival']}"])
        if leg['departure_iso']:
            rows.append(f"Exact times: {leg['departure_iso']} → {leg['arrival_iso']}")
        else:
            rows.append('Timezone not established; confirm the displayed times with Wizz.')
        if leg['checked_utc']:
            rows.append('Seen in scan: ' + leg['checked_utc'])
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
                      'DESCRIPTION:' + _ical_text('Saved AYCF plan, not a booking. Recheck times and availability in Wizz.\n' + leg['departure'] + ' → ' + leg['arrival'] + ' (airport local times)'),
                      'STATUS:TENTATIVE', 'TRANSP:TRANSPARENT', 'END:VEVENT'])
    lines.append('END:VCALENDAR')
    return '\r\n'.join(_fold(line) for line in lines) + '\r\n'
