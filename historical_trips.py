"""Direct-trip patterns from recently observed complete scan snapshots.

A pattern is evidence of past availability, not a prediction of inventory.
"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
from contextlib import closing
from functools import lru_cache

from airport_catalog import airport_code, country_for
from route_history import history_db_path
from scan_scope import concrete_route_allowed, endpoint_key, endpoint_matches
from short_trips import _flight_time, _daytime_minutes, local_datetime, UK_ZONE

UTC = timezone.utc


def historical_trip_patterns(scope, origins, returns, *, destinations=(), min_stay_hours=24,
                             min_daytime_hours=8, max_journey_minutes=0,
                             leave_after=None, return_by=None, now=None, path=None, limit=30):
    now = (now or datetime.now(UTC)).astimezone(UTC)
    cutoff = now - timedelta(days=28)
    report = {'patterns': [], 'latest_snapshot': None, 'observation_days': 0, 'uncertain_times': 0, 'error': False}
    target = Path(path or history_db_path()).expanduser()
    if not target.is_file():
        return report
    # Request-local caches never hide new scans or changes to user filters.
    @lru_cache(maxsize=4096)
    def directions(origin, dest):
        if not airport_code(origin) or not airport_code(dest) or not concrete_route_allowed(origin, dest, scope):
            return False, False
        out = (any(endpoint_matches(origin, x) for x in origins)
               and country_for(dest) != 'United Kingdom'
               and (not destinations or any(endpoint_matches(dest, x) for x in destinations)))
        back = (any(endpoint_matches(dest, x) for x in returns)
                and country_for(origin) != 'United Kingdom'
                and (not destinations or any(endpoint_matches(origin, x) for x in destinations)))
        return out, back

    try:
        with closing(sqlite3.connect(target.resolve().as_uri() + '?mode=ro', uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute('BEGIN')  # The snapshot list and its flights must agree during a scan.
            latest = conn.execute('SELECT MAX(scanned_at) FROM snapshots').fetchone()[0]
            report['latest_snapshot'] = latest
            # SQLite datetime() understands both UTC-naive and offset timestamps.
            snapshots = conn.execute('SELECT snapshot_id, scanned_at FROM snapshots WHERE datetime(scanned_at)>=datetime(?) AND datetime(scanned_at)<=datetime(?) ORDER BY scanned_at', (cutoff.isoformat(), now.isoformat())).fetchall()
            report['observation_days'] = len({str(s['scanned_at'])[:10] for s in snapshots})
            # A recurring suggestion requires independent observation weeks.
            # Do not read/parse the flight archive when recurrence is impossible.
            snapshot_weeks = {s['snapshot_id']: datetime.fromisoformat(s['scanned_at']).isocalendar()[:2] for s in snapshots}
            if len(set(snapshot_weeks.values())) < 2:
                return report
            cursor = conn.execute('''SELECT f.* FROM snapshots s
                CROSS JOIN flight_appearances f ON f.snapshot_id=s.snapshot_id
                WHERE datetime(s.scanned_at)>=datetime(?) AND datetime(s.scanned_at)<=datetime(?)
                AND datetime(f.fetched_at)>=datetime(?) AND datetime(f.fetched_at)<=datetime(s.scanned_at)
                ORDER BY f.snapshot_id, f.departure''', (cutoff.isoformat(), now.isoformat(), cutoff.isoformat()))
            columns = {column[0] for column in cursor.description}
            origin_field = 'physical_origin' if 'physical_origin' in columns else 'origin'
            dest_field = 'physical_destination' if 'physical_destination' in columns else 'destination'
            rows = []
            for raw in cursor:
                origin = raw[origin_field] or raw['origin']
                dest = raw[dest_field] or raw['destination']
                is_out, is_back = directions(origin, dest)
                if is_out or is_back:
                    rows.append((raw, origin, dest, is_out, is_back))
    except (sqlite3.Error, OSError):
        report['error'] = True
        return report

    groups = defaultdict(lambda: {'out': [], 'back': []})
    @lru_cache(maxsize=8192)
    def flight_times(departure, arrival, origin, dest):
        row = {'departure': departure, 'arrival': arrival}
        if any(datetime.fromisoformat(stamp).tzinfo is None for stamp in (departure, arrival)):
            return None
        dep, arr = _flight_time(row, 'departure', origin), _flight_time(row, 'arrival', dest)
        return dep, arr, dep.astimezone(UTC), arr.astimezone(UTC)

    @lru_cache(maxsize=8192)
    def daytime(arrival, departure, zone_key):
        return _daytime_minutes(arrival, departure)
    for raw, origin, dest, is_out, is_back in rows:
        row = dict(raw)
        try:
            fetched_at = datetime.fromisoformat(row['fetched_at'])
            fetched_at = fetched_at.astimezone(UTC) if fetched_at.tzinfo else fetched_at.replace(tzinfo=UTC)
            if fetched_at.isocalendar()[:2] != snapshot_weeks[row['snapshot_id']]:
                continue
            times = flight_times(row.get('departure_utc') or row['departure'],
                                 row.get('arrival_utc') or row['arrival'], origin, dest)
            if times is None:
                report['uncertain_times'] += 1
                continue
            dep, arr, dep_utc, arr_utc = times
            if dep.date().isoformat() != row['travel_date']:
                continue
            if not timedelta(0) < arr_utc - dep_utc <= timedelta(hours=18):
                continue
        except (ValueError, TypeError, OverflowError):
            continue
        if max_journey_minutes and (arr_utc-dep_utc).total_seconds() > max_journey_minutes * 60:
            continue
        leg = {'origin': origin, 'destination': dest, 'dep': dep, 'arr': arr, 'dep_utc': dep_utc, 'arr_utc': arr_utc, 'code': row['flight_code']}
        snap = row['snapshot_id']
        if is_out:
            groups[(snap, endpoint_key(dest))]['out'].append(leg)
        if is_back:
            groups[(snap, endpoint_key(origin))]['back'].append(leg)

    patterns = {}
    for (snapshot_id, _), legs in groups.items():
        for out in legs['out']:
            for back in legs['back']:
                stay = back['dep_utc'] - out['arr_utc']
                if stay <= timedelta(hours=24) or stay < timedelta(hours=min_stay_hours) or stay > timedelta(days=7):
                    continue
                if daytime(out['arr'], back['dep'], str(out['arr'].tzinfo)) < min_daytime_hours * 60:
                    continue
                # Same actual trip seen in multiple scans counts only once.
                occurrence = (out['dep'].date().isoformat(), back['dep'].date().isoformat())
                key = (out['origin'], out['destination'], back['destination'], out['code'], back['code'],
                       out['dep'].weekday(), out['dep'].hour, out['dep'].minute, out['arr'].hour, out['arr'].minute,
                       (out['arr'].date()-out['dep'].date()).days, (back['arr'].date()-back['dep'].date()).days,
                       (back['dep'].date()-out['dep'].date()).days,
                       back['dep'].hour, back['dep'].minute, back['arr'].hour, back['arr'].minute)
                entry = patterns.setdefault(key, {'out': out, 'back': back, 'occurrences': set(), 'snapshot_weeks': set()})
                entry['occurrences'].add(occurrence)
                entry['snapshot_weeks'].add(snapshot_weeks[snapshot_id])
    # Rank both possible departure dates before doing clock conversions. Keep
    # insertion order for ties and take only the first valid date per pattern.
    earliest = max(now, leave_after.astimezone(UTC)) if leave_after else now
    day = earliest.astimezone(UK_ZONE).date()
    projections = []
    for order, entry in enumerate(patterns.values()):
        weeks = {datetime.fromisoformat(d).isocalendar()[:2] for d, _ in entry['occurrences']}
        score = min(len(weeks), len(entry['snapshot_weeks']))
        if score < 2:
            continue
        out = entry['out']
        offset = (out['dep'].weekday() - day.weekday()) % 7
        for extra in (offset, offset + 7):
            projections.append((-score, day + timedelta(days=extra), out['destination'], order, entry))

    selected = set()
    for negative_weeks, projected, _, order, entry in sorted(projections):
        if order in selected:
            continue
        out, back = entry['out'], entry['back']
        try:
            shift = projected - out['dep'].date()
            departure, outbound_arrival, return_departure, uk_arrival = (
                local_datetime(f"{stamp.date() + shift}T{stamp:%H:%M}", stamp.tzinfo)
                for stamp in (out['dep'], out['arr'], back['dep'], back['arr'])
            )
            if departure.astimezone(UTC) < earliest:
                continue
            if return_by and uk_arrival.astimezone(UTC) > return_by.astimezone(UTC):
                continue
            out_utc, arrived_utc, return_utc, home_utc = (
                stamp.astimezone(UTC) for stamp in (departure, outbound_arrival, return_departure, uk_arrival)
            )
            stay = return_utc - arrived_utc
            if stay <= timedelta(hours=24) or not timedelta(hours=min_stay_hours) <= stay <= timedelta(days=7):
                continue
            durations = (arrived_utc - out_utc, home_utc - return_utc)
            max_duration = timedelta(minutes=min(max_journey_minutes or 1080, 1080))
            if any(not timedelta(0) < duration <= max_duration for duration in durations):
                continue
            if _daytime_minutes(outbound_arrival, return_departure) < min_daytime_hours * 60:
                continue
        except ValueError:
            continue
        report['patterns'].append({'origin': out['origin'], 'destination': out['destination'], 'return_airport': back['destination'],
            'outbound_code': out['code'], 'return_code': back['code'], 'outbound_day': departure.strftime('%a %d %b'),
            'outbound_time': out['dep'].strftime('%H:%M'), 'outbound_arrival': outbound_arrival.strftime('%a %d %b %H:%M'),
            'return_day': return_departure.strftime('%a %d %b'), 'return_time': back['dep'].strftime('%H:%M'),
            'return_arrival': uk_arrival.strftime('%a %d %b %H:%M'), 'weeks': -negative_weeks,
            'last_observed': max(d for d, _ in entry['occurrences']), 'sort_date': projected.isoformat()})
        selected.add(order)
        if len(report['patterns']) == limit:
            break
    report['patterns'] = report['patterns'][:limit]
    return report
