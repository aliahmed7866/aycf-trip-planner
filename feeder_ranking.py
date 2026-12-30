"""Choose useful Manchester fare checks from current, exact-airport AYCF paths.

History is advisory: it never creates availability. Repeated scans and reused
cache rows count once per actual observation day. City-wide history cannot
establish a physical airport's availability rate.
"""
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from pathlib import Path
import sqlite3

from airport_catalog import CURRENT_WIZZ_IATA, country_for
from feeder_trips import DEFAULT_COUNTRIES, ONWARD_COUNTRIES, UTC, _now, _physical_code, _timestamp
from route_history import history_db_path
from short_trips import UK_ZONE


def _history_evidence(path, now, pairs):
    """Reuse historical counts only while the archive and UTC day are unchanged."""
    try:
        target = Path(path or history_db_path()).expanduser().resolve()
        stat = target.stat()
        version = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
        # A scanner may have committed a new snapshot without checkpointing it.
        try:
            wal = Path(str(target) + '-wal').stat()
            if wal.st_size:
                version += (wal.st_ino, wal.st_size, wal.st_mtime_ns)
        except FileNotFoundError:
            pass
        return _read_history(target, now.date(), version, pairs)
    except (OSError, sqlite3.Error, ValueError, TypeError):
        # Transient locks and failed reads must not poison the next request.
        return {}


@lru_cache(maxsize=2)
def _read_history(target, today, version, pairs):
    """Keep the first observation of each kind per physical route and UTC day."""
    start = today - timedelta(days=59)
    evidence = defaultdict(lambda: {'checked': {}, 'seen': {}})
    code = lru_cache(maxsize=4096)(_physical_code)

    @lru_cache(maxsize=4096)
    def relevant(origin, destination):
        return (code(origin), code(destination)) in pairs

    def record(pair, timestamp, checked, positive):
        try:
            observed = _timestamp(timestamp)
        except (ValueError, TypeError, OverflowError):
            return
        day = observed.date()
        if day < start:
            return
        bucket = evidence[pair]
        if checked:
            bucket['checked'][day] = min(observed, bucket['checked'].get(day, observed))
        if positive:
            bucket['seen'][day] = min(observed, bucket['seen'].get(day, observed))

    with closing(sqlite3.connect(target.as_uri() + '?mode=ro', uri=True, timeout=.25)) as conn:
        # Select the small set of recent snapshots first. The primary keys of
        # both appearance tables start with snapshot_id. Use one read transaction
        # so a concurrent archive write cannot skew the rate.
        conn.create_function('relevant', 2, relevant)
        conn.execute('BEGIN')
        params = ((start - timedelta(days=1)).isoformat(),
                  (today + timedelta(days=1)).isoformat())
        checks = conn.execute('''
            SELECT r.origin, r.destination, r.flight_count, r.fetched_at, s.scanned_at
              FROM snapshots s CROSS JOIN route_appearances r USING(snapshot_id)
             WHERE substr(s.scanned_at,1,10) BETWEEN ? AND ?
               AND relevant(r.origin, r.destination)
        ''', params)
        for index, (origin, destination, count, fetched, scanned) in enumerate(checks):
            if index >= 250000:
                return {}  # A truncated denominator must never inflate a rate.
            record((code(origin), code(destination)), fetched or scanned, True, int(count or 0) > 0)
        flights = conn.execute('''
            SELECT COALESCE(NULLIF(f.physical_origin, ''), f.origin) AS physical_from,
                   COALESCE(NULLIF(f.physical_destination, ''), f.destination) AS physical_to,
                   f.fetched_at, s.scanned_at
              FROM snapshots s CROSS JOIN flight_appearances f USING(snapshot_id)
             WHERE substr(s.scanned_at,1,10) BETWEEN ? AND ?
               AND relevant(physical_from, physical_to)
        ''', params)
        for index, (origin, destination, fetched, scanned) in enumerate(flights):
            if index >= 250000:
                return {}
            record((code(origin), code(destination)), fetched or scanned, False, True)
    return dict(evidence)


def _path_history(legs, evidence, now):
    """Use the weakest leg: stable first legs cannot hide an unproven onward leg."""
    routes = []
    recent = now.date() - timedelta(days=29)
    for leg in legs:
        raw = evidence.get((leg['origin'], leg['destination']), {})
        # A future timestamp becomes eligible as time advances, even when
        # the archive file itself has not changed.
        cutoff = now + timedelta(minutes=5)
        checked = {day for day, first in raw.get('checked', {}).items() if first <= cutoff}
        seen = {day for day, first in raw.get('seen', {}).items() if first <= cutoff}
        recent_checked = {day for day in checked if day >= recent}
        window = 30 if len(recent_checked) >= 3 else 60
        if window == 30:
            checked = recent_checked
            seen = {day for day in seen if day >= recent}
        positive = len(checked & seen)
        rate = positive / len(checked) if checked else None
        stable = positive >= 3 and rate is not None and rate >= .6
        routes.append({'history_days': len(seen), 'checked_days': len(checked),
                       'history_rate': round(100 * rate, 1) if rate is not None else None,
                       'stable': stable, 'history_window_days': window})
    weakest = min(routes, key=lambda item: (item['stable'], item['checked_days'] >= 3,
                                           item['history_rate'] or 0, item['history_days']))
    result = dict(weakest)
    result['stable'] = all(item['stable'] for item in routes)
    result['stability_label'] = ('Stable recent history' if result['stable'] else
                                 'Variable history' if result['checked_days'] >= 3 else
                                 'Limited history')
    return result


def _minutes(report, key, default, minimum):
    try:
        return max(minimum, min(10080, int(report.get(key, default))))
    except (ValueError, TypeError, OverflowError):
        return default


def _eligible_dates(opportunity, report, now):
    """Prune broad core dates using a practical one-to-eight-hour feeder window.

    A query is still only a candidate: actual departure/arrival times must pass
    match_feeders before a priced connection is shown. All query dates are in
    Manchester time, including DST changes.
    """
    departure = _timestamp(opportunity['first_departure'])
    minimum = _minutes(report, 'min_transfer_minutes', 180, 120)
    maximum = _minutes(report, 'max_layover_minutes', 1440, 0)
    return list(_eligible_days(departure, tuple(opportunity.get('feeder_dates', ())), minimum, maximum, now))


@lru_cache(maxsize=2048)
def _eligible_days(departure, feeder_dates, minimum, maximum, now):
    """Share date arithmetic between onward paths with exactly the same cutoff."""
    if maximum < minimum:
        return ()
    earliest = max(now, departure - timedelta(minutes=maximum, hours=8))
    latest = departure - timedelta(minutes=minimum, hours=1)
    if latest <= now or earliest > latest:
        return ()
    dates = []
    for value in sorted(set(feeder_dates)):
        try:
            day = date.fromisoformat(value)
            beginning = datetime.combine(day, time.min, UK_ZONE).astimezone(UTC)
            end = datetime.combine(day + timedelta(days=1), time.min, UK_ZONE).astimezone(UTC)
        except (ValueError, TypeError, OverflowError):
            continue
        if beginning <= latest and end > earliest:
            dates.append(day.isoformat())
    return tuple(dates)


def rank_feeder_targets(report, history_path=None, now=None):
    """Return one ranked request per current eligible exact hub/Manchester date.

    Optional report min_transfer_minutes/max_layover_minutes match the search
    constraints; defaults are three and 24 hours. A stable label needs at least
    three positive observation days and >=60% of exact-route checked days.
    Every leg must qualify. This is route recurrence, not a guarantee of seats,
    a timetable, or a probability of making a self-transfer.
    """
    now = _now(now)
    eligible = []
    pairs = set()
    broad = report.get('all_destinations') is True
    countries_allowed = ONWARD_COUNTRIES if broad else DEFAULT_COUNTRIES
    manchester_hubs = set(report.get('manchester_hubs') or ())
    for opportunity in report.get('opportunities', []):
        try:
            hub = _physical_code(opportunity.get('hub'))
            legs = opportunity.get('legs') or []
            if (not 1 <= len(legs) <= 2
                    or opportunity.get('country') not in countries_allowed
                    or country_for(opportunity.get('destination')) != opportunity['country']
                    or legs[0]['origin'] != hub
                    or legs[-1]['destination'] != opportunity.get('destination')):
                continue
            airports = [hub] + [leg['destination'] for leg in legs]
            if (len(set(airports)) != len(airports) or not CURRENT_WIZZ_IATA.issuperset(airports)
                    or (len(legs) == 2 and (legs[1]['origin'] != airports[1]
                                           or country_for(airports[1]) == 'United Kingdom'))):
                continue
            days = _eligible_dates(opportunity, report, now)
            if not days:
                continue
            signature = tuple((leg['origin'], leg['destination'], leg['departure'],
                               leg.get('flight_number', '')) for leg in legs)
            pairs.update((leg['origin'], leg['destination']) for leg in legs)
            eligible.append((hub, days, signature, opportunity))
        except (AttributeError, ValueError, TypeError, KeyError, OverflowError):
            continue
    if not eligible:
        return []
    evidence = _history_evidence(history_path, now, frozenset(pairs))
    grouped = defaultdict(dict)
    histories = {}
    for hub, days, signature, opportunity in eligible:
        path = tuple((origin, destination) for origin, destination, *_ in signature)
        if path not in histories:
            histories[path] = _path_history(opportunity['legs'], evidence, now)
        history = histories[path]
        for day in days:
            grouped[(hub, day)][signature] = (opportunity, history)
    targets = []
    for (hub, day), unique in grouped.items():
        items = list(unique.values())
        # Prefer a usable direct Wizz route, then evidence for its weakest leg.
        best, history = max(items, key=lambda pair: (
            len(pair[0]['legs']) == 1, pair[1]['stable'],
            pair[1]['history_rate'] or 0, pair[1]['history_days'],
            pair[0]['destination']))
        direct = sum(len(item['legs']) == 1 for item, _ in items)
        destination_codes = {item['destination'] for item, _ in items}
        direct_codes = {item['destination'] for item, _ in items if len(item['legs']) == 1}
        priority = {item['destination'] for item, _ in items if item['country'] in DEFAULT_COUNTRIES}
        countries = sorted({item['country'] for item, _ in items})
        destinations = sorted({item.get('destination_name') or item['destination'] for item, _ in items})
        departure_day = _timestamp(best['first_departure']).astimezone(UK_ZONE).date()
        day_gap = (departure_day - date.fromisoformat(day)).days
        day_bonus = 20 if day_gap == 0 else 10 if day_gap == 1 else 0
        if broad:
            # A recent Manchester fare is a useful lead worth about one more
            # direct destination. Repeats to the same airport add no breadth.
            score = (100 * len(destination_codes) + 100 * len(direct_codes)
                     + 50 * len(countries) + 40 * len(priority) + 150 * bool(direct)
                     + 200 * (hub in manchester_hubs) + 60 * history['stable']
                     + 0.4 * (history['history_rate'] or 0) + day_bonus)
        else:
            score = ((1000 if direct else 0) + (400 if history['stable'] else 0)
                     + 2 * (history['history_rate'] or 0) + min(history['history_days'], 20) * 5
                     + 50 * len(countries) + 5 * min(len(items), 10) + day_bonus)
        connection_text = f"{direct} direct AYCF option{'s' if direct != 1 else ''}" if direct else 'Two AYCF legs required'
        if history['checked_days'] >= 3:
            evidence_text = (f"{history['history_rate']:g}% of {history['checked_days']} checked days "
                             f"in the last {history['history_window_days']} days")
        else:
            evidence_text = 'Limited exact-airport history; current availability only'
        targets.append({'hub': hub, 'date': day, 'hub_name': best.get('hub_name') or hub,
                        'destinations': destinations, 'countries': countries,
                        'destination_count': len(destination_codes), 'direct_destination_count': len(direct_codes),
                        'priority_count': len(priority), 'manchester_seen': hub in manchester_hubs,
                        **history, 'opportunity_count': len(items), 'direct_count': direct,
                        'reason': f"{connection_text}; {evidence_text}.", 'score': round(score, 1)})
    # A UK-heavy scan can contain many routes from nearby UK departure
    # airports with no evidence of a connecting Manchester flight.
    targets.sort(key=lambda item: (
        broad and not item['manchester_seen'] and country_for(item['hub']) == 'United Kingdom',
        -item['score'], item['date'], item['hub']))
    return targets
