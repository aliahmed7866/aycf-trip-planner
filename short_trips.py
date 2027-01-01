"""Pair released cached flights into UK round trips, without live requests.

All eligibility precedes the display limit. Airport-local clocks are converted
before arithmetic; unknown/ambiguous clocks are omitted instead of guessed.
"""
from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
from heapq import nsmallest
from math import ceil
import re
from functools import lru_cache
from zoneinfo import ZoneInfo

from dateutil import parser, tz
from trip_filters import near, in_band, distance_km, overnight, within_pass_limit
from airport_catalog import airport_code, country_for
from scan_scope import AIRPORT_GROUPS, normalize_name, concrete_route_allowed, endpoint_key, endpoint_matches, endpoint_excluded, transit_scope, journey_hubs

UTC = timezone.utc
UK_ZONE = ZoneInfo('Europe/London')
BOOKING_OPENS = timedelta(hours=72)
BOOKING_CLOSES = timedelta(hours=3)
OBSERVATION_MAX_AGE = timedelta(hours=24)
AYCF_FEE_EUR = '9.99'
COUNTRY_ZONES = {
    'Albania': 'Europe/Tirane', 'Armenia': 'Asia/Yerevan', 'Austria': 'Europe/Vienna',
    'Azerbaijan': 'Asia/Baku', 'Belgium': 'Europe/Brussels', 'Bosnia and Herzegovina': 'Europe/Sarajevo',
    'Bulgaria': 'Europe/Sofia', 'Croatia': 'Europe/Zagreb', 'Cyprus': 'Asia/Nicosia',
    'Czechia': 'Europe/Prague', 'Denmark': 'Europe/Copenhagen', 'Egypt': 'Africa/Cairo',
    'Estonia': 'Europe/Tallinn', 'Finland': 'Europe/Helsinki', 'France': 'Europe/Paris',
    'Georgia': 'Asia/Tbilisi', 'Germany': 'Europe/Berlin', 'Greece': 'Europe/Athens',
    'Hungary': 'Europe/Budapest', 'Iceland': 'Atlantic/Reykjavik', 'Israel': 'Asia/Jerusalem',
    'Italy': 'Europe/Rome', 'Jordan': 'Asia/Amman', 'Kazakhstan': 'Asia/Almaty',
    'Kosovo': 'Europe/Belgrade', 'Kuwait': 'Asia/Kuwait', 'Latvia': 'Europe/Riga',
    'Lithuania': 'Europe/Vilnius', 'Malta': 'Europe/Malta', 'Moldova': 'Europe/Chisinau',
    'Montenegro': 'Europe/Podgorica', 'Morocco': 'Africa/Casablanca', 'Netherlands': 'Europe/Amsterdam',
    'North Macedonia': 'Europe/Skopje', 'Norway': 'Europe/Oslo', 'Poland': 'Europe/Warsaw',
    'Portugal': 'Europe/Lisbon', 'Romania': 'Europe/Bucharest', 'Saudi Arabia': 'Asia/Riyadh',
    'Serbia': 'Europe/Belgrade', 'Slovakia': 'Europe/Bratislava', 'Slovenia': 'Europe/Ljubljana',
    'Spain': 'Europe/Madrid', 'Sweden': 'Europe/Stockholm', 'Switzerland': 'Europe/Zurich',
    'Türkiye': 'Europe/Istanbul', 'United Arab Emirates': 'Asia/Dubai',
    'United Kingdom': 'Europe/London', 'Uzbekistan': 'Asia/Tashkent',
}


def estimate_aycf_fees(leg_count):
    """Per-person estimate for pass flights only, excluding travel extras."""
    return format(Decimal(AYCF_FEE_EUR) * leg_count, '.2f')


@lru_cache(maxsize=1024)
def airport_zone(name):
    code = airport_code(name)
    zone = ('Atlantic/Canary' if code in {'LPA', 'TFS', 'TFN', 'FUE', 'ACE'} else
            'Atlantic/Madeira' if code == 'FNC' else COUNTRY_ZONES.get(country_for(name)))
    return ZoneInfo(zone) if zone else None


def local_datetime(value, zone):
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is not None:
        return parsed.astimezone(zone)
    parsed = parsed.replace(tzinfo=zone)
    if not tz.datetime_exists(parsed) or tz.datetime_ambiguous(parsed):
        raise ValueError('Choose an unambiguous local time outside the clock change.')
    return parsed


CLOCK_ONLY = re.compile(r'\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:\s?(?:Z|[+-]\d{2}:?\d{2}))?', re.I)
LOCAL_CLOCK = re.compile(r'\d{2}:\d{2}(?::\d{2})?')


def _flight_time(row, field, airport, *, day_shift=0):
    zone = airport_zone(airport)
    if zone is None:
        raise ValueError('Unknown airport timezone')
    raw = str(row.get(field + '_text') or '').strip()
    if raw:
        return _flight_clock(raw, zone, row['travel_date'], day_shift)
    return _flight_clock(row[field], zone)


@lru_cache(maxsize=8192)
def _flight_clock(value, zone, travel_date=None, day_shift=0):
    """Reuse only clock conversions, never availability or fare observations."""
    if travel_date is None:
        return local_datetime(value, zone)
    # The scanner normalises offset-bearing input to naive UTC, but retains
    # the original text. Recover its offset before interpreting local clocks.
    day = datetime.fromisoformat(travel_date) + timedelta(days=day_shift)
    if LOCAL_CLOCK.fullmatch(value):
        return local_datetime(f'{day.date()}T{value}', zone)
    original = parser.parse(value, default=day)
    if original.tzinfo is not None:
        return original.astimezone(zone)
    return local_datetime(original.isoformat(), zone)


def flight_local_times(row, origin, destination):
    """Resolve one checked leg consistently for search and archived observations."""
    dep_local = _flight_time(row, 'departure', origin)
    arr_local = _flight_time(row, 'arrival', destination)
    dep, arr = dep_local.astimezone(UTC), arr_local.astimezone(UTC)
    if dep_local.date().isoformat() != row['travel_date']:
        raise ValueError('Departure does not match the checked travel date')
    # A clock without a date may land on the neighbouring local day. Reparse
    # against that day so its airport offset is correct across a clock change.
    duration = arr - dep
    if not timedelta(0) < duration <= timedelta(hours=18) and CLOCK_ONLY.fullmatch(
            str(row.get('arrival_text') or '').strip()):
        shift = 1 if duration <= timedelta(0) else -1
        arr_local = _flight_time(row, 'arrival', destination, day_shift=shift)
        arr = arr_local.astimezone(UTC)
    if arr <= dep or arr - dep > timedelta(hours=18):
        raise ValueError('Invalid flight duration')
    return dep_local, arr_local


def leg_evidence(departure, fetched_at, now):
    remaining = departure - now if departure is not None else None
    if remaining is None:
        window = 'unknown'
    elif remaining < BOOKING_CLOSES:
        window = 'closed'
    elif remaining > BOOKING_OPENS:
        window = 'later'
    else:
        window = 'open'
    try:
        observation = datetime.fromisoformat(fetched_at)
        if observation.tzinfo is None:  # The scan cache writes naive UTC.
            observation = observation.replace(tzinfo=UTC)
        observation = observation.astimezone(UTC)
    except (TypeError, ValueError, OverflowError):
        observation = None
    if observation is None or observation > now:
        freshness = 'unknown'
    elif now - observation > OBSERVATION_MAX_AGE:
        freshness = 'stale'
    else:
        freshness = 'recent'
    return {
        'window': window,
        'opens_at': (departure - BOOKING_OPENS).astimezone(UK_ZONE).strftime('%a %d %b %H:%M UK') if window == 'later' else None,
        'freshness': freshness,
        'checked_utc': observation.isoformat() if freshness != 'unknown' else None,
    }


def _matches(name, choices):
    return any(endpoint_matches(name, choice) for choice in choices)


def _daytime_minutes(arrival, departure):
    """09:00–21:00 local time after 90m arrival and 120m departure buffers."""
    start, end = arrival + timedelta(minutes=90), departure - timedelta(minutes=120)
    minutes = 0
    day = start.date()
    while day <= end.date():
        opening = datetime.combine(day, time(9), arrival.tzinfo)
        closing = datetime.combine(day, time(21), arrival.tzinfo)
        lo, hi = max(start, opening), min(end, closing)
        minutes += max(0, (hi.astimezone(UTC) - lo.astimezone(UTC)).total_seconds() / 60)
        day += timedelta(days=1)
    return int(minutes)


def cached_legs(db, run, scope, now, earliest=None, latest=None, report=None):
    """Read the current run once. Keep physical airports and the newest observation."""
    earliest = earliest or now
    run_id = run['run_id']
    if report is None:
        report = defaultdict(int)
    # Each stored flight came from a successful concrete check in this run.
    with db.connect() as conn:
        rows = [dict(r) for r in conn.execute('''
            SELECT f.*, c.complete AS check_complete FROM route_flights f JOIN route_checks c
              ON f.pdf_run_id=c.pdf_run_id AND f.origin=c.origin
             AND f.destination=c.destination AND f.travel_date=c.travel_date
            WHERE f.pdf_run_id=? ORDER BY f.departure, f.flight_code
        ''', (run_id,))]
    by_signature = {}
    allowed_dates = (str(run.get('departure_start') or '')[:10], str(run.get('departure_end') or '')[:10])
    transit = transit_scope(scope)
    for row in rows:
        origin = row.get('physical_origin') or row['origin']
        destination = row.get('physical_destination') or row['destination']
        # A grouped airport cannot prove a physical return or connection.
        if (not airport_code(origin) or not airport_code(destination)
                or (not row.get('physical_origin') and normalize_name(origin) in AIRPORT_GROUPS)
                or (not row.get('physical_destination') and normalize_name(destination) in AIRPORT_GROUPS)):
            report['omitted_times'] += 1
            continue
        if not concrete_route_allowed(origin, destination, transit):
            continue
        if ((allowed_dates[0] and row['travel_date'] < allowed_dates[0]) or
                (allowed_dates[1] and row['travel_date'] > allowed_dates[1])):
            continue
        try:
            dep_local, arr_local = flight_local_times(row, origin, destination)
            dep, arr = dep_local.astimezone(UTC), arr_local.astimezone(UTC)
        except (ValueError, TypeError, OverflowError):
            report['omitted_times'] += 1
            continue
        if dep < earliest or (latest and arr > latest):
            continue
        evidence = leg_evidence(dep, row['fetched_at'], now)
        if evidence['window'] == 'closed':
            report['closed_legs'] += 1
            continue
        sig = (endpoint_key(origin), endpoint_key(destination), row['flight_code'], dep, arr)
        existing = by_signature.get(sig)
        if existing and (existing['checked_utc'] or '') >= (evidence['checked_utc'] or ''):
            continue
        leg = dict(row, origin=origin, destination=destination, dep=dep, arr=arr,
                   dep_local=dep_local, arr_local=arr_local, **evidence)
        by_signature[sig] = leg
    return list(by_signature.values())


def released_short_trips(db, run_id, scope, origins, returns, *, leave_after=None,
                         return_by=None, destinations=(), min_stay_hours=24,
                         min_daytime_hours=8, max_stops=0, min_transfer_minutes=150,
                         max_layover_minutes=12 * 60, max_journey_minutes=0,
                         now=None, limit=100, work_limit=200000, sort_by='daytime', nights=None,
                         depart_band='', arrive_band='', overnight_mode='', avoid_via='',
                         nearby_km=0, change_minutes=0, change_cost='', leave_until=None,
                         grouped=False, focus='', country='', manchester=None):
    now = (now or datetime.now(UTC)).astimezone(UTC)
    earliest = max(now, leave_after.astimezone(UTC)) if leave_after else now
    latest = return_by.astimezone(UTC) if return_by else None
    max_stops = max(0, min(2, int(max_stops)))
    min_stay_hours = max(24, int(min_stay_hours))
    min_transfer_minutes = max(120, int(min_transfer_minutes))
    report = {'trips': [], 'places': 0, 'total': 0, 'limited': False, 'incomplete': False, 'scan_partial': False,
              'omitted_times': 0, 'closed_legs': 0, 'short_stays': 0, 'short_daylight': 0,
              'wrong_nights': 0, 'over_budget': 0, 'flight_count': 0, 'uk_departures': 0,
              'uk_returns': 0, 'window_start': None, 'window_end': None}
    run = db.get_pdf_run(run_id)
    if not run:
        return report
    report['scan_partial'] = not bool(run.get('scanned_at'))
    flights = cached_legs(db, run, scope, now, earliest, latest, report)
    outgoing, incoming = defaultdict(list), defaultdict(list)
    for leg in flights:
        outgoing[endpoint_key(leg['origin'])].append(leg)
        incoming[endpoint_key(leg['destination'])].append(leg)
    report['flight_count'] = len(flights)

    def departure_fits(leg):
        return (leg['dep'] >= earliest and (not latest or leg['arr'] <= latest)
                and (not leave_until or leg['dep_local'].date() <= leave_until)
                and in_band(leg['dep_local'], depart_band))

    # Count the same starting flights that the search can actually use.
    inbound = [f for f in flights if country_for(f['destination']) == 'United Kingdom'
               and near(f['destination'], returns, nearby_km) and in_band(f['arr_local'], arrive_band)]
    report['uk_returns'] = len(inbound)
    # Paid departures are separate starts, never edges in the Wizz graph.
    # An empty fare list must not fall back to an unrelated UK origin.
    if manchester is not None:
        from feeder_trips import _hours_setting, manchester_departures
        cutoff = now - timedelta(hours=_hours_setting('AYCF_FEEDER_WIZZ_MAX_AGE_HOURS', 24))
        outbound = []
        for leg in manchester_departures(manchester['offers'], scope, now, budget='all',
                                         via=manchester.get('via'), flight=manchester.get('flight')):
            if not departure_fits(leg) or (avoid_via and endpoint_matches(leg['destination'], avoid_via)):
                continue
            if manchester.get('budget') != 'all' and Decimal(leg['fare']['price_gbp']) >= 40:
                report['over_budget'] += 1
                continue
            outbound.append(leg)
        report['onward_count'] = 0
        min_transfer_minutes = max(180, min_transfer_minutes)
        # Manchester round trips return from the exact arrival airport.
        change_minutes = 0
    else:
        outbound = [f for f in flights if country_for(f['origin']) == 'United Kingdom'
                    and near(f['origin'], origins, nearby_km) and departure_fits(f)]
    report['uk_departures'] = len(outbound)
    if not flights:
        return report
    report['window_start'] = min(f['dep_local'].date() for f in flights).isoformat()
    report['window_end'] = max(f['dep_local'].date() for f in flights).isoformat()
    hubs = journey_hubs(scope)
    preferred = scope.get('preferred_destinations') or []
    budget = [0]

    def spend():
        budget[0] += 1
        if budget[0] > work_limit:
            report['incomplete'] = True
            return False
        return True

    def journeys(reverse=False):
        adjacency = incoming if reverse else outgoing
        paid = manchester is not None and not reverse
        starts = inbound if reverse else outbound
        # The paid hop adds one transfer, then at most two AYCF legs outbound.
        max_legs = min(3, max_stops + 2) if paid else max_stops + 1

        def walk(legs, visited):
            if not spend():
                return
            first, last = legs[0], legs[-1]
            if max_journey_minutes and (last['arr'] - first['dep']).total_seconds() / 60 > max_journey_minutes:
                return
            endpoint = first['origin'] if reverse else last['destination']
            if country_for(endpoint) == 'United Kingdom':
                return
            first_hub = paid and len(legs) == 1
            if not first_hub and not endpoint_excluded(endpoint, scope) and (
                    not destinations or (reverse and change_minutes) or near(endpoint, destinations, nearby_km)):
                yield legs
            if (len(legs) >= max_legs or (not first_hub and not _matches(endpoint, hubs))
                    or (avoid_via and endpoint_matches(endpoint, avoid_via))):
                return
            for nxt in adjacency.get(endpoint_key(endpoint), []):
                new_endpoint = nxt['origin'] if reverse else nxt['destination']
                if endpoint_key(new_endpoint) in visited:
                    continue
                if paid:
                    if not nxt['checked_utc'] or datetime.fromisoformat(nxt['checked_utc']) < cutoff:
                        continue
                    if first_hub and manchester.get('wizz_on') and nxt['travel_date'] != manchester['wizz_on']:
                        continue
                wait = ((first['dep'] - nxt['arr']) if reverse else (nxt['dep'] - last['arr'])).total_seconds() / 60
                if wait < min_transfer_minutes or (max_layover_minutes and wait > max_layover_minutes):
                    continue
                yield from walk(([nxt] + legs) if reverse else (legs + [nxt]), visited | {endpoint_key(new_endpoint)})
                if report['incomplete']:
                    return
        for leg in starts:
            yield from walk([leg], {endpoint_key(leg['origin']), endpoint_key(leg['destination'])})
            if report['incomplete']:
                return

    return_options = defaultdict(list)
    for legs in journeys(reverse=True):
        return_options[endpoint_key(legs[0]['origin'])].append(legs)

    # Each destination's earliest feasible return depends only on the outbound
    # arrival and minimum stay. Keep original discovery order for ranking ties.
    return_departures = {}
    for airport, options in return_options.items():
        indexed = sorted(enumerate(options), key=lambda item: item[1][0]['dep'])
        return_options[airport] = indexed
        return_departures[airport] = [legs[0]['dep'] for _, legs in indexed]

    def public_leg(leg):
        return {key: leg[key] for key in ('origin', 'destination', 'flight_code', 'fetched_at', 'window', 'opens_at', 'freshness', 'checked_utc')} | {
            'check_complete': bool(leg['check_complete']),
            'departure': leg['dep_local'].strftime('%a %d %b %H:%M'),
            'arrival': leg['arr_local'].strftime('%a %d %b %H:%M'),
            'departure_iso': leg['dep_local'].isoformat(),
            'arrival_iso': leg['arr_local'].isoformat(),
        }

    # Equal UTC instants in different local zones have different daytime hours.
    @lru_cache(maxsize=8192)
    def daytime(arrival, departure, zone_key):
        return _daytime_minutes(arrival, departure)

    if country == 'priority':
        from feeder_trips import DEFAULT_COUNTRIES
        allowed_countries = DEFAULT_COUNTRIES
    else:
        allowed_countries = (country,) if country else ()

    def candidates():
        for outbound_order, out in enumerate(journeys()):
            destination = out[-1]['destination']
            if focus and destination != focus:
                continue
            if allowed_countries and country_for(destination) not in allowed_countries:
                continue
            if manchester is not None:
                report['onward_count'] += 1
            airport = endpoint_key(destination)
            choices = [(airport, 0)]
            if change_minutes and nearby_km:
                for key, options in return_options.items():
                    if key == airport:
                        continue
                    km = distance_km(destination, options[0][1][0]['origin'])
                    if km is not None and km <= nearby_km:
                        choices.append((key, km))
            for key, km in choices:
                yield from pairs(out, outbound_order, destination, key, km)
                if report['incomplete']:
                    return

    def pairs(out, outbound_order, destination, airport, km):
        departures = return_departures.get(airport, ())
        # A short break still requires enough time to leave and re-enter the airport.
        move = change_minutes if km else 0
        minimum = timedelta(hours=min_stay_hours if nights is None else 3.5, minutes=move)
        threshold = out[-1]['arr'] + minimum
        strict = nights is None and min_stay_hours == 24
        start = (bisect_right if strict else bisect_left)(departures, threshold)
        report['short_stays'] += start
        preferred_destination = _matches(destination, preferred)
        for index in range(start, len(departures)):
            if not spend():
                return
            discovery_order, ret = return_options[airport][index]
            stay = (ret[0]['dep'] - out[-1]['arr']).total_seconds() / 3600
            zone = out[-1]['arr_local'].tzinfo
            local_back = ret[0]['dep'].astimezone(zone)
            stay_nights = (local_back.date() - out[-1]['arr_local'].date()).days
            if nights is not None and min(3, stay_nights) != nights:
                report['wrong_nights'] += 1
                continue
            if not within_pass_limit((out[1:] if manchester is not None else out) + ret):
                continue
            night_travel = overnight(out) or overnight(ret)
            if overnight_mode and (overnight_mode == 'only') != night_travel:
                continue
            usable_until = (ret[0]['dep'] - timedelta(minutes=move)).astimezone(zone)
            daylight = daytime(out[-1]['arr_local'], usable_until, str(zone))
            if daylight < max(0, min_daytime_hours) * 60:
                report['short_daylight'] += 1
                continue
            travel = ((out[-1]['arr'] - out[0]['dep']) + (ret[-1]['arr'] - ret[0]['dep'])).total_seconds() / 60
            legs = out + ret
            opens_later = any(leg['window'] == 'later' for leg in legs)
            needs_recheck = any(leg['freshness'] != 'recent' or not leg['check_complete'] for leg in legs)
            travel += move
            priority = (travel, -daylight, len(legs)) if sort_by == 'travel' else (-daylight, len(legs), travel)
            if sort_by == 'fees':
                priority = (len(legs), travel, -daylight)
            if manchester is not None:
                price = Decimal(out[0]['fare']['price_gbp'])
                priority = (price, *priority) if sort_by == 'fare' else (*priority, price)
            report['total'] += 1
            yield {'destination': destination, 'origin': out[0]['origin'], 'return_airport': ret[-1]['destination'],
                   'stay_hours': round(stay, 1), 'nights': stay_nights, 'overnight': night_travel,
                   'change_cost': change_cost if move else '', 'change_km': round(km, 1), 'change_minutes': move,
                   'stay_label': f'{ceil(stay * 60) // 60}h {ceil(stay * 60) % 60}m',
                   'daytime_hours': round(daylight / 60, 1),
                   'travel_hours': round(travel / 60, 1), 'stops': len(out) + len(ret) - 2,
                   'preferred': preferred_destination,
                   'different_airports': endpoint_key(out[0]['origin']) != endpoint_key(ret[-1]['destination']),
                   'outbound': out, 'return_legs': ret, 'opens_later': opens_later, 'needs_recheck': needs_recheck,
                   '_rank': (opens_later, needs_recheck, not preferred_destination, bool(move), *priority, out[0]['dep'], outbound_order, discovery_order)}
    # Keep one best pair per physical airport before the display cap. Even a
    # very frequent route uses just one slot on the discovery screen.
    best, counts = {}, defaultdict(int)

    def record(trip):
        key = endpoint_key(trip['destination'])
        counts[key] += 1
        if key not in best or trip['_rank'] < best[key]['_rank']:
            best[key] = trip
        return trip

    if grouped:
        for trip in candidates():
            record(trip)
    else:
        ranked_rows = nsmallest(max(1, limit), map(record, candidates()), key=lambda r: r['_rank'])
    leaders = sorted(best.values(), key=lambda r: r['_rank'])
    if grouped:
        ranked_rows = leaders[:max(1, limit)]
        for trip in ranked_rows:
            trip['choices'] = counts[endpoint_key(trip['destination'])]
    elif report['total'] > limit and len(leaders) > 1:
        extras = (r for r in ranked_rows if r is not best[endpoint_key(r['destination'])])
        ranked_rows = sorted((leaders + list(extras))[:max(1, limit)], key=lambda r: r['_rank'])
    report['trips'] = ranked_rows
    report['places'] = len(best)
    report['limited'] = (len(best) if grouped else report['total']) > len(ranked_rows)
    for row in report['trips']:
        del row['_rank']
        out, ret = row['outbound'], row['return_legs']
        row['last_checked'] = min(f['checked_utc'] or '' for f in out + ret)
        row['aycf_total_eur'] = estimate_aycf_fees(len(out) + len(ret) - int(manchester is not None))
        if manchester is not None:
            fare = out[0]['fare']
            row['fare'] = {key: fare[key] for key in ('airline', 'price_gbp', 'source', 'booking_url')}
            row['transfer_minutes'] = int((out[1]['dep'] - out[0]['arr']).total_seconds() // 60)
        row['outbound'] = [public_leg(f) for f in out]
        row['return_legs'] = [public_leg(f) for f in ret]
    return report
