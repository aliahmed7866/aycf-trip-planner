"""Resolve each cached observation once, using the same rules in every view."""
from datetime import date, datetime, timezone

from airport_catalog import CURRENT_WIZZ_IATA, PDF_AIRPORT_GROUPS, airport_code, normalize_name
from short_trips import _flight_time, flight_local_times, leg_evidence


def now_utc():
    return datetime.now(timezone.utc)


def flight_status(evidence, check_complete):
    if evidence['window'] == 'closed':
        return None
    if evidence['window'] == 'unknown':
        return 'Verify times'
    if not check_complete:
        return 'Awaiting refresh'
    if evidence['freshness'] != 'recent':
        return 'Recheck needed'
    if evidence['window'] == 'later':
        return 'Opens later'
    return 'Available when checked'


def assess_flight(row, now):
    """Use physical airports, local clocks and the flight's own observation.

    A missing arrival clock cannot make a known closed departure usable. Keep
    coherent legacy clocks for browsing, but never treat them as proof of seats.
    """
    origin = row.get('physical_origin') or row['origin']
    destination = row.get('physical_destination') or row['destination']
    try:
        day = date.fromisoformat(row['travel_date'])
        dep = datetime.fromisoformat(row['departure'])
        arr = datetime.fromisoformat(row['arrival'])
    except (ValueError, TypeError, OverflowError):
        return None
    try:
        dep, arr = flight_local_times(row, origin, destination)
        departure = dep.astimezone(timezone.utc)
        local = True
    except (ValueError, TypeError, OverflowError):
        if dep.date() != day or (dep.tzinfo is None) != (arr.tzinfo is None) or arr <= dep:
            return None
        local = False
        departure = None
        try:
            known = _flight_time(row, 'departure', origin)
            if known.date() == day:
                departure = known.astimezone(timezone.utc)
        except (ValueError, TypeError, OverflowError):
            pass
    evidence = leg_evidence(departure, row.get('fetched_at'), now)
    complete = bool(row.get('check_complete'))
    status = flight_status(evidence, complete)
    if status is None:
        return None
    return dict(origin=origin, destination=destination, day=day, dep=dep, arr=arr,
                local=local, check_complete=complete,
                status=status if local else 'Verify times', **evidence)


def elapsed_minutes(start, end):
    """Compare instants through clock changes, preserving unverified legacy clocks."""
    if start.tzinfo is not None and end.tzinfo is not None:
        start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    else:
        start, end = start.replace(tzinfo=None), end.replace(tzinfo=None)
    return (end - start).total_seconds() / 60


def journey_minutes(legs):
    first, last = legs[0], legs[-1]
    exact = first.get('departure_iso') and last.get('arrival_iso')
    dep = datetime.fromisoformat(first['departure_iso' if exact else 'departure'])
    arr = datetime.fromisoformat(last['arrival_iso' if exact else 'arrival'])
    return elapsed_minutes(dep, arr)


def open_and_checked(leg):
    """Select actionable departures from either a flight card or a route leg."""
    return bool(leg.get('window') == 'open' and leg.get('freshness') == 'recent'
                and leg.get('check_complete') and (leg.get('local') or leg.get('departure_iso'))
                and (leg.get('flight_code') or '').strip()
                and all(normalize_name(leg.get(key, '')) not in PDF_AIRPORT_GROUPS and
                        airport_code(leg.get(key, '')) in CURRENT_WIZZ_IATA for key in ('origin', 'destination')))
