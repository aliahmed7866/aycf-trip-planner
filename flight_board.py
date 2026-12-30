"""Browse one saved scan and carry a specific flight's route into the planner."""
from collections import Counter
from datetime import date, datetime, timezone

from airport_catalog import CURRENT_WIZZ_IATA, airport_code, airport_labels
from scan_scope import (AIRPORT_GROUPS, concrete_route_allowed, endpoint_key,
                        endpoint_matches, normalize_name)
from search_support import planner_url
from short_trips import flight_local_times, leg_evidence


PAGE_SIZE = 24


def _utc_now():
    return datetime.now(timezone.utc)


def _code(name):
    return '' if normalize_name(name) in AIRPORT_GROUPS else airport_code(name)


def _matching(names, query):
    """Allow city searches but never expand a specific IATA code to its group."""
    if not query:
        return set(names)
    code = _code(query)
    if code in CURRENT_WIZZ_IATA:
        return {name for name in names if _code(name) == code}
    key = normalize_name(query)
    return {name for name in names if key and (
        key in normalize_name(name) or endpoint_matches(name, query))}


def _checked(value):
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo:
            stamp = stamp.astimezone(timezone.utc)
        return stamp.strftime('%d %b, %H:%M UTC')
    except (ValueError, TypeError, OverflowError):
        return 'Time unknown'


def _status(row, now):
    """Return no card for a closed window, including flights already gone."""
    if not row['local']:
        return 'Verify times', None
    departure = row['dep'].astimezone(timezone.utc)
    evidence = leg_evidence(departure, row['fetched_at'], now)
    if evidence['window'] == 'closed':
        return None, None
    if not row['check_complete']:
        return 'Awaiting refresh', evidence['opens_at']
    if evidence['freshness'] != 'recent':
        return 'Recheck needed', evidence['opens_at']
    if evidence['window'] == 'later':
        return 'Opens later', evidence['opens_at']
    return 'Available when checked', None


def _day_label(day, today):
    diff = (day - today).days
    return ('Today' if diff == 0 else 'Tomorrow' if diff == 1 else day.strftime('%a %d %b'))


def _inventory(db, ctx, today, now):
    labels = airport_labels()
    bases = {endpoint_key(name): name for name in ctx['scope'].get('origins', [])}
    seen = set()
    with db.connect() as conn:
        rows = conn.execute("""
            SELECT f.*, c.complete AS check_complete
            FROM route_flights f LEFT JOIN route_checks c
              USING (pdf_run_id, origin, destination, travel_date)
            WHERE f.pdf_run_id=? AND f.travel_date>=?
            ORDER BY f.travel_date, f.departure, f.origin, f.destination, f.flight_code
        """, (ctx['run_id'], today.isoformat()))
        for row in rows:
            origin = row['physical_origin'] or row['origin']
            destination = row['physical_destination'] or row['destination']
            if not concrete_route_allowed(origin, destination, ctx['scope']):
                continue
            try:
                dep = datetime.fromisoformat(row['departure'])
                arr = datetime.fromisoformat(row['arrival'])
                day = date.fromisoformat(row['travel_date'])
            except (ValueError, TypeError):
                continue
            flight = dict(row)
            try:
                dep, arr = flight_local_times(flight, origin, destination)
                flight['local'] = True
            except (ValueError, TypeError, OverflowError):
                # Legacy checks can have only a city label and scan clocks.
                if dep.date() != day or (dep.tzinfo is None) != (arr.tzinfo is None) or arr <= dep:
                    continue
                flight['local'] = False
            flight['dep'] = dep
            flight['status'], flight['opens_at'] = _status(flight, now)
            if flight['status'] is None:
                continue
            signature = (origin, destination, row['flight_code'], row['departure'], row['arrival'])
            if signature in seen:
                continue
            seen.add(signature)
            for key, name in [('origin', origin), ('destination', destination)]:
                flight[key] = bases.get(endpoint_key(name), labels.get(name.upper(), name))
            flight.update(arr=arr, day=day, overnight=(arr.date() - day).days)
            yield flight


def flight_board(db, ctx, today, args):
    """Use one read for counts, airport suggestions, filters and pagination."""
    if not ctx['usable']:
        return {}
    # One cutoff for the cards, airport suggestions, date totals and pages.
    rows = list(_inventory(db, ctx, today, _utc_now()))
    fields = ('origin', 'destination', 'flight', 'date')
    filters = {key: args.get(key, '').strip() for key in fields}
    options = {key: {row[key]: _code(row[key]) for row in rows}
               for key in ('origin', 'destination')}
    origins = _matching(options['origin'], filters['origin'])
    destinations = _matching(options['destination'], filters['destination'])
    number = ''.join(filters['flight'].upper().split())
    matches = [row for row in rows if row['origin'] in origins and row['destination'] in destinations
               and number in ''.join(row['flight_code'].upper().split())]
    counts = Counter(row['day'] for row in matches)
    dates = sorted({row['day'] for row in rows})
    day_options = [(day.isoformat(), _day_label(day, today), counts[day]) for day in dates]
    selected = filters['date']
    shown = [row for row in matches if not selected or row['travel_date'] == selected]
    page_count = max(1, (len(shown) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(1, min(args.get('page', 1, type=int), page_count))
    visible = shown[(page - 1) * PAGE_SIZE:page * PAGE_SIZE]
    for row in visible:
        row['checked'] = _checked(row['fetched_at'])
        row['plan'] = planner_url([row['origin']], [row['destination']], row['travel_date'])
    active = {key: value for key, value in filters.items() if value}
    return dict(flights=visible, filters=filters, active=active, airports=options,
                day_options=day_options, total=len(shown), all_dates=len(matches),
                page=page, page_count=page_count)
