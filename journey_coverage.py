"""Compare requested dates with the current inventory, separately from seat checks."""
from datetime import date, datetime, timedelta, timezone
from flask import current_app, url_for

from airport_catalog import airport_code, normalize_name, PDF_AIRPORT_GROUPS
from search_support import planner_url
from short_trips import airport_zone
from trip_notebook import PAIR_MIN_HOURS


def return_preference(outbound):
    """Prioritise feasible returns before a result cap, keeping independent browsing."""
    def airports(legs):
        names = [legs[0]['origin']] + [leg['destination'] for leg in legs]
        if any(not leg.get('departure_iso') or not leg.get('arrival_iso') for leg in legs):
            return None
        if any(normalize_name(name) in PDF_AIRPORT_GROUPS for name in names):
            return None
        start, end = airport_code(names[0]), airport_code(names[-1])
        return (start, end) if start and end else None

    # Only the earliest arrival matters for a given route and daily leg count.
    options = {}
    for row in outbound:
        legs = row['legs']
        pair = airports(legs)
        if pair:
            ready = datetime.fromisoformat(legs[-1]['arrival_iso']) + timedelta(hours=PAIR_MIN_HOURS)
            days = tuple(leg['departure_iso'][:10] for leg in legs)
            times = options.setdefault(pair[::-1], {})
            times[days] = min(times.get(days, ready), ready)
    if not options:
        return None

    def fits(legs):
        times = options.get(airports(legs))
        if not times:
            return False
        departure = datetime.fromisoformat(legs[0]['departure_iso'])
        days = tuple(leg['departure_iso'][:10] for leg in legs)
        return any(departure >= ready and all(days.count(d) + out_days.count(d) <= 3 for d in days)
                   for out_days, ready in times.items())
    return fits


def date_coverage(first, last, start, end):
    if not first or not last:
        return None
    begin, finish = max(first, start), min(last, end)
    return dict(first=first, last=last, start=start, end=end, requested=(end - start).days + 1,
                covered=max(0, (finish - begin).days + 1))


def route_coverage(cache, origins, destinations, start, days, stops, transfer, back=None, *, after=None):
    ranges = {}
    for direction, day, starts, ends in [('outbound', start, origins, destinations),
                                         ('return', back, destinations, origins)]:
        if day is None:
            continue
        end = day + timedelta(days=min(days - 1, (date.max - day).days))
        info = date_coverage(cache.start, cache.end, day, end)
        if not info:
            continue
        if info['covered'] < info['requested']:
            # Preserve the whole search, including the Manchester arrival limit.
            lower = max(date.today(), info['first'])
            if after:
                lower = max(lower, arrival_cutoff(after, origins).date())
            if lower <= info['last']:
                proposed_start = min(max(start, lower), info['last'])
                proposed_back = min(max(back, proposed_start), info['last']) if back else None
                info['alternative'] = planner_url(origins, destinations, proposed_start, 1, stops, transfer,
                                                  proposed_back, after=after)
                info['alternative_day'] = proposed_start if direction == 'outbound' else proposed_back
        if 'watches.watchlist' in current_app.view_functions and len(starts) == len(ends) == 1:
            info['watch'] = url_for('watches.watchlist', origin=starts[0], destination=ends[0],
                                    date_from=day, date_to=end, _anchor='create-watch')
        ranges[direction] = info
    return ranges


def record_checks(ranges, direction, cache):
    """No route in the graph and missing checks are both different from verified zero."""
    info = ranges.get(direction)
    if info:
        checks = cache.consulted
        info['unknown'] = not checks or None in checks.values()
        info['empty'] = bool(checks) and all(value is False for value in checks.values())
    cache.consulted.clear()


def arrival_cutoff(value, origins=()):
    """Require a known arrival instant for a Manchester return search."""
    if not value:
        return None
    try:
        instant = datetime.fromisoformat(value)
        if instant.utcoffset() is not None:
            zone = airport_zone(origins[0]) if len(origins) == 1 else None
            # The waiting period is elapsed time, even across a clock change.
            earliest = instant.astimezone(timezone.utc) + timedelta(hours=PAIR_MIN_HOURS)
            return earliest.astimezone(zone or instant.tzinfo)
    except (ValueError, TypeError, OverflowError):
        pass
    raise ValueError('Choose the Manchester outbound again to confirm your arrival time.')
