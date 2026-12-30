"""Compare requested dates with the current inventory, separately from seat checks."""
from datetime import date, datetime, timedelta
from flask import current_app, url_for

from search_support import planner_url
from trip_notebook import PAIR_MIN_HOURS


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
                lower = max(lower, arrival_cutoff(after).date())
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


def arrival_cutoff(value):
    """Require a known arrival instant for a Manchester return search."""
    if not value:
        return None
    try:
        instant = datetime.fromisoformat(value)
        if instant.utcoffset() is not None:
            return instant + timedelta(hours=PAIR_MIN_HOURS)
    except (ValueError, TypeError, OverflowError):
        pass
    raise ValueError('Choose the Manchester outbound again to confirm your arrival time.')
