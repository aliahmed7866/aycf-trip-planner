"""Local-only filtering. Distances never turn two airports into a connection."""
import csv
from functools import lru_cache
from math import asin, cos, radians, sin, sqrt
from pathlib import Path

from airport_catalog import airport_code
from scan_scope import AIRPORT_GROUPS, endpoint_matches, normalize_name

BANDS = {'': 'Any time', '0': '00:00–05:59', '6': '06:00–11:59',
         '12': '12:00–17:59', '18': '18:00–23:59'}
STAYS = {'day': 0, 'night1': 1, 'night2': 2, 'night3': 3}


@lru_cache(maxsize=1)
def _positions():
    # Rounded IATA airport coordinates from airportsdata 20261229 (MIT).
    with Path(__file__).with_name('airport_positions.csv').open() as stream:
        return {row['iata']: (radians(float(row['latitude'])), radians(float(row['longitude'])))
                for row in csv.DictReader(stream)}


@lru_cache(maxsize=8192)
def distance_km(a, b):
    left, right = (_positions().get(airport_code(name)) for name in (a, b))
    if not left or not right:
        return None
    x, y = left
    u, v = right
    h = sin((x-u)/2)**2 + cos(x)*cos(u)*sin((y-v)/2)**2
    return 12742 * asin(sqrt(min(1, h)))


def near(name, choices, radius):
    if any(endpoint_matches(name, choice) for choice in choices):
        return True
    if radius:
        for choice in choices:
            for airport in AIRPORT_GROUPS.get(normalize_name(choice), [choice]):
                km = distance_km(name, airport)
                if km is not None and km <= radius:
                    return True
    return False


def in_band(stamp, band):
    return not band or stamp.hour // 6 == int(band) // 6


def overnight(legs):
    return (legs[0]['dep_local'].date() != legs[-1]['arr_local'].date() or
            any(a['arr_local'].date() != b['dep_local'].date() for a, b in zip(legs, legs[1:])))


def within_pass_limit(legs):
    if len(legs) <= 3:
        return True
    days = [leg['dep_local'].date() for leg in legs]
    return all(days.count(d) <= 3 for d in set(days))
