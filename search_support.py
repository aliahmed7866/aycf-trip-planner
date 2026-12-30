"""Shared search defaults, validation and presentation for both HTTP endpoints."""
import json
import os
from datetime import datetime

from flask import current_app, request, url_for
from airport_catalog import airport_code, airport_labels
from scan_scope import (AIRPORT_GROUPS, normalize_name, journey_hubs, endpoint_matches,
                        endpoint_excluded, endpoint_key, concrete_route_allowed)
from scanner import CurrentRouteGraph
from flight_eligibility import journey_minutes, open_and_checked
from short_trips import estimate_aycf_fees

DEFAULT_MAX_STOPS = 2
DEFAULT_MIN_TRANSFER = 120
DEFAULT_MAX_LAYOVER = 48 * 60
DEFAULT_MAX_JOURNEY = 0


def bounded_int(value, default, minimum, maximum):
    try:
        value = int(value)
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(maximum, value))


def form_int(name, default, minimum, maximum):
    return bounded_int(request.form.get(name), default, minimum, maximum)


def env_int(name, default, minimum, maximum):
    return bounded_int(os.environ.get(name), default, minimum, maximum)


def scanned_airports(db, run_id, scope, today):
    """Map selectable airports to the route keys actually used by this scan.

    A completed check covers its requested airports even when no seats
    appeared. For partial groups only the saved flights identify airports.
    """
    if not run_id:
        return {}, {}
    params = (run_id, today.isoformat())
    with db.connect() as conn:
        flights = conn.execute("""
            SELECT DISTINCT origin, destination, COALESCE(NULLIF(physical_origin, ''), origin),
                            COALESCE(NULLIF(physical_destination, ''), destination)
            FROM route_flights WHERE pdf_run_id=? AND travel_date>=?
            ORDER BY origin, destination, 3, 4""", params).fetchall()
        checks = conn.execute("""
            SELECT DISTINCT origin, destination, request_pairs_json, flight_count=0
            FROM route_checks WHERE pdf_run_id=? AND travel_date>=? AND complete=1
            ORDER BY origin, destination""", params).fetchall()

    bases = {endpoint_key(name): name for name in scope.get('origins', [])}
    labels = airport_labels()
    departures, arrivals = {}, {}

    def add(logical, target, physical, destination):
        if not concrete_route_allowed(physical, destination, scope):
            return
        # Some older checks use IATA codes. Never assign a city's default
        # airport to a group such as Warsaw or Rome.
        for name, route_key, choices in ((physical, logical, departures), (destination, target, arrivals)):
            key = endpoint_key(name)
            label = bases.get(key, labels.get(name.upper(), name))
            choices.setdefault(key, (label, route_key))

    for logical, target, physical, destination in flights:
        add(logical, target, physical, destination)
    for logical, destination, raw_pairs, empty in checks:
        try:
            pairs = json.loads(raw_pairs) if raw_pairs else []
        except (ValueError, TypeError):
            pairs = []
        if not pairs and empty:
            add(logical, destination, logical, destination)
        if isinstance(pairs, list):
            for pair in pairs:
                if isinstance(pair, list) and len(pair) == 2 and all(isinstance(s, str) and s for s in pair):
                    add(logical, destination, *pair)

    order = sorted(departures, key=lambda key: (key not in bases, normalize_name(departures[key][0])))
    return dict(departures[key] for key in order), dict(arrivals.values())


def scanned_departures(db, run_id, scope, today):
    return scanned_airports(db, run_id, scope, today)[0]


def planner_url(origins, destinations, start_date, days=1, stops=0, transfer=120, return_date=None, *, after=None):
    """Link to an editable search without copying the POST or a session token."""
    if 'index' not in current_app.view_functions:
        return None
    return url_for('index', edit='route', origins=origins, destinations=destinations,
                   start_date=start_date, days=days, max_stops=stops, min_transfer_minutes=transfer,
                   return_start_date=return_date, after=after or None, _anchor='scan-form')


def discovery_origins(departures):
    """Search each cached route key once when no specific airport was selected."""
    return sorted(set(departures.values()), key=normalize_name)


def city_lookup(graph, departures=None):
    cities = {normalize_name(city): city for city in graph.cities()}
    for group, members in AIRPORT_GROUPS.items():
        city = cities.get(normalize_name(group))
        if city:
            for member in members:
                cities.setdefault(normalize_name(member), city)
    for label, logical in (departures or {}).items():
        cities[normalize_name(label)] = logical
        if normalize_name(label) not in AIRPORT_GROUPS and (code := airport_code(label)):
            cities[normalize_name(code)] = logical
    return cities



def canonical_city(graph, value):
    return city_lookup(graph).get(normalize_name(value)) if value else None


def approved_connections(items, scope):
    approved = journey_hubs(scope)
    out = []
    for item in items:
        path = item.get("path") or []
        if path and any(endpoint_excluded(endpoint, scope) for endpoint in (path[0], path[-1])):
            continue
        if len(path) <= 2:
            out.append(item)
            continue
        intermediate = path[1:-1]
        if approved and all(any(endpoint_matches(hub, candidate) for candidate in approved) for hub in intermediate):
            out.append(item)
    return out


def decorate_itineraries(items, max_journey_minutes=0):
    out = []
    for item in items:
        legs = item.get("legs") or []
        if not legs:
            continue
        first, last = legs[0], legs[-1]
        try:
            total_minutes = max(0, int(journey_minutes(legs)))
        except Exception:
            total_minutes = 0
        if max_journey_minutes and total_minutes > max_journey_minutes:
            continue
        path = item.get("path") or [first.get("origin"), last.get("destination")]
        waits = item.get("connection_minutes_list")
        if not isinstance(waits, list):
            waits = []
            for previous, following in zip(legs, legs[1:]):
                try:
                    wait = datetime.fromisoformat(following["departure"]) - datetime.fromisoformat(previous["arrival"])
                    waits.append(max(0, int(wait.total_seconds() // 60)))
                except Exception:
                    waits.append(0)
        connections = []
        for idx, minutes in enumerate(waits):
            connections.append({"hub": path[idx + 1] if idx + 1 < len(path) - 1 else "", "minutes": int(minutes), "risky": 120 <= int(minutes) < 150})
        row = dict(item)
        row.update({
            "open_and_checked": all(open_and_checked(leg) for leg in legs),
            "estimated_fees": estimate_aycf_fees(len(legs)),
            "origin": path[0], "destination": path[-1],
            "hubs": path[1:-1], "hub": " + ".join(path[1:-1]),
            "stop_count": max(0, len(legs) - 1), "is_direct": len(legs) == 1,
            "total_minutes": total_minutes, "connections": connections,
            "connection_minutes_list": waits,
            "connection_minutes": min(waits) if waits else None,
            "risky_connection": any(c["risky"] for c in connections),
            "departure_time": (first.get("departure_iso") or first.get("departure", ""))[11:16],
            "arrival_time": (last.get("arrival_iso") or last.get("arrival", ""))[11:16],
        })
        out.append(row)
    out.sort(key=lambda r: (r["stop_count"], r["risky_connection"], r.get("total_minutes", 0), r["legs"][0].get("departure", "")))
    return out


def append_unique(target, seen, items):
    for item in items:
        sig = tuple((endpoint_key(leg.get('origin')), endpoint_key(leg.get('destination')),
                     leg.get('flight_code'), leg.get('departure_iso') or leg.get('departure'))
                    for leg in item.get('legs') or [])
        if sig and sig not in seen:
            seen.add(sig)
            target.append(item)
