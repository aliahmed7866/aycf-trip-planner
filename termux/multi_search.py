"""Multi-origin / multi-destination AYCF journey search for the Termux web app."""

import os
import hmac
from datetime import date
from pathlib import Path

from flask import Blueprint, flash, redirect, render_template, request, session, url_for

from cache_db import ScanCacheDB
from journey_coverage import arrival_cutoff, route_coverage, record_checks, return_preference
from itinerary_search import cached_scan_itineraries
from search_cache import SearchCache, scan_readiness
from search_support import (DEFAULT_MAX_STOPS, DEFAULT_MIN_TRANSFER, DEFAULT_MAX_LAYOVER,
                            DEFAULT_MAX_JOURNEY, env_int as _env_int, form_int as _form_int,
                            city_lookup, scanned_airports, planner_url, discovery_origins as _scanned_origins,
                            approved_connections as _approved_connections,
                            decorate_itineraries as _decorate, append_unique as _append_unique)
from recommendation_preferences import scan_scope_with_preferences
from scan_scope import normalize_name, load_scope, scan_plan, scope_fingerprint, scan_window, scan_run_id
from scanner import CurrentRouteGraph

bp = Blueprint("multi_search", __name__)

ROOT = Path(__file__).resolve().parent.parent


def _cache_dir() -> str:
    return os.environ.get("AYCF_CACHE_DIR", str(ROOT / "cache"))


def _graph() -> CurrentRouteGraph:
    direct_dir = Path(_cache_dir()) / "direct-data"
    return CurrentRouteGraph(str(direct_dir))


def _current_scope_run(graph: CurrentRouteGraph, db: ScanCacheDB):
    frame = graph.latest_frame()
    pairs = sorted(set(zip(frame["departure_from"], frame["departure_to"])))
    generated = str(frame["data_generated"].iloc[0]).strip() if "data_generated" in frame.columns and len(frame) else ""
    # Use the same enriched scope as the planner page and morning workers.
    # Preferences and enabled watches are part of the run fingerprint.
    scope = scan_scope_with_preferences(load_scope())
    plan = scan_plan(pairs, scope, days=scan_window(frame)["days"], reuse_routes=True)
    selected_pairs = plan["routes"]
    scope_id = scope_fingerprint(scope)
    run_id = scan_run_id(generated, scope, selected_pairs)
    from scan_inventory import prepare_inventory
    run = prepare_inventory(db, run_id, generated, frame, selected_pairs, scope, scope_id)
    return {"scope": scope, "run_id": run_id, **scan_readiness(db, run_id, run)}


@bp.post("/multi-scan")
def scan():
    expected = session.get("csrf_token", "")
    supplied = request.form.get("csrf_token", "")
    if not expected or not supplied or not hmac.compare_digest(expected, supplied):
        flash("Your form expired. Please submit the search again.", "warning")
        return redirect(url_for("index"))

    graph = _graph()
    db = ScanCacheDB()
    scope_ctx = _current_scope_run(graph, db)
    if not scope_ctx.get("usable", scope_ctx["ready"]):
        flash("The current scan scope has not completed yet. Run the morning cache first.", "warning")
        return redirect(url_for("index"))

    if scope_ctx.get("partial"):
        flash("Refresh pending. Results include previously found flights whose availability may have changed.", "warning")

    departures, arrivals = scanned_airports(db, scope_ctx["run_id"], scope_ctx["scope"], date.today())
    cities = city_lookup(graph, arrivals)
    raw_destinations = [str(x).strip() for x in request.form.getlist("destinations") if str(x).strip()]
    destinations = []
    for raw in raw_destinations:
        city = cities.get(normalize_name(raw))
        if city and city not in destinations:
            destinations.append(city)
    invalid_destinations = [x for x in raw_destinations if not cities.get(normalize_name(x))]
    if invalid_destinations:
        flash("Choose destinations from the current AYCF route list.", "warning")
        return redirect(url_for("index"))

    cities = city_lookup(graph, departures)
    raw_origins = [str(x).strip() for x in request.form.getlist("origins") if str(x).strip()]
    origins = []
    for raw in raw_origins:
        city = cities.get(normalize_name(raw))
        if city and city not in origins:
            origins.append(city)

    if any(not cities.get(normalize_name(raw)) for raw in raw_origins):
        flash("Choose starting airports from the current AYCF route list.", "warning")
        return redirect(url_for("index"))

    if origins and destinations and len(set(origins + destinations)) == 1:
        flash("Choose a different destination from your starting airport.", "warning")
        return redirect(url_for("index"))

    destination_only = bool(destinations and not raw_origins)
    if destination_only:
        # Skip same-airport pairs in the loop below, so selecting two
        # destinations still permits departures from one to the other.
        origins = _scanned_origins(departures)
    if not origins:
        flash("Select at least one starting airport, or choose a destination on its own to discover where you can fly from.", "warning")
        return redirect(url_for("index"))

    try:
        start_day = date.fromisoformat((request.form.get("start_date") or "").strip())
    except ValueError:
        start_day = date.today()
    start_day = max(start_day, date.today())

    days = _form_int("days", 4, 1, 4)
    max_stops = _form_int("max_stops", DEFAULT_MAX_STOPS, 0, 2)
    min_transfer = _form_int("min_transfer_minutes", DEFAULT_MIN_TRANSFER, 120, 600)
    max_layover = DEFAULT_MAX_LAYOVER  # Discover up to 48h per connection; results filters narrow this.
    max_journey = DEFAULT_MAX_JOURNEY  # Journey duration is a reversible results filter.
    max_results = _env_int("AYCF_MAX_RESULTS", 100, 1, 500)
    max_paths = _env_int("AYCF_MAX_PATHS_PER_DAY", 250, 10, 1000)

    wants_return = request.form.get("return_trip") == "on"
    if wants_return and (not raw_origins or not raw_destinations):
        flash("Choose a starting airport and destination for a return, or select one way.", "warning")
        return redirect(url_for("index"))
    try:
        after = request.form.get("after")
        cutoff = arrival_cutoff(after, raw_origins)
        if cutoff:
            start_day = max(start_day, cutoff.date())
    except ValueError as exc:
        flash(str(exc), "warning")
        return redirect(url_for("index"))
    try:
        return_start = date.fromisoformat((request.form.get("return_start_date") or "").strip()) if wants_return else start_day
    except ValueError:
        return_start = start_day
    return_start = max(return_start, start_day)

    outbound, returns = [], []
    seen_outbound, seen_return = set(), set()
    search_db = SearchCache(db, scope_ctx["run_id"])
    coverage = route_coverage(search_db, raw_origins, raw_destinations, start_day, days,
                              max_stops, min_transfer, return_start if wants_return else None, after=after)
    check_out = not coverage.get("outbound") or coverage["outbound"]["covered"]
    check_back = wants_return and (not coverage.get("return") or coverage["return"]["covered"])

    try:
        if check_out and not destinations:
            for origin in origins:
                found, _ = cached_scan_itineraries(graph, search_db, origin, None, start_day, days=days, earliest_departure=cutoff, max_stops=max_stops, min_transfer_minutes=min_transfer, limit=max_results, max_paths_per_day=max_paths, pdf_run_id=scope_ctx["run_id"], max_transfer_minutes=max_layover, scope=scope_ctx["scope"], approved_hubs=scope_ctx["scope"].get("connection_hubs") or [], max_journey_minutes=max_journey, requested_origins=raw_origins, requested_destinations=raw_destinations)
                _append_unique(outbound, seen_outbound, _approved_connections(found, scope_ctx["scope"]))
        elif check_out:
            for origin in origins:
                for destination in destinations:
                    if origin == destination:
                        continue
                    found, _ = cached_scan_itineraries(graph, search_db, origin, destination, start_day, days=days, earliest_departure=cutoff, max_stops=max_stops, min_transfer_minutes=min_transfer, limit=max_results, max_paths_per_day=max_paths, pdf_run_id=scope_ctx["run_id"], max_transfer_minutes=max_layover, scope=scope_ctx["scope"], approved_hubs=scope_ctx["scope"].get("connection_hubs") or [], max_journey_minutes=max_journey, requested_origins=raw_origins, requested_destinations=raw_destinations)
                    _append_unique(outbound, seen_outbound, _approved_connections(found, scope_ctx["scope"]))
        record_checks(coverage, "outbound", search_db)
        outbound = _decorate(outbound, max_journey)[:max_results]
        prefer_return = return_preference(outbound) if check_back else None
        if check_back:
            for destination in destinations:
                for origin in origins:
                    if destination == origin:
                        continue
                    found, _ = cached_scan_itineraries(graph, search_db, destination, origin, return_start, days=days, prefer_return=prefer_return, max_stops=max_stops, min_transfer_minutes=min_transfer, limit=max_results, max_paths_per_day=max_paths, pdf_run_id=scope_ctx["run_id"], max_transfer_minutes=max_layover, scope=scope_ctx["scope"], approved_hubs=scope_ctx["scope"].get("connection_hubs") or [], max_journey_minutes=max_journey, requested_origins=raw_destinations, requested_destinations=raw_origins)
                    _append_unique(returns, seen_return, _approved_connections(found, scope_ctx["scope"]))
        record_checks(coverage, "return", search_db)
    except Exception as exc:
        flash(f"Cache search failed safely: {exc}", "danger")
        return redirect(url_for("index"))

    returns = _decorate(returns, max_journey)
    if prefer_return and len(returns) > max_results:
        returns.sort(key=lambda row: not prefer_return(row['legs']))
    returns = returns[:max_results]
    hubs = sorted({hub for row in outbound + returns for hub in row.get("hubs", [])})

    display_origins = raw_origins or (origins if not destination_only else [])
    display_destinations = raw_destinations or destinations
    destination_label = " + ".join(display_destinations) if display_destinations else None
    origin_label = " + ".join(display_origins) if display_origins else "Any scanned origin"

    edit_url = planner_url(raw_origins, raw_destinations, start_day, days,
                           max_stops, min_transfer, return_start if wants_return else None, after=after)
    return render_template("results.html", date_ranges=coverage, cutoff=cutoff, edit_search_url=edit_url, outbound=outbound, returns=returns, origins=display_origins, origin=origin_label, destination=destination_label, start_date=start_day.isoformat(), return_start_date=return_start.isoformat() if wants_return else None, days=days, max_stops=max_stops, min_transfer_minutes=min_transfer, max_layover_minutes=max_layover, max_journey_minutes=max_journey, live_requests=0, return_requested=wants_return, result_source="morning-cache", cache_misses=len(search_db.missing), cache_stats=db.stats(scope_ctx["run_id"]), results_limited=(len(outbound) >= max_results or len(returns) >= max_results), result_hubs=hubs, destination_only=destination_only)
