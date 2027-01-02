"""Priority morning scan: selected UK origins first, then selected reachable hubs."""

import os
import time
from datetime import date

from cache_db import ScanCacheDB
from direct_pdf import refresh_direct_snapshot
from morning_scan import CapturedRequestWizzClient, _apply_wizz_runtime, _cache_dir, _mirror_for_web, _scan_days, verify_scan_requests
from parallel_fetch import ParallelFetcher
from recommendation_preferences import scan_scope_with_preferences
from scan_scope import airport_variants, load_scope, route_priority, scan_plan, scope_fingerprint, scan_run_id, scope_summary, scan_jobs, configured_workers, origin_variants
from session_vault import SessionVault
from scanner import WizzSessionExpired
from station_resolver import prepare_required_stations
from scan_observability import log as print
from daily_verification import DailyVerification, verified_group_counts, verified_today
from scan_service_errors import ServicePause
from termux.run_state import write_status


def _bounded_int(name: str, default: int, low: int, high: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except ValueError:
        value = default
    return max(low, min(high, value))


def _adaptive_refresh_ttl(travel_day, cached_count: int, high_value: bool) -> int:
    """Choose a conservative freshness window for AYCF's short booking window."""
    offset = (travel_day - date.today()).days
    has_seats = int(cached_count or 0) > 0
    if offset <= 0:
        ttl = 600 if has_seats else 1200
    elif offset == 1:
        ttl = 900 if has_seats else 1800
    elif offset == 2:
        ttl = 1800 if has_seats else 3600
    else:
        ttl = 3600 if has_seats else 5400
    if high_value:
        ttl = max(600, int(ttl * 0.75))
    return ttl


def _prior_partial(db, run_id):
    # A finished partial pass attempted the whole plan. An interrupted scan,
    # a previous PDF/scope or carried-over inventory cannot establish that.
    with db.connect() as conn:
        row = conn.execute("""SELECT started_at FROM scan_runs
            WHERE pdf_run_id=? AND status='partial' AND completed_at IS NOT NULL
            ORDER BY id DESC LIMIT 1""", (run_id,)).fetchone()
    return bool(row and verified_today(row['started_at']))


def _small_gaps(jobs, total, daily):
    """Only isolate a few unverified airports after at least 95% coverage."""
    if not jobs or len(jobs) > 20 or len(jobs) * 20 > total:
        return set()
    missing = daily.missing_keys(jobs)
    return missing if len(missing) <= 20 else set()


def run(force: bool = False) -> dict:
    from wizz_rate_limit import check_cooldown
    check_cooldown()
    db = ScanCacheDB()
    with db.scan_lock() as acquired:
        if not acquired:
            return {"ok": True, "skipped": True, "state": "already_running", "scan_performed": False,
                    "reason": "A scan is already running"}
        return _run_locked(db, force)


def _run_locked(db, force: bool = False, *, before_scan=None) -> dict:
    cache_root = _cache_dir()
    _, df, generated, departure_start, departure_end = refresh_direct_snapshot(
        cache_root,
        os.environ.get("AYCF_PDF_URL", "https://multipass.wizzair.com/aycf-availability.pdf"),
    )
    _mirror_for_web(cache_root, df, generated)

    # IMPORTANT: the daily live scan topology comes only from the current AYCF
    # PDF. The public Wizz route sitemap is a reference/catalogue source only.
    all_route_pairs = sorted(set(zip(df["departure_from"], df["departure_to"])))
    days = list(_scan_days(departure_start, departure_end))
    planned_dates = ", ".join(map(str, days)) or "none"
    print(f"[AYCF] Published departure window: {departure_start.date()} through {departure_end.date()} | planned dates: {planned_dates}", flush=True)
    if not days:
        return {'ok': False, 'state': 'stale_pdf', 'scan_performed': False,
                'reason': 'The AYCF PDF departure window has expired; waiting for a current PDF.'}
    # The saved login can stay healthy for months. Directory maintenance
    # must not depend on login renewal, and must precede the scope fingerprint.
    from route_directory import refresh_if_due
    if refresh_if_due():
        print('[AYCF] Airport directory updated from the saved Wizz session.', flush=True)
    scope = scan_scope_with_preferences(load_scope())
    workers = configured_workers(scope)
    from wizz_rate_limit import BASE_INTERVAL, rate_limit_status
    start_interval = max(rate_limit_status()['effective_request_interval'], float(os.environ.get("AYCF_GLOBAL_REQUEST_INTERVAL", str(BASE_INTERVAL))))
    refresh_override_raw = os.environ.get("AYCF_MANUAL_REFRESH_TTL_SECONDS")
    manual_refresh_ttl = _bounded_int("AYCF_MANUAL_REFRESH_TTL_SECONDS", 1800, 0, 21600) if refresh_override_raw is not None else None

    plan = scan_plan(
        all_route_pairs,
        scope,
        days=len(days),
        seconds_per_request=float(os.environ.get("AYCF_SCAN_SECONDS_PER_CHECK", "1.25")),
    )
    primary_routes, hub_routes = plan["primary_routes"], plan["hub_routes"]
    route_entries = [("primary", a, b) for a, b in primary_routes] + [("hub", a, b) for a, b in hub_routes]
    if not route_entries:
        raise RuntimeError("Your scan scope matches no routes in the current AYCF PDF. Adjust Morning scan scope in the app.")

    scope_id = scope_fingerprint(scope)
    route_pairs = [(a, b) for _, a, b in route_entries]
    run_id = scan_run_id(generated, scope, route_pairs)

    scan_end = departure_end.isoformat() if days[-1] == departure_end.date() else days[-1].isoformat()
    db.upsert_pdf_run(run_id, generated.isoformat(), departure_start.isoformat(), scan_end, len(route_pairs), scope_id=scope_id, scope=scope)
    from scan_inventory import preserve_inventory
    preserve_inventory(db, run_id, route_pairs, scope)
    current = db.get_pdf_run(run_id)
    # Manual runs resume unfinished work too. Only the explicit fresh action
    # resets it; cache expiry must not make an interrupted long scan start over.
    all_jobs = scan_jobs(plan, scope, days)
    verified = {} if before_scan is not None else verified_group_counts(db, run_id, all_jobs)
    if (before_scan is None and current and current.get("scanned_at")
            and len(verified) == len(all_jobs)):
        return {"ok": True, "skipped": True, "state": "already_current", "reason": "Selected checks already verified today (UTC)", "pdf_run_id": run_id, "scope_id": scope_id}

    jobs = all_jobs
    daily_cache = None
    all_keys = {DailyVerification.key(a, b, j[3]) for j in all_jobs for a, b in j[6]}
    missing = all_keys
    if before_scan is None:
        daily_cache = DailyVerification(db)
        daily_cache.preload(all_jobs)
        jobs = daily_cache.restore_groups(run_id, jobs, verified)
        jobs = daily_cache.order_retry_jobs(run_id, jobs)
        missing = daily_cache.missing_keys(jobs)
    reused = len(all_keys - missing)
    prior_partial = before_scan is None and _prior_partial(db, run_id)
    coordinator = None
    if jobs:
        station_names = {station for job in jobs for a, b in job[6]
                         if DailyVerification.key(a, b, job[3]) in missing for station in (a, b)}
        state = SessionVault().load()
        if not state:
            raise WizzSessionExpired("No saved Wizz session; authentication renewal is required.")
        coordinator = CapturedRequestWizzClient(state, cache_ttl=int(os.environ.get("AYCF_LIVE_CACHE_SECONDS", "300")), min_delay=0.2)
        if not _apply_wizz_runtime(coordinator):
            coordinator.bootstrap()
        station_report = prepare_required_stations(coordinator, sorted(station_names))

        print(f"[AYCF] Scan catalog: current AYCF PDF only | {len(all_route_pairs)} routes.", flush=True)
        print(f"[AYCF] PDF {generated.isoformat()} | scope {scope_id} | priority {len(primary_routes)} routes + hubs {len(hub_routes)} routes | {plan['checks']} checks | workers {workers} | global start interval {start_interval:.2f}s | stations {station_report['resolved']}/{station_report['required']} resolved", flush=True)
        print(f"[AYCF] Scope: {scope_summary(scope)}", flush=True)
        print(f"[AYCF] Extra connection coverage: {plan['connection_coverage']}", flush=True)
        print("[AYCF] Daily verification: successful airport/date checks, including empty results, are reused for the UTC day.", flush=True)
        if station_report["unresolved"]:
            raise RuntimeError("Station preflight failed before live scanning. Unresolved scoped stations: " + ", ".join(station_report["unresolved"]))
        directory = scope.get('_route_directory', {})
        if directory:
            print(f"[AYCF] Airport route directory active: {len(directory['routes'])} departure airports; captured {directory['captured_at']}. Requests use listed directional pairs where the origin is covered.", flush=True)
            print("[AYCF] PDF city departures use directory-covered airports when available. Unlisted city members are not inferred; explicitly named airports retain fallback checks. This narrows scan coverage, not seat availability.", flush=True)
        else:
            print("[AYCF] No airport directory available. Using PDF and selected airports until automatic refresh succeeds.", flush=True)
        print("[AYCF] Station preflight OK for selected scope.", flush=True)
        coordinator.daily_verification = daily_cache
        # A verified probe needs no station resolution or live request.
        # Leave a way to resume when the only missing airport is unavailable.
        probe = next((job for job in all_jobs if job[1:4] in verified
                      and daily_cache.get(*job[6][0], job[3]) is not None), None)
        probes = [probe, *jobs] if probe else jobs
        deferred = {}
        preflight = verify_scan_requests(coordinator, probes, deferred=deferred)
        if not preflight.get("ok"):
            return preflight
        print(f"[AYCF] Captured-request preflight OK ({preflight.get('response')}).", flush=True)
        if before_scan is not None:
            before_scan()
            daily_cache = DailyVerification(db)
            daily_cache.preload(all_jobs)
            observation = getattr(coordinator, 'verified_probe', None)
            if observation:
                daily_cache.save(*observation)
        daily_cache.deferred.update(deferred)
        jobs = daily_cache.restore_groups(run_id, jobs, verified)
        resolved_station_ids = dict(coordinator.station_ids)

    def client_factory():
        client = CapturedRequestWizzClient(state, cache_ttl=int(os.environ.get("AYCF_LIVE_CACHE_SECONDS", "300")), min_delay=0.2)
        # Preflight may have rotated the endpoint. Do not reload stale disk metadata.
        client.daily_verification = daily_cache
        client.defer_scan_500 = True
        client.dynamic_url = coordinator.dynamic_url
        client.captured_request_method = coordinator.captured_request_method
        client.captured_template_type = coordinator.captured_template_type
        client.captured_request_template = coordinator.captured_request_template
        client.http.cookies.update(coordinator.http.cookies)
        client.station_ids.update(resolved_station_ids)
        return client

    fetcher = ParallelFetcher(client_factory, workers=workers, start_interval=start_interval, daily_cache=daily_cache)
    total_checks = len(all_jobs)
    progress_every = max(1, int(os.environ.get("AYCF_PROGRESS_EVERY", "10")))
    cached_flights = sum(verified.values())
    stats = {"route_day_checks": 0, "flights_found": cached_flights, "resumed_flights": cached_flights,
             "resumed": len(verified), "processed": len(verified),
             "live_requests": getattr(coordinator, "live_requests", 0),
             "no_availability": getattr(coordinator, "no_availability_responses", 0),
             "wallet_redirects": getattr(coordinator, "wallet_redirects", 0),
             "html_retries": getattr(coordinator, "html_retries", 0),
             "airport_verified": 0, "airport_unknown": 0}
    refresh_policy = 'daily'

    def progress(pacing=None):
        nonlocal last_update
        last_update = time.monotonic()
        pacing = pacing or fetcher.limiter.status()
        budget = pacing['request_budget']
        remaining = len(outstanding)
        completed = planned - remaining
        elapsed = max(0, time.monotonic() - started)
        observed = elapsed / completed if completed else 0
        interval = max(pacing['effective_request_interval'], 60 / budget['limit_per_minute'], observed)
        eta = int(round(remaining * interval))
        value = {'completed_groups': stats['route_day_checks'] + stats['resumed'],
                 'total_groups': total_checks, 'resumed_groups': stats['resumed'],
                 'airport_verified': stats['airport_verified'], 'airport_unknown': stats['airport_unknown'],
                 'planned_airport_requests': planned, 'reused_airport_checks': reused,
                 'remaining_airport_requests': remaining, 'eta_seconds': eta,
                 'request_budget': budget,
                 'live_requests': stats['live_requests'], 'flights_found': stats['flights_found'],
                 'effective_request_interval': pacing['effective_request_interval']}
        write_status('running', f"{value['completed_groups']}/{total_checks} groups complete; about {eta // 60} minutes remaining.",
                     progress=value, pdf_run_id=run_id, scope_id=scope_id, refresh_policy=refresh_policy)
        return value

    def on_result(result):
        unknown = result.get("unknown", [])
        group = result["origin"], result["destination"], result["day"]
        for a, b in result.get('checked_pairs', []):
            outstanding.discard(daily_cache.key(a, b, result['day']))
        if unknown:
            for a, b in pending[group][6]:
                key = daily_cache.key(a, b, result['day'])
                if key in daily_cache.deferred:
                    outstanding.discard(key)
        stats['airport_verified'] += len(result.get('checked_pairs', []))
        stats['airport_unknown'] += len(unknown)
        db.replace_route_check(run_id, result["origin"], result["destination"], result["day"],
                               result["flights"], complete=not unknown, checked_pairs=result.get("checked_pairs"),
                               flight_timestamp=daily_cache.flight_timestamp)
        if unknown:
            unknown_checks.append(result)
            print(f"[AYCF] {len(unknown)} airport checks pending for {result['origin']} -> {result['destination']} on {result['day']}: " + "; ".join(unknown), flush=True)
        else:
            stats["route_day_checks"] += 1
            pending.pop(group, None)
        stats["flights_found"] += len(result["flights"])
        stats["processed"] += 1
        stats["live_requests"] += result["live_requests"]
        stats["no_availability"] += result["no_availability"]
        stats["wallet_redirects"] += result["wallet_redirects"]
        stats["html_retries"] += result["html_retries"]
        if (stats["processed"] - stats["resumed"] == 1 or stats["processed"] % progress_every == 0
                or stats["processed"] == total_checks):
            elapsed = max(1.0, time.monotonic() - started)
            rate = (stats["processed"] - stats["resumed"]) / elapsed
            route_label = f"{'/'.join(result['origin_variants'])} -> {'/'.join(result['destination_variants'])}"
            pacing = fetcher.limiter.status()
            budget = pacing['request_budget']
            print(f"[AYCF] {stats['processed']}/{total_checks} | {result['tier']} | {route_label} {result['day']} | complete groups {stats['route_day_checks']} | partial groups {len(unknown_checks)} | airport checks verified {stats['airport_verified']} / unknown {stats['airport_unknown']} | resumed {stats['resumed']} | flights {stats['flights_found']} (cached {stats['resumed_flights']}) | requests {stats['live_requests']} | no-availability {stats['no_availability']} | rate limits {pacing['rate_limit_responses']} | spacing {pacing['effective_request_interval']:.2f}s | managed attempts/min {budget['requests_60s']}/{budget['limit_per_minute']} | {rate:.2f} groups/s", flush=True)
            progress(pacing)
        elif time.monotonic() - last_update >= 15:
            progress()

    unknown_checks = []

    def on_unknown(job, exc):
        unknown_checks.append(job)
        print(f"[AYCF] Pending: {exc}", flush=True)

    pending = {job[1:4]: job for job in jobs}
    retry_gaps = _small_gaps(jobs, total_checks, daily_cache) if prior_partial else set()
    outstanding = daily_cache.missing_keys(jobs)
    outstanding.difference_update(daily_cache.deferred)
    planned = len(outstanding)
    started = last_update = time.monotonic()
    scan_id = db.start_scan(run_id, refreshing=True,
                           pending_checks=[(job[1], job[2], job[3]) for job in jobs])
    progress()
    try:
        if jobs:
            print(f"[AYCF] Starting {len(jobs)} pending checks across {workers} workers: nearest date, selected destinations, regional priority, then base/hub routes.", flush=True)
            try:
                from termux.feeder_refresh import prefetch_fares
                with prefetch_fares(db, run_id):
                    fetcher.run(jobs, on_result, on_unknown=on_unknown)
            except ServicePause as exc:
                if exc.response.status_code != 500:
                    raise
                # The breaker stopped and drained the pool. A single route
                # left after other work can enter the normal small-gap retry
                # policy, even if the previous pass ended in a service pause.
                if not retry_gaps:
                    tail = _small_gaps(pending.values(), total_checks, daily_cache)
                    pairs = {tuple(sorted((a, b))) for a, b, _ in tail}
                    if len(pairs) != 1 or not pairs <= daily_cache.retry_pairs:
                        raise
                from wizz_rate_limit import check_cooldown
                check_cooldown()
                print(f"[AYCF] Stopped retrying previously unverified routes. {exc}", flush=True)
        if stats["processed"] == total_checks and total_checks and stats["resumed"] == total_checks:
            print(f"[AYCF] {total_checks}/{total_checks} | all checks resumed from SQLite | flights {stats['flights_found']} cached.", flush=True)
        if pending:
            # Include queued jobs the breaker didn't dispatch. Never mark an
            # unverified group complete, even when it has a saved flight.
            gaps = _small_gaps(pending.values(), total_checks, daily_cache)
            routes = sorted({f'{a} → {b}' for a, b, _ in gaps})
            stalled = bool(gaps and gaps == retry_gaps)
            saved = db.stats(run_id)["cached_flights"]
            stats["flights_found"] = saved
            value = progress()
            message = (f"{value['completed_groups']} of {total_checks} route/date checks verified. "
                       f"{len(pending)} still unknown. Saved flights remain searchable.")
            if routes:
                message += " Pending routes include " + ", ".join(routes[:4]) + "."
            db.finish_scan(scan_id, "partial", stats["route_day_checks"], stats["live_requests"], stats["flights_found"], message)
            return {"ok": False, "state": "partial", "scan_run_id": scan_id,
                    **fetcher.limiter.status(), "reason": message, "unknown_checks": len(pending),
                    "pending_airports": sorted(gaps), "stalled_routes": stalled,
                    "publication_day": departure_start.date().isoformat(), "progress": value,
                    "route_day_checks": stats["route_day_checks"], "resumed_checks": stats["resumed"],
                    "airport_verified": stats["airport_verified"], "airport_unknown": stats["airport_unknown"],
                    "flights_found": saved, "scan_performed": True, "pdf_run_id": run_id}
        db.mark_pdf_scanned(run_id)
        db.finish_scan(scan_id, "completed", stats["route_day_checks"], stats["live_requests"], stats["flights_found"])
        return {"ok": True, "skipped": False, "pdf_run_id": run_id, "scope_id": scope_id, "scope": scope, "generated_at": generated.isoformat(), "priority_routes": len(primary_routes), "hub_routes": len(hub_routes), "routes": len(route_pairs), "pdf_routes": len(all_route_pairs), "total_route_day_checks": total_checks, "route_day_checks": stats["route_day_checks"], "resumed_checks": stats["resumed"], "resumed_flights": stats["resumed_flights"], "live_requests": stats["live_requests"], "flights_found": stats["flights_found"], "workers": workers, "global_request_interval": start_interval, **fetcher.limiter.status(), "manual_refresh_ttl_seconds": manual_refresh_ttl if force else None, "adaptive_refresh": refresh_policy == "adaptive", "refresh_policy": refresh_policy, "progress": progress(), "no_availability_responses": stats["no_availability"], "wallet_redirects": stats["wallet_redirects"], "html_retries": stats["html_retries"]}
    except Exception as exc:
        progress()
        print(f"[AYCF] Request pacing: {fetcher.limiter.status()}", flush=True)
        db.finish_scan(scan_id, "failed", stats["route_day_checks"], stats["live_requests"], stats["flights_found"], str(exc))
        print(f"[AYCF] Scan paused with {stats['route_day_checks'] + stats['resumed']}/{total_checks} groups verified. "
              f"{stats['flights_found']} known flights remain saved.", flush=True)
        raise
