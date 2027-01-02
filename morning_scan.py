"""Scheduled AYCF cache warmer using a persisted user-selected route scope."""

import json
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests

from cache_db import ScanCacheDB
from daily_verification import DailyVerification, verified_group_counts
from parallel_fetch import fetch_group, PRESERVABLE_FAILURES
from direct_pdf import refresh_direct_snapshot
from recommendation_preferences import scan_scope_with_preferences
from scan_scope import airport_variants, load_scope, scan_plan, scope_fingerprint, scan_run_id, scope_summary, scan_jobs
from scanner import Flight, WizzAYCFClient, WizzIntegrationChanged, WizzAvailabilityUnknown, WizzEndpointUnavailable, WizzSessionExpired, _parse_dt
from session_vault import SessionVault
from station_resolver import prepare_required_stations
from wizz_rate_limit import WizzRateLimited, check_cooldown
from scan_observability import log
from scan_service_errors import ServiceFailureTracker, ServicePause, is_service_error, pending_route_error, NetworkPause


def _cache_dir() -> str:
    return os.environ.get("AYCF_CACHE_DIR", os.path.join(os.path.dirname(__file__), "cache"))


def _runtime_path() -> Path:
    config_dir = Path(os.environ.get("AYCF_CONFIG_DIR", str(Path.home() / ".config/aycf")))
    return config_dir / "wizz_runtime.json"


def _load_wizz_runtime() -> dict:
    try:
        data = json.loads(_runtime_path().read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return {}
    return data if isinstance(data, dict) else {}


def _apply_wizz_runtime(client: WizzAYCFClient) -> bool:
    from termux.wizz_runtime import apply_runtime
    return apply_runtime(client, _load_wizz_runtime())


def _replace_route_fields(value, origin_id: str, destination_id: str, day_text: str):
    origin_keys = {"origin", "originid", "origincode", "originstation", "departurestation", "departurestationid", "from", "fromstation", "fromstationid"}
    destination_keys = {"destination", "destinationid", "destinationcode", "destinationstation", "destinationstationid", "arrivalstation", "arrivalstationid", "to", "tostation", "tostationid"}
    date_keys = {"departure", "departuredate", "departureday", "date", "flightdate", "outbounddate", "searchdate", "traveldate"}
    if isinstance(value, dict):
        out = {}
        for key, child in value.items():
            normalized = re.sub(r"[^a-z0-9]", "", str(key).casefold())
            if normalized in origin_keys:
                out[key] = origin_id
            elif normalized in destination_keys:
                out[key] = destination_id
            elif normalized in date_keys:
                out[key] = day_text
            else:
                out[key] = _replace_route_fields(child, origin_id, destination_id, day_text)
        return out
    if isinstance(value, list):
        return [_replace_route_fields(item, origin_id, destination_id, day_text) for item in value]
    return value


def _safe_wizz_error(response: requests.Response) -> str:
    text = ""
    try:
        payload = response.json()
        if isinstance(payload, dict):
            for key in ("message", "error", "detail", "title", "errors"):
                if key in payload:
                    value = payload.get(key)
                    text = json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else str(value)
                    break
    except Exception:
        pass
    if not text:
        text = str(response.text or "")
    text = re.sub(r"(?i)(authorization|cookie|token|secret|session)[\s\"':=]+[^,;\s\"]+", r"\1=<redacted>", text)
    return re.sub(r"\s+", " ", text).strip()[:320] or "no response body"


def _is_no_availability_400(response: requests.Response) -> bool:
    return response.status_code == 400 and _safe_wizz_error(response).strip().casefold().strip('"') == "error.availability"


def _is_auth_location(location: str) -> bool:
    low = str(location or "").casefold()
    return "openid-connect/auth" in low or "keycloak" in low or "/login" in low


def _is_wallet_location(location: str) -> bool:
    parsed = urlparse(urljoin("https://multipass.wizzair.com/", str(location or "")))
    return parsed.hostname == "multipass.wizzair.com" and parsed.path.rstrip("/").endswith("/subscriptions/spa/private-page/wallets")


def _looks_like_login_html(response: requests.Response) -> bool:
    if _is_auth_location(str(response.url or "")):
        return True
    body = str(response.text or "")[:8000].casefold()
    return any(marker in body for marker in ("openid-connect/auth", "keycloak", 'name="password"', "name='password'", "sign in to your account", "log in to your account"))


def _validated_flight_rows(data):
    """Only a recognised flight collection can establish an empty result."""
    if isinstance(data, list):
        if not all(isinstance(row, dict) for row in data):
            raise WizzIntegrationChanged("AYCF returned invalid flight entries; availability remains unknown.")
        return data
    if isinstance(data, dict):
        for key in ("flightsOutbound", "outboundFlights", "flights", "items", "results"):
            if key in data:
                return _validated_flight_rows(data[key])
        for key in ("data", "result"):
            if key in data:
                return _validated_flight_rows(data[key])
    raise WizzIntegrationChanged("AYCF returned an unrecognised availability response; no empty check was saved.")


class CapturedRequestWizzClient(WizzAYCFClient):
    captured_request_method = "POST"
    captured_template_type = ""
    captured_request_template = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.no_availability_responses = 0
        self.wallet_redirects = 0
        self.html_retries = 0
        self._wallet_verified = False

    def _request_kwargs(self, payload):
        headers = {"X-Requested-With": "XMLHttpRequest"}
        kwargs = {"headers": headers, "allow_redirects": False}
        if str(self.captured_template_type or "").lower() == "form":
            headers["Content-Type"] = "application/x-www-form-urlencoded"
            kwargs["data"] = payload
        else:
            headers["Content-Type"] = "application/json"
            kwargs["json"] = payload
        return kwargs

    def _send_and_decode(self, payload, context: str, allow_no_availability: bool = True):
        method = str(self.captured_request_method or "POST").upper()
        retries = max(0, min(3, int(os.environ.get("AYCF_HTML_RETRIES", "2"))))
        for attempt in range(retries + 2):
            try:
                response = self._request(method, self.dynamic_url, **self._request_kwargs(payload))
            except requests.HTTPError as exc:
                response = exc.response
                if response is not None and allow_no_availability and _is_no_availability_400(response):
                    self.no_availability_responses += 1
                    return None
                if is_service_error(exc):
                    raise
                if response is not None and response.status_code == 400:
                    raise WizzIntegrationChanged(f"Wizz rejected {context} with HTTP 400: {_safe_wizz_error(response)}") from exc
                raise
            if 300 <= response.status_code < 400:
                location = str(response.headers.get("Location") or "")
                if _is_auth_location(location):
                    raise WizzSessionExpired("Wizz redirected AYCF polling to authentication. Reconnect Wizz; completed route checks remain cached.")
                if allow_no_availability and _is_wallet_location(location):
                    self.wallet_redirects += 1
                    if not self._wallet_verified:
                        # Warm the worker session and rediscover a rotated endpoint.
                        # A successful bootstrap must find the authenticated search URL.
                        try:
                            self.bootstrap()
                        except WizzEndpointUnavailable as exc:
                            raise WizzAvailabilityUnknown(f"{context}: wallet endpoint discovery was inconclusive; route remains pending.") from exc
                        self._wallet_verified = True
                        continue
                    raise WizzAvailabilityUnknown(f"Wallet redirect for {context}; availability remains unknown and will be retried on a later scan.")
                raise WizzIntegrationChanged(f"Wizz redirected {context} with HTTP {response.status_code} to an unexpected location: {location or '<missing>'}")
            try:
                return response.json()
            except ValueError as exc:
                content_type = response.headers.get("Content-Type", "unknown")
                if _looks_like_login_html(response):
                    raise WizzSessionExpired("Wizz returned its login/auth page during AYCF polling. Reconnect Wizz; completed checks remain cached.") from exc
                if attempt < retries:
                    self.html_retries += 1
                    time.sleep(min(8.0, 2.0 ** (attempt + 1)))
                    continue
                raise WizzIntegrationChanged(f"Wizz returned persistent non-JSON for {context} after {attempt + 1} attempts (HTTP {response.status_code}, {content_type}, final URL {response.url or self.dynamic_url}). Completed checks remain cached.") from exc
        raise AssertionError("unreachable")

    def preflight(self, origin=None, destination=None, day=None) -> dict:
        self.verified_probe = None
        daily = getattr(self, 'daily_verification', None)
        scoped = origin is not None and destination is not None and day is not None
        if daily is not None and scoped and daily.get(origin, destination, day) is not None:
            return {"ok": True, "response": "verified today", "availability_verified": True}
        template = self.captured_request_template
        if not self.dynamic_url or not isinstance(template, dict):
            return {"ok": False, "reason": "no captured request template"}
        if day is None and isinstance(template, dict) and "departure" in template:
            # Auth repair must not replay a captured date that has since expired.
            template = dict(template, departure=date.today().isoformat())
        if origin is not None and destination is not None and day is not None:
            template = _replace_route_fields(template, self.resolve_station(origin), self.resolve_station(destination), day.isoformat())
        try:
            data = self._send_and_decode(template, "captured AYCF preflight", allow_no_availability=True)
        except WizzAvailabilityUnknown as exc:
            if not self._wallet_verified:
                return {"ok": False, "reason": str(exc)}
            # Route availability is not an authentication test. Bootstrap has
            # verified the wallet; keep this route pending and allow other jobs.
            return {"ok": True, "response": "authenticated-wallet; probe availability unknown", "availability_verified": False}
        flights = self._parse_flights(data, origin or "probe", destination or "probe", day or date.today()) if data is not None else []
        if scoped:
            if daily is not None:
                daily.save(origin, destination, day, flights)
            else:
                # A full refresh must validate the session before clearing
                # earlier work. Hold this observation until the reset commits.
                self.verified_probe = (origin, destination, day, flights, datetime.now(timezone.utc).isoformat())
        return {"ok": True, "response": "no-availability" if data is None else "json", "availability_verified": True}

    def check(self, origin, destination, day):
        key = f"{origin.casefold()}|{destination.casefold()}|{day.isoformat()}"
        # A scan already checked its dated observations under a per-pair
        # lock. An undated process cache could undo a reset or cross midnight.
        use_ttl = getattr(self, 'daily_verification', None) is None
        if use_ttl:
            cached = self.cache.get(key)
            if cached is not None:
                return cached
        if not self.dynamic_url:
            self.bootstrap()
        origin_id = self.resolve_station(origin)
        destination_id = self.resolve_station(destination)
        template = self.captured_request_template
        if isinstance(template, dict):
            payload = _replace_route_fields(template, origin_id, destination_id, day.isoformat())
        else:
            payload = {"flightType": "OW", "origin": origin_id, "destination": destination_id, "departure": day.isoformat(), "arrival": "", "intervalSubtype": None}
            self.captured_template_type = "json"
        context = f"AYCF search {origin} ({origin_id}) -> {destination} ({destination_id}) on {day.isoformat()}"
        data = self._send_and_decode(payload, context, allow_no_availability=True)
        flights = [] if data is None else self._parse_flights(data, origin, destination, day)
        if use_ttl:
            self.cache.set(key, flights, self.cache_ttl)
        return flights

    def _parse_flights(self, data, origin, destination, day):
        flights = []
        for row in _validated_flight_rows(data):
            dep_raw = row.get("departureDateTime") or row.get("departure") or row.get("departureDate") or row.get("departureTime")
            arr_raw = row.get("arrivalDateTime") or row.get("arrival") or row.get("arrivalDate") or row.get("arrivalTime")
            code = str(row.get("flightCode") or row.get("flightNumber") or row.get("flight") or "").strip()
            if not dep_raw or not arr_raw or not code:
                raise WizzIntegrationChanged(f"Incomplete flight details for {origin} -> {destination} on {day}; check not saved as empty.")
            try:
                dep = _parse_dt(day.isoformat(), dep_raw)
                arr = _parse_dt(day.isoformat(), arr_raw)
            except (ValueError, TypeError, OverflowError) as exc:
                raise WizzIntegrationChanged(f"Invalid flight times for {origin} -> {destination} on {day}; availability remains unknown.") from exc
            if arr < dep:
                arr += timedelta(days=1)
            flights.append(Flight(origin=origin, destination=destination, flight_code=code, departure=dep, arrival=arr, departure_text=str(dep_raw), arrival_text=str(arr_raw), duration=str(row.get("duration") or "")))
        flights.sort(key=lambda f: f.departure)
        return flights


def verify_scan_requests(client, jobs, limit=3, *, deferred=None):
    """Require one usable response before launching the full scan workload."""
    client.defer_scan_500 = True
    seen = set()
    server_500s = 0
    service_error = None
    for job in jobs:
        for origin, destination in job[6]:
            key = DailyVerification.key(origin, destination, job[3])
            if key[:2] in seen:
                continue
            seen.add(key[:2])
            try:
                result = client.preflight(origin, destination, job[3])
            except requests.RequestException as exc:
                service_error = pending_route_error(exc, origin, destination, job[3])
                if service_error is None:
                    raise
                if service_error.response is not None and service_error.response.status_code == 500:
                    server_500s += 1
                log(f'[AYCF] Preflight probe failed: {service_error} Trying another scoped route if available.', flush=True)
                if deferred is not None:
                    deferred[key] = str(service_error)
                result = {'ok': False}
            if deferred is not None and result.get('availability_verified') is False:
                deferred[key] = f'Availability still pending for {origin} -> {destination} on {job[3]}.'
            if result.get("ok") and result.get("availability_verified", True):
                return result
            if len(seen) >= limit:
                break
        if len(seen) >= limit:
            break
    if service_error is not None:
        if service_error.response is None:
            raise NetworkPause(f'No verified response from {len(seen)} scoped preflight probes. {service_error}')
        raise ServicePause(
            f'No verified response from {len(seen)} scoped preflight probes; '
            f'server errors prevented validation. {service_error}', response=service_error.response,
            consecutive_500=server_500s == len(seen) == 3)
    return {"ok": False, "state": "request_repair_required", "scan_performed": False,
            "reason": f"No verified availability response from {len(seen)} scoped route probes. Full scan was not started. Capture a successful Wizz search using bash termux/connect-wizz-chrome.sh."}


def _mirror_for_web(cache_root: str, df, generated) -> None:
    web_data = Path(cache_root) / "data"
    web_data.mkdir(parents=True, exist_ok=True)
    target = web_data / f"official-{generated.isoformat().replace(':', '_')}.csv"
    if not target.exists():
        df.to_csv(target, index=False)
    (Path(cache_root) / "last_update.txt").write_text(str(int(time.time())), encoding="utf-8")


def _scan_days(start, end, *, today=None):
    # A PDF can still describe yesterday after midnight. Do not spend the
    # shared request budget on expired departure dates when resuming it.
    today = today if today is not None else datetime.now(timezone.utc).date()
    day = max(start.date(), today)
    from scan_scope import live_search_end
    last_day = live_search_end(start.date(), end.date(), today)
    while day <= last_day:
        yield day
        day += timedelta(days=1)


def run(force: bool = False) -> dict:
    check_cooldown()
    db = ScanCacheDB()
    with db.scan_lock() as acquired:
        if not acquired:
            return {"ok": True, "skipped": True, "state": "already_running", "scan_performed": False,
                    "reason": "A scan is already running"}
        return _run_locked(db, force)


def _run_locked(db, force: bool = False) -> dict:
    cache_root = _cache_dir()
    _, df, generated, departure_start, departure_end = refresh_direct_snapshot(cache_root, os.environ.get("AYCF_PDF_URL", "https://multipass.wizzair.com/aycf-availability.pdf"))
    _mirror_for_web(cache_root, df, generated)

    all_route_pairs = sorted(set(zip(df["departure_from"], df["departure_to"])))
    days = list(_scan_days(departure_start, departure_end))
    if not days:
        return {'ok': False, 'state': 'stale_pdf', 'scan_performed': False,
                'reason': 'The AYCF PDF departure window has expired; waiting for a current PDF.'}
    from route_directory import refresh_if_due
    refresh_if_due()
    scope = scan_scope_with_preferences(load_scope())
    plan = scan_plan(all_route_pairs, scope, days=len(days))
    primary_pairs = plan["primary_routes"]
    hub_pairs = plan["hub_routes"]
    route_pairs = plan["routes"]
    if not route_pairs:
        raise RuntimeError("Your scan scope matches no routes in the current AYCF PDF. Adjust Morning scan scope in the app.")
    scope_id = scope_fingerprint(scope)
    run_id = scan_run_id(generated, scope, route_pairs)

    from scan_scope import route_requests
    station_names = sorted({station for origin, destination in route_pairs for pair in route_requests(origin, destination, scope) for station in pair})

    scan_end = departure_end.isoformat() if days[-1] == departure_end.date() else days[-1].isoformat()
    db.upsert_pdf_run(run_id, generated.isoformat(), departure_start.isoformat(), scan_end, len(route_pairs), scope_id=scope_id, scope=scope)
    from scan_inventory import preserve_inventory
    preserve_inventory(db, run_id, route_pairs, scope)
    current = db.get_pdf_run(run_id)
    all_jobs = scan_jobs(plan, scope, days)
    verified = verified_group_counts(db, run_id, all_jobs)
    if current and current.get("scanned_at") and len(verified) == len(all_jobs):
        return {"ok": True, "skipped": True, "state": "already_current", "reason": "Current PDF and scan scope already scanned", "pdf_run_id": run_id, "scope_id": scope_id}

    daily_cache = DailyVerification(db)
    daily_cache.preload(all_jobs)
    jobs = daily_cache.restore_groups(run_id, all_jobs, verified)
    jobs = daily_cache.order_retry_jobs(run_id, jobs)
    if not jobs:
        scan_id = db.start_scan(run_id)
        db.mark_pdf_scanned(run_id)
        db.finish_scan(scan_id, "completed", 0, 0, sum(verified.values()))
        return {"ok": True, "skipped": False, "pdf_run_id": run_id, "scope_id": scope_id,
                "scope": scope, "generated_at": generated.isoformat(), "routes": len(route_pairs),
                "priority_routes": len(primary_pairs), "hub_routes": len(hub_pairs), "pdf_routes": len(all_route_pairs),
                "stations": len(station_names), "total_route_day_checks": len(all_jobs), "route_day_checks": 0,
                "resumed_checks": len(verified), "live_requests": 0, "flights_found": sum(verified.values()),
                "no_availability_responses": 0, "wallet_redirects": 0, "html_retries": 0}
    state = SessionVault().load()
    if not state:
        raise RuntimeError("No saved Wizz session. Import a Wizz session before the scheduled scan.")
    client = CapturedRequestWizzClient(state, cache_ttl=int(os.environ.get("AYCF_LIVE_CACHE_SECONDS", "300")), min_delay=float(os.environ.get("AYCF_MIN_REQUEST_DELAY", "1.0")))
    if not _apply_wizz_runtime(client):
        client.bootstrap()

    station_report = prepare_required_stations(client, station_names)
    print(f"[AYCF] PDF {generated.isoformat()} | scope {scope_id} | priority {len(primary_pairs)} routes + hubs {len(hub_pairs)} routes | {len(route_pairs)} total | {departure_start.date()}..{departure_end.date()} | stations {station_report['resolved']}/{station_report['required']} resolved | aliases {station_report['aliases']}", flush=True)
    print(f"[AYCF] Scope: {scope_summary(scope)}", flush=True)
    if station_report["unresolved"]:
        raise RuntimeError("Station preflight failed before live scanning. Unresolved scoped stations: " + ", ".join(station_report["unresolved"]))
    print("[AYCF] Station preflight OK for selected scope.", flush=True)

    client.daily_verification = daily_cache
    preflight = verify_scan_requests(client, jobs, deferred=daily_cache.deferred)
    if not preflight.get("ok"):
        return preflight
    print(f"[AYCF] Captured-request preflight OK ({preflight.get('response')})." if preflight.get("ok") else f"[AYCF] Preflight skipped: {preflight.get('reason')}", flush=True)

    total_checks = len(route_pairs) * len(days)
    progress_every = max(1, int(os.environ.get("AYCF_PROGRESS_EVERY", "10")))
    scan_id = db.start_scan(run_id)
    service_failures = ServiceFailureTracker()
    route_day_checks = unknown_checks = 0
    processed = resumed_checks = len(verified)
    flights_found = sum(verified.values())
    started = time.time()
    try:
        for _, origin, destination, day, origin_variants, destination_variants, requests in jobs:
            processed += 1
            try:
                merged_flights, checked, unknown = fetch_group(client, requests, day,
                                                              service_failures=service_failures, daily_cache=daily_cache)
            except PRESERVABLE_FAILURES as exc:
                partial = getattr(exc, 'partial_group', None)
                if partial and partial[1]:
                    merged_flights, checked, unknown = partial
                    db.replace_route_check(run_id, origin, destination, day, merged_flights,
                                           complete=False, checked_pairs=checked, flight_timestamp=daily_cache.flight_timestamp)
                    flights_found += len(merged_flights)
                raise
            merged_flights.sort(key=lambda f: f.departure)
            db.replace_route_check(run_id, origin, destination, day, merged_flights, complete=not unknown,
                                   checked_pairs=checked, flight_timestamp=daily_cache.flight_timestamp)
            if unknown:
                unknown_checks += 1
                flights_found += len(merged_flights)
                print(f"[AYCF] {len(unknown)} airport checks pending for {origin} -> {destination}", flush=True)
                continue
            route_day_checks += 1
            flights_found += len(merged_flights)

            if processed == 1 or processed % progress_every == 0 or processed == total_checks:
                elapsed = max(1.0, time.time() - started)
                rate = route_day_checks / elapsed if route_day_checks else 0.0
                variant_text = f"{'/'.join(origin_variants)}->{'/' .join(destination_variants)}"
                print(f"[AYCF] {processed}/{total_checks} | {variant_text} {day} | live {route_day_checks} | resumed {resumed_checks} | flights {flights_found} | no-availability {client.no_availability_responses} | wallet-redirects {client.wallet_redirects} | {rate:.2f} checks/s", flush=True)

        if unknown_checks:
            message = f"{unknown_checks} route/date checks remain unverified; completed checks are preserved. Run another scan to retry."
            db.finish_scan(scan_id, "partial", route_day_checks, client.live_requests, flights_found, message)
            return {"ok": False, "state": "partial", "reason": message, "unknown_checks": unknown_checks, "route_day_checks": route_day_checks}
        db.mark_pdf_scanned(run_id)
        db.finish_scan(scan_id, "completed", route_day_checks, client.live_requests, flights_found)
        return {"ok": True, "skipped": False, "pdf_run_id": run_id, "scope_id": scope_id, "scope": scope, "generated_at": generated.isoformat(), "routes": len(route_pairs), "priority_routes": len(primary_pairs), "hub_routes": len(hub_pairs), "pdf_routes": len(all_route_pairs), "stations": station_report["required"], "total_route_day_checks": total_checks, "route_day_checks": route_day_checks, "resumed_checks": resumed_checks, "live_requests": client.live_requests, "flights_found": flights_found, "no_availability_responses": client.no_availability_responses, "wallet_redirects": client.wallet_redirects, "html_retries": client.html_retries}
    except Exception as exc:
        db.finish_scan(scan_id, "failed", route_day_checks, client.live_requests, flights_found, str(exc))
        print(f"[AYCF] Scan stopped after {processed}/{total_checks}; {route_day_checks} new checks and {resumed_checks} resumed checks are preserved in SQLite.", flush=True)
        raise


if __name__ == "__main__":
    print(json.dumps(run(force=os.environ.get("AYCF_FORCE_MORNING_SCAN", "false").lower() == "true"), indent=2))
