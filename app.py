import hmac
import ipaddress
import os
import secrets
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

from flask import Flask, flash, jsonify, redirect, render_template, request, session, url_for

from cache_db import ScanCacheDB
from data_updater import update_data_if_needed
from direct_pdf import refresh_direct_snapshot
from itinerary_search import cached_scan_itineraries
from search_cache import SearchCache, scan_readiness
from search_support import (DEFAULT_MAX_STOPS, DEFAULT_MIN_TRANSFER, DEFAULT_MAX_LAYOVER,
                            DEFAULT_MAX_JOURNEY, env_int as _env_int, form_int as _form_int,
                            city_lookup, scanned_departures, discovery_origins,
                            approved_connections, decorate_itineraries, append_unique)
from recommendation_preferences import scan_scope_with_preferences
from scan_scope import load_scope, normalize_name, origin_options, save_scope, scan_plan, scope_fingerprint, scope_summary, scan_window, scan_run_id
from scanner import CurrentRouteGraph, WizzAYCFClient, _STATION_ALIASES
from session_vault import SessionVault
from wizz_rate_limit import WizzRateLimited

ROOT = Path(__file__).resolve().parent


def _cache_dir() -> str:
    return os.environ.get("AYCF_CACHE_DIR", os.path.join(os.path.dirname(__file__), "cache"))


def _vault_or_none():
    try:
        return SessionVault()
    except Exception:
        return None



def _is_loopback_host(value: str) -> bool:
    host = str(value or "").strip().strip("[]")
    try:
        return host.casefold() == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _trusted_local_request() -> bool:
    """Trust only a direct loopback request to a loopback-bound AYCF service."""
    if os.environ.get("AYCF_REQUIRE_LOCAL_PASSWORD", "false").lower() == "true":
        return False
    return _is_loopback_host(os.environ.get("AYCF_BIND_HOST", "127.0.0.1")) and _is_loopback_host(request.remote_addr or "")


def _admin_ok(req) -> bool:
    expected = os.environ.get("AYCF_ADMIN_TOKEN", "")
    supplied = req.headers.get("X-AYCF-Admin-Token", "")
    return bool(expected and supplied and hmac.compare_digest(expected, supplied))


def _safe_next(value: str | None) -> str | None:
    if not value:
        return None
    parsed = urlsplit(value)
    if parsed.scheme or parsed.netloc or not parsed.path.startswith("/") or parsed.path.startswith("//"):
        return None
    return value


def _env_float(name: str, default: float, minimum: float, maximum: float) -> float:
    try:
        value = float(os.environ.get(name, str(default)))
    except ValueError:
        value = default
    return max(minimum, min(maximum, value))


def _home_progress(status, pdf_run_id, *, scope_id=None, requested_at=None):
    """Only expose recent, relevant counters. Never send worker logs or credentials."""
    def count(value):
        return value if type(value) is int and 0 <= value < 10**10 else 0

    now = time.time()
    updated = count(status.get("updated_at"))
    state = status.get("state")
    running = state in ("running", "renewing_auth")
    cooldown = status.get("cooldown_until")
    blocked = (state == "rate_limited" and type(cooldown) in (float, int)
               and now < cooldown < 10**10)
    if blocked:
        retry = datetime.fromtimestamp(cooldown, timezone.utc).strftime("%d %b, %H:%M UTC")
        return dict(label="Paused", badge="Scan paused", active=False, blocked=True,
                    message=f"Rate limit reached. Next check no earlier than {retry}.")
    if not 0 <= now - updated <= (900 if running else 86400):
        return None
    if not status.get("pdf_run_id") and running:
        return dict(label="Preparing", badge="Preparing scan", active=True,
                    message="Checking Wizz access and preparing routes.", updated=updated)
    changed = bool(status.get("pdf_run_id") and status["pdf_run_id"] != pdf_run_id)
    if changed:
        # A manual scan can download a new daily PDF after the form opened.
        # Follow that launch across publications, never across scan settings.
        started = count(status.get("started_at"))
        if not (scope_id and status.get("scope_id") == scope_id and count(requested_at)
                and requested_at <= started <= requested_at + 120):
            return None
    elif not pdf_run_id or not status.get("pdf_run_id"):
        return None
    progress = status.get("progress")
    progress = progress if isinstance(progress, dict) else {}
    total = count(progress.get("total_groups"))
    done = min(total, count(progress.get("completed_groups")))
    reused = count(progress.get("reused_airport_checks"))
    if running:
        label = "Scanning"
        message = "Checking flights in the background."
        if state == "renewing_auth":
            message = "Checking Wizz access before continuing."
        elif total and done == total:
            message = "Route checks finished. Updating saved results."
        elif count(progress.get("eta_seconds")):
            hours, minutes = divmod((progress["eta_seconds"] + 59) // 60, 60)
            eta = (f"{hours} h " if hours else "") + (f"{minutes} min" if minutes else "")
            message = f"About {eta.strip()} left."
        if reused:
            message += f" Reused {reused:,} airport {'check' if reused == 1 else 'checks'}."
    elif state == "complete":
        label, message = "Complete", "Scan complete. You can search saved flights."
    elif state == "partial":
        label, message = "Incomplete", "Some checks are still pending. You can search saved flights."
    elif state == "service_unavailable":
        from termux.health_ui import service_retry_summary
        retry = service_retry_summary(status, {})
        label = "Paused"
        message = f"{retry['reason']} {retry['schedule']}"
        if done:
            message += " You can search saved flights."
    else:
        label, message = "Paused", "Scan paused. See system status for details."
    if changed:
        message += " Wizz updated the route list. Reload to see the new airports."
    budget = progress.get("request_budget")
    pace = ""
    if running and isinstance(budget, dict) and count(budget.get("limit_per_minute")):
        pace = f"App limit · {count(budget.get('requests_60s'))}/{budget['limit_per_minute']} requests in 60s"
    badge = f"Scanning {100 * done // total}%" if running and total else (
        "Scanning" if running else "Scan " + label.lower())
    return dict(label=label, badge=badge, message=message, active=running, updated=updated,
                complete=state == "complete", routes_changed=changed,
                total=total, done=done, pace=pace,
                summary=f"{done:,} of {total:,} verified · {total - done:,} pending")


def create_app(*, local_catalogue=False):
    app = Flask(__name__)
    from navigation import navigation_context
    app.context_processor(navigation_context)
    bind_host = os.environ.get("AYCF_BIND_HOST", "127.0.0.1")
    if not _is_loopback_host(bind_host) and not os.environ.get("AYCF_APP_PASSWORD", ""):
        raise RuntimeError("AYCF_APP_PASSWORD is required when AYCF_BIND_HOST is not loopback.")
    configured_secret = os.environ.get("FLASK_SECRET_KEY", "")
    if not configured_secret and os.environ.get("RAILWAY_ENVIRONMENT"):
        raise RuntimeError("FLASK_SECRET_KEY must be configured in Railway.")
    app.secret_key = configured_secret or "local-dev-only-change-me"
    app.config["SESSION_COOKIE_HTTPONLY"] = True
    app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
    app.config["SESSION_COOKIE_SECURE"] = os.environ.get("SESSION_COOKIE_SECURE", "false").lower() == "true"
    app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(hours=12)

    def csrf_token() -> str:
        token = session.get("csrf_token")
        if not token:
            token = secrets.token_urlsafe(32)
            session["csrf_token"] = token
        return token

    app.jinja_env.globals["csrf_token"] = csrf_token

    def csrf_ok() -> bool:
        expected = session.get("csrf_token", "")
        supplied = request.form.get("csrf_token", "") or request.headers.get("X-CSRF-Token", "")
        return bool(expected and supplied and hmac.compare_digest(expected, supplied))

    @app.before_request
    def require_app_login():
        if request.endpoint in {"login", "health", "static", "import_wizz_session"}:
            return None
        password = os.environ.get("AYCF_APP_PASSWORD", "")
        if password and not session.get("aycf_authenticated") and not _trusted_local_request():
            if request.accept_mimetypes.accept_html:
                return redirect(url_for("login", next=request.path))
            return jsonify({"ok": False, "error": "login required"}), 401
        return None

    @app.route("/login", methods=["GET", "POST"])
    def login():
        password = os.environ.get("AYCF_APP_PASSWORD", "")
        if not password:
            return redirect(url_for("index"))
        if request.method == "POST":
            if not csrf_ok():
                flash("Your login form expired. Please try again.", "warning")
                return redirect(url_for("login"))
            supplied = request.form.get("password", "")
            if hmac.compare_digest(password, supplied):
                next_url = _safe_next(request.args.get("next")) or url_for("index")
                old_csrf = session.get("csrf_token")
                session.clear()
                session["aycf_authenticated"] = True
                session["csrf_token"] = old_csrf or secrets.token_urlsafe(32)
                session.permanent = True
                return redirect(next_url)
            flash("Incorrect password.", "danger")
        return render_template("login.html")

    @app.post("/logout")
    def logout():
        session.clear()
        return redirect(url_for("login"))

    cache_root = _cache_dir()
    upstream_zip = os.environ.get("AYCF_UPSTREAM_ZIP", "https://github.com/markvincevarga/wizzair-aycf-availability/archive/refs/heads/main.zip")
    refresh_seconds = _env_int("AYCF_REFRESH_SECONDS", 21600, 300, 604800)
    direct_dir = Path(cache_root) / "direct-data"
    if local_catalogue or (direct_dir.is_dir() and any(direct_dir.glob("*.csv"))):
        # Termux refreshes the catalogue in the background after startup.
        graph = CurrentRouteGraph(str(direct_dir))
    else:
        fallback = update_data_if_needed(
            cache_root=cache_root,
            upstream_zip_url=upstream_zip,
            refresh_interval_seconds=refresh_seconds,
            force=False,
        )
        graph = CurrentRouteGraph(fallback.data_dir)
    db = ScanCacheDB()

    def airport_code(value: str | None) -> str:
        from airport_catalog import airport_code as catalog_code
        return catalog_code(value)

    app.jinja_env.globals["airport_code"] = airport_code

    def route_catalog():
        if local_catalogue:
            directory = direct_dir if any(direct_dir.glob("*.csv")) else Path(cache_root) / "data"
            if graph.data_dir != str(directory):
                graph.data_dir = str(directory)
                graph.invalidate()
        try:
            frame = graph.latest_frame()
        except (FileNotFoundError, ValueError):
            if not local_catalogue:
                raise
            import pandas as pd
            frame = pd.DataFrame(columns=["departure_from", "departure_to", "data_generated"])

        pairs = sorted(set(zip(frame["departure_from"], frame["departure_to"])))
        origins = sorted(set(frame["departure_from"]))
        destinations = sorted(set(frame["departure_to"]))
        generated = str(frame["data_generated"].iloc[0]).strip() if "data_generated" in frame.columns and len(frame) else ""
        return frame, pairs, origins, destinations, generated

    def current_scope_run():
        frame, pairs, origins, destinations, generated = route_catalog()
        scope = scan_scope_with_preferences(load_scope())
        seconds_per_check = _env_float("AYCF_SCAN_SECONDS_PER_CHECK", 1.25, 0.2, 10.0)
        plan = scan_plan(pairs, scope, days=scan_window(frame)["days"],
                         seconds_per_request=seconds_per_check, reuse_routes=True)
        selected_pairs = plan["routes"]
        scope_id = scope_fingerprint(scope)
        run_id = scan_run_id(generated, scope, selected_pairs)
        from scan_inventory import prepare_inventory
        run = prepare_inventory(db, run_id, generated, frame, selected_pairs, scope, scope_id)
        from airport_catalog import is_current_wizz_airport
        destinations = sorted(name for name in set(destinations + scope.get('destinations', [])) if is_current_wizz_airport(name))
        origins = sorted(set(origins + scope['origins']))
        hub_candidates = sorted(name for name in (set(origins).intersection(destinations) | set(scope.get('connection_hubs', []))) if is_current_wizz_airport(name))
        return {"scope": scope, "scope_id": scope_id, "summary": scope_summary(scope), "pairs": selected_pairs, "primary_pairs": plan["primary_routes"], "hub_pairs": plan["hub_routes"], "checks": plan["checks"], "estimated_minutes": plan["estimated_minutes"], "origins": origin_options(origins), "destinations": destinations, "hub_candidates": hub_candidates, "generated": generated, "run_id": run_id, "run": run, **scan_readiness(db, run_id, run)}

    def launch_morning_scan():
        log_dir = Path(os.environ.get("AYCF_STATE_DIR", str(Path.home() / ".local/share/aycf"))) / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        with open(log_dir / "manual-morning.log", "ab", buffering=0) as log:
            subprocess.Popen([sys.executable, str(ROOT / "termux" / "runtime.py"), "morning"], cwd=str(ROOT), env=os.environ.copy(), stdout=log, stderr=subprocess.STDOUT, start_new_session=True)

    @app.get("/")
    def index():
        scope_ctx = current_scope_run()
        from airport_catalog import country_for, PDF_AIRPORT_GROUPS
        departures = (scanned_departures(db, scope_ctx["run_id"], scope_ctx["scope"], date.today())
                      if scope_ctx["usable"] else scope_ctx["scope"]["origins"])
        search_origins = {name: {"country": country_for(name),
                                 "code": "" if normalize_name(name) in PDF_AIRPORT_GROUPS else airport_code(name)}
                          for name in departures}
        from termux.run_state import read_status
        scan_status = read_status()
        progress = _home_progress(scan_status, scope_ctx["run_id"])
        partial = scope_ctx["partial"] and scan_status.get("state") == "partial"
        if partial and scan_status.get("deferred_to_window") and scan_status.get("pdf_run_id") == scope_ctx["run_id"]:
            scope_ctx["deferred_scan"] = scan_status
        if progress and not (progress["active"] or progress.get("blocked") or partial
                             or scan_status.get("state") == "service_unavailable"):
            progress = None  # Idle coverage comes from the current inventory.
        vault = _vault_or_none()
        return render_template(
            "index.html", scope_ctx=scope_ctx, search_origins=search_origins,
            scan_progress=progress,
            progress_url=url_for("morning_progress", scan=scope_ctx["run_id"], scope=scope_ctx["scope_id"]),
            connected=bool(vault and vault.exists()),
            default_start=date.today().isoformat(), default_return=(date.today() + timedelta(days=2)).isoformat(),
            cache_stats=db.stats(scope_ctx["run_id"] or ""),
        )

    @app.get("/morning/progress")
    def morning_progress():
        # Reading the worker's atomic status file never recalculates the
        # catalogue, queries the flight database or reserves a Wizz request.
        from termux.run_state import read_status
        response = jsonify(_home_progress(read_status(), request.args.get("scan"),
                                           scope_id=request.args.get("scope"),
                                           requested_at=session.get("manual_scan_requested")))
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.post("/settings/scan-scope")
    def update_scan_scope():
        if not csrf_ok():
            flash("Your settings form expired. Please try again.", "warning")
            return redirect(url_for("index"))
        _, _, pdf_origins, valid_destinations, _ = route_catalog()
        from airport_catalog import is_current_wizz_airport
        saved_scope = load_scope()
        pdf_origins = sorted(set(pdf_origins + saved_scope['origins']))
        valid_destinations = sorted(name for name in set(valid_destinations + saved_scope['destinations']) if is_current_wizz_airport(name))
        valid_origins = origin_options(pdf_origins)
        valid_hubs = sorted(name for name in (set(pdf_origins).intersection(valid_destinations) | set(saved_scope['connection_hubs'])) if is_current_wizz_airport(name))
        origin_map = {normalize_name(x): x for x in valid_origins}
        destination_map = {normalize_name(x): x for x in valid_destinations}
        hub_map = {normalize_name(x): x for x in valid_hubs}
        origins = [origin_map[k] for k in (normalize_name(x) for x in request.form.getlist("scope_origins")) if k in origin_map]
        destinations = [destination_map[k] for k in (normalize_name(x) for x in request.form.getlist("scope_destinations")) if k in destination_map]
        hubs = [hub_map[k] for k in (normalize_name(x) for x in request.form.getlist("connection_hubs")) if k in hub_map]
        try:
            save_scope(origins, request.form.get("destination_mode", "all"), destinations, hubs, load_scope()["workers"])
        except ValueError as exc:
            flash(str(exc), "warning")
            return redirect(url_for("index"))
        flash("Morning scope saved. Forward and reverse UK/hub legs are included when the PDF offers them.", "success")
        if request.form.get("run_now") == "1":
            launch_morning_scan(); flash("Two-way morning cache scan started in the background.", "info")
        return redirect(url_for("index"))

    @app.post("/morning/run")
    def run_morning_now():
        inline = request.accept_mimetypes.best == "application/json"
        if not csrf_ok():
            if inline:
                return jsonify(ok=False), 400
            flash("Your form expired. Please try again.", "warning")
            return redirect(url_for("index"))
        requested = int(time.time())
        launch_morning_scan()
        if inline:
            session["manual_scan_requested"] = requested
            return jsonify(requested=requested), 202
        flash("Scan requested. See Your flight scan for progress.", "info")
        return redirect(url_for("index"))

    @app.post("/scan")
    def scan():
        if not csrf_ok():
            flash("Your form expired. Please submit the scan again.", "warning")
            return redirect(url_for("index"))
        submitted_origins = request.form.getlist("origins") or request.form.getlist("origin")
        if not submitted_origins and request.form.get("origin"):
            submitted_origins = [request.form.get("origin")]
        raw_origins = [str(x).strip() for x in submitted_origins if str(x).strip()]
        scope_ctx = current_scope_run()
        departures = scanned_departures(db, scope_ctx["run_id"], scope_ctx["scope"], date.today())
        cities = city_lookup(graph, departures)
        canonical_origins = []
        for raw in raw_origins:
            city = cities.get(normalize_name(raw))
            if city and city not in canonical_origins:
                canonical_origins.append(city)
        if any(not cities.get(normalize_name(raw)) for raw in raw_origins):
            flash("Choose starting airports from the current AYCF route list.", "warning")
            return redirect(url_for("index"))
        destination_raw = (request.form.get("destination") or "").strip()
        destination = cities.get(normalize_name(destination_raw)) if destination_raw else None
        if destination_raw and not destination:
            flash("Choose a destination from the current AYCF route list.", "warning")
            return redirect(url_for("index"))
        if not raw_origins and destination:
            canonical_origins = discovery_origins(departures)
        if not canonical_origins:
            flash("Select a starting airport or search for a destination from any scanned airport.", "warning")
            return redirect(url_for("index"))
        canonical_origins = [o for o in canonical_origins if o != destination]
        if not canonical_origins:
            flash("At least one starting airport must differ from the destination.", "warning")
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
        wants_return = request.form.get("return_trip") == "on" and bool(destination and raw_origins)
        try:
            return_start = date.fromisoformat((request.form.get("return_start_date") or "").strip()) if wants_return else start_day
        except ValueError:
            return_start = start_day
        return_start = max(return_start, start_day)
        if not scope_ctx["usable"]:
            flash("The new two-way scan scope has not completed yet. Run the morning cache first.", "warning")
            return redirect(url_for("index"))
        if scope_ctx["partial"]:
            flash("Refresh pending. Results include previously found flights whose availability may have changed.", "warning")
        cache_run_id = scope_ctx["run_id"]
        search_db = SearchCache(db, cache_run_id)
        max_results = _env_int("AYCF_MAX_RESULTS", 100, 1, 500)
        max_paths = _env_int("AYCF_MAX_PATHS_PER_DAY", 250, 10, 1000)
        outbound, returns = [], []
        try:
            seen = set()
            for origin in canonical_origins:
                found, _ = cached_scan_itineraries(graph, search_db, origin, destination, start_day, days=days, max_stops=max_stops, min_transfer_minutes=min_transfer, limit=max_results, max_paths_per_day=max_paths, pdf_run_id=cache_run_id, max_transfer_minutes=max_layover, scope=scope_ctx["scope"], approved_hubs=scope_ctx["scope"].get("connection_hubs") or [], max_journey_minutes=max_journey, requested_origins=raw_origins, requested_destinations=[destination_raw] if destination_raw else None)
                append_unique(outbound, seen, approved_connections(found, scope_ctx["scope"]))
            if wants_return:
                seen_return = set()
                for target_origin in canonical_origins:
                    found, _ = cached_scan_itineraries(graph, search_db, destination, target_origin, return_start, days=days, max_stops=max_stops, min_transfer_minutes=min_transfer, limit=max_results, max_paths_per_day=max_paths, pdf_run_id=cache_run_id, max_transfer_minutes=max_layover, scope=scope_ctx["scope"], approved_hubs=scope_ctx["scope"].get("connection_hubs") or [], max_journey_minutes=max_journey, requested_origins=[destination_raw] if destination_raw else None, requested_destinations=raw_origins)
                    append_unique(returns, seen_return, approved_connections(found, scope_ctx["scope"]))
        except Exception as exc:
            app.logger.exception("Cached AYCF search failed")
            flash(f"Cache search failed safely: {exc}", "danger")
            return redirect(url_for("index"))
        outbound = decorate_itineraries(outbound, max_journey)[:max_results]
        returns = decorate_itineraries(returns, max_journey)[:max_results]
        display_origins = raw_origins or ["Any scanned origin"]
        hubs = sorted({hub for row in outbound + returns for hub in row.get("hubs", [])})
        return render_template("results.html", outbound=outbound, returns=returns, origins=display_origins, origin=" + ".join(display_origins), destination=destination_raw or destination, start_date=start_day.isoformat(), return_start_date=return_start.isoformat() if wants_return else None, days=days, max_stops=max_stops, min_transfer_minutes=min_transfer, max_layover_minutes=max_layover, max_journey_minutes=max_journey, live_requests=0, return_requested=wants_return, result_source="morning-cache", cache_misses=len(search_db.missing), cache_stats=db.stats(cache_run_id), results_limited=(len(outbound) >= max_results or len(returns) >= max_results), result_hubs=hubs)

    from notebook_blueprint import create_notebook_blueprint
    app.register_blueprint(create_notebook_blueprint(csrf_ok))

    from short_trips_blueprint import create_short_trips_blueprint
    app.register_blueprint(create_short_trips_blueprint(current_scope_run, db, csrf_ok))
    from feeder_blueprint import create_feeder_blueprint
    app.register_blueprint(create_feeder_blueprint(current_scope_run, db, csrf_ok))

    @app.get("/flights")
    def all_flights():
        scope_ctx = current_scope_run()
        rows = []
        catalog_origins, catalog_destinations = set(), set()
        available_dates = []
        origin_q = destination_q = day_q = flight_q = ""
        if scope_ctx["usable"]:
            with db.connect() as conn:
                catalog_origins = {r["origin"] for r in conn.execute("SELECT DISTINCT origin FROM route_flights WHERE pdf_run_id=? AND travel_date>=?", (scope_ctx["run_id"], date.today().isoformat())).fetchall()}
                catalog_destinations = {r["destination"] for r in conn.execute("SELECT DISTINCT COALESCE(NULLIF(physical_destination, ''), destination) AS destination FROM route_flights WHERE pdf_run_id=? AND travel_date>=?", (scope_ctx["run_id"], date.today().isoformat())).fetchall()}
                available_dates = [r["travel_date"] for r in conn.execute("SELECT DISTINCT travel_date FROM route_flights WHERE pdf_run_id=? AND travel_date>=? ORDER BY travel_date", (scope_ctx["run_id"], date.today().isoformat())).fetchall()]
            sql = "SELECT *, (SELECT complete FROM route_checks c WHERE c.pdf_run_id=route_flights.pdf_run_id AND c.origin=route_flights.origin AND c.destination=route_flights.destination AND c.travel_date=route_flights.travel_date) AS check_complete FROM route_flights WHERE pdf_run_id=? AND travel_date>=?"
            params = [scope_ctx["run_id"], date.today().isoformat()]
            origin_q = (request.args.get("origin") or "").strip()
            destination_q = (request.args.get("destination") or "").strip()
            day_q = (request.args.get("date") or "").strip()
            flight_q = (request.args.get("flight") or "").strip().upper()
            if origin_q not in catalog_origins:
                origin_q = ""
            if day_q:
                try:
                    day_q = date.fromisoformat(day_q).isoformat()
                except ValueError:
                    day_q = ""
                if day_q not in available_dates:
                    day_q = ""
            if origin_q:
                sql += " AND origin=?"; params.append(origin_q)
            if destination_q:
                from airport_catalog import CURRENT_WIZZ_IATA
                from scan_scope import AIRPORT_GROUPS, endpoint_matches
                query_code = airport_code(destination_q)
                if normalize_name(destination_q) in AIRPORT_GROUPS or query_code not in CURRENT_WIZZ_IATA:
                    query_code = ""
                matching = sorted(name for name in catalog_destinations if (
                    airport_code(name) == query_code if query_code else
                    normalize_name(destination_q) in normalize_name(name)
                    or endpoint_matches(name, destination_q)
                ))
                if matching:
                    sql += " AND COALESCE(NULLIF(physical_destination, ''), destination) IN (" + ",".join("?" for _ in matching) + ")"
                    params.extend(matching)
                else:
                    sql += " AND 0"
            if day_q:
                sql += " AND travel_date=?"; params.append(day_q)
            if flight_q:
                sql += " AND UPPER(flight_code) LIKE ?"; params.append(f"%{flight_q}%")
            sql += " ORDER BY travel_date, departure, origin, destination"
            with db.connect() as conn:
                raw_rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
            seen = set()
            for row in raw_rows:
                try:
                    dep = datetime.fromisoformat(row["departure"])
                    arr = datetime.fromisoformat(row["arrival"])
                except Exception:
                    continue
                if arr <= dep or dep.date().isoformat() != row.get("travel_date"):
                    continue
                sig = (row.get("origin"), row.get("destination"), row.get("flight_code"), row.get("departure"), row.get("arrival"))
                if sig in seen:
                    continue
                seen.add(sig)
                row["origin_code"] = airport_code(row.get("origin"))
                row["destination_code"] = airport_code(row.get("destination"))
                rows.append(row)
        filters = {"origin": origin_q, "destination": destination_q, "date": day_q, "flight": flight_q}
        return render_template("flights.html", flights=rows, scope_ctx=scope_ctx, origins=sorted(catalog_origins), destinations=sorted(catalog_destinations), available_dates=available_dates, filters=filters)

    @app.post("/admin/wizz/session")
    def import_wizz_session():
        if not _admin_ok(request): return jsonify({"ok": False, "error": "unauthorized"}), 401
        if not request.is_json: return jsonify({"ok": False, "error": "JSON body required"}), 415
        vault = _vault_or_none()
        if not vault: return jsonify({"ok": False, "error": "AYCF_SESSION_ENCRYPTION_KEY is not configured"}), 503
        obj = request.get_json(silent=True)
        if not isinstance(obj, dict) or not isinstance(obj.get("cookies"), list): return jsonify({"ok": False, "error": "Expected Playwright storage_state JSON"}), 400
        try:
            client = WizzAYCFClient(obj); probe = client.bootstrap(); vault.save(obj); return jsonify({"ok": True, "probe": probe})
        except Exception as exc: return jsonify({"ok": False, "error": str(exc)}), 400

    @app.post("/admin/wizz/disconnect")
    def disconnect_wizz():
        token = request.headers.get("X-AYCF-Admin-Token") or request.form.get("admin_token", ""); expected = os.environ.get("AYCF_ADMIN_TOKEN", "")
        if not expected or not hmac.compare_digest(expected, token): return jsonify({"ok": False, "error": "unauthorized"}), 401
        vault = _vault_or_none()
        if vault: vault.clear()
        flash("Wizz session removed.", "success"); return redirect(url_for("index"))

    @app.post("/refresh")
    def refresh():
        if not csrf_ok():
            flash("Your refresh form expired. Please try again.", "warning")
            return redirect(url_for("index"))
        try:
            refresh_direct_snapshot(cache_root, os.environ.get("AYCF_PDF_URL", "https://multipass.wizzair.com/aycf-availability.pdf"))
        except WizzRateLimited as exc:
            flash(str(exc), "warning")
        else:
            graph.invalidate()
            flash("Official Wizz PDF route data refreshed. Run the morning scan to refresh live AYCF availability.", "success")
        return redirect(url_for("index"))

    @app.get("/service-worker.js")
    def service_worker():
        response = app.send_static_file("service-worker.js")
        response.headers["Content-Type"] = "application/javascript"
        response.headers["Cache-Control"] = "no-cache"
        response.headers["Service-Worker-Allowed"] = "/"
        return response

    @app.get("/health")
    def health():
        result = {"ok": True, "service": "aycf"}
        if session.get("aycf_authenticated"):
            vault = _vault_or_none(); scope_ctx = current_scope_run(); result.update({"wizz_session_configured": bool(vault), "wizz_session_connected": bool(vault and vault.exists()), "cache": db.stats(), "scope": {"id": scope_ctx["scope_id"], "ready": scope_ctx["ready"], "usable": scope_ctx["usable"], "partial": scope_ctx["partial"], "routes": len(scope_ctx["pairs"]), "priority_routes": len(scope_ctx["primary_pairs"]), "hub_routes": len(scope_ctx["hub_pairs"]), "estimated_minutes": scope_ctx["estimated_minutes"], "summary": scope_ctx["summary"]}})
        return result

    from scan_settings import create_scan_settings_blueprint
    app.register_blueprint(create_scan_settings_blueprint(route_catalog, csrf_ok))
    return app


if __name__ == "__main__":
    app = create_app()
    app.run(host=os.environ.get("AYCF_BIND_HOST", "127.0.0.1"), port=int(os.environ.get("PORT", "8080")))
