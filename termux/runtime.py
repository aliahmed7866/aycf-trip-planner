"""Run AYCF web/morning processes with Termux-specific reliability patches."""

import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import threading
import unicodedata
from datetime import datetime, timedelta
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Direct invocations such as `python termux/runtime.py morning` do not pass
# through the shell launchers that source ~/.config/aycf/env. Load the same
# private environment before freezing state/config paths or importing scanner.
from termux.env_loader import load_termux_env  # noqa: E402
load_termux_env()

STATE_DIR = Path(os.environ.get("AYCF_STATE_DIR", str(Path.home() / ".local/share/aycf")))
STATE_DIR.mkdir(parents=True, exist_ok=True)
os.environ["AYCF_DB_PATH"] = os.environ.get("AYCF_TERMUX_DB_PATH", str(STATE_DIR / "aycf.sqlite3"))
os.environ["AYCF_ALLOW_LIVE_FALLBACK"] = os.environ.get("AYCF_TERMUX_ALLOW_LIVE_FALLBACK", "false")

import scanner  # noqa: E402

CONFIG_PATH = Path(os.environ.get("AYCF_CONFIG_DIR", str(Path.home() / ".config/aycf"))) / "wizz_runtime.json"

PILOT_ALIASES = {
    "aalesund": "AES", "alesund": "AES", "barcelona": "BCN",
    "basel/mulhouse": "BSL", "basel mulhouse": "BSL", "cluj": "CLJ",
    "giza": "SPX", "kefallinia": "EFL", "kefalonia": "EFL", "kerkyra": "CFU",
    "klaipeda/palanga": "PLQ", "klaipeda palanga": "PLQ", "madeira": "FNC",
    "sevilla": "SVQ", "szczytno": "SZY", "zakinthos island": "ZTH",
    "zakynthos island": "ZTH", "varna": "VAR", "burgas": "BOJ",
    "liverpool": "LPL", "leeds/bradford": "LBA", "leeds bradford": "LBA",
    "birmingham": "BHX", "london gatwick": "LGW", "gatwick": "LGW",
    "london luton": "LTN", "luton": "LTN", "london stansted": "STN", "stansted": "STN",
}


def _normalize(value) -> str:
    text = unicodedata.normalize("NFKD", str(value or "").strip().casefold())
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = text.replace("&", " and ")
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def _load_runtime():
    try:
        data = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _install_aliases(target):
    for key, value in PILOT_ALIASES.items():
        target.setdefault(str(key).casefold(), str(value).upper())
        normalized = _normalize(key)
        if normalized:
            target.setdefault(normalized, str(value).upper())


def _patch_scanner(runtime):
    initial_runtime = runtime if isinstance(runtime, dict) else {}
    original_init = scanner.WizzAYCFClient.__init__

    def patched_init(self, *args, **kwargs):
        original_init(self, *args, **kwargs)
        current = _load_runtime() or initial_runtime
        endpoint = str(current.get("availability_url") or "").strip()
        station_ids = current.get("station_ids") if isinstance(current.get("station_ids"), dict) else {}
        if endpoint:
            self.dynamic_url = endpoint
        for key, value in station_ids.items():
            if key and value:
                self.station_ids[str(key).casefold()] = str(value).upper()
        _install_aliases(self.station_ids)

    scanner.WizzAYCFClient.__init__ = patched_init

    original_parse_dt = scanner._parse_dt

    def anchored_parse_dt(day_text, value):
        parsed = original_parse_dt(day_text, value)
        try:
            travel_day = datetime.fromisoformat(str(day_text)[:10])
            return parsed.replace(year=travel_day.year, month=travel_day.month, day=travel_day.day)
        except (TypeError, ValueError):
            return parsed

    scanner._parse_dt = anchored_parse_dt


def _repair_cached_flight_dates() -> int:
    path = Path(os.environ["AYCF_DB_PATH"])
    if not path.exists():
        return 0
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='route_flights'").fetchone():
            return 0
        rows = conn.execute(
            """SELECT rowid, travel_date, departure, arrival
               FROM route_flights
               WHERE substr(departure,1,10) <> travel_date"""
        ).fetchall()
        repaired = 0
        for row in rows:
            try:
                travel_day = datetime.fromisoformat(row["travel_date"])
                old_dep = datetime.fromisoformat(row["departure"])
                old_arr = datetime.fromisoformat(row["arrival"])
                dep = travel_day.replace(hour=old_dep.hour, minute=old_dep.minute, second=old_dep.second, microsecond=old_dep.microsecond)
                arr = travel_day.replace(hour=old_arr.hour, minute=old_arr.minute, second=old_arr.second, microsecond=old_arr.microsecond)
                if arr <= dep:
                    arr += timedelta(days=1)
                conn.execute("UPDATE route_flights SET departure=?, arrival=? WHERE rowid=?", (dep.isoformat(), arr.isoformat(), row["rowid"]))
                repaired += 1
            except (TypeError, ValueError):
                continue
        if repaired:
            conn.commit()
            print(f"[AYCF] Repaired travel dates for {repaired} cached flights locally; no Wizz rescan required.", flush=True)
        return repaired
    finally:
        conn.close()


def _patch_transport():
    original_request = scanner.WizzAYCFClient._request
    attempts = max(1, min(5, int(os.environ.get("AYCF_NETWORK_ATTEMPTS", "3"))))

    def resilient_request(self, method, url, **kwargs):
        last_exc = None
        for attempt in range(attempts):
            try:
                return original_request(self, method, url, **kwargs)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_exc = exc
                if attempt + 1 >= attempts:
                    break
                delay = min(10.0, 1.5 * (2 ** attempt))
                print(f"[AYCF] transient network error; retrying in {delay:.1f}s ({attempt + 2}/{attempts})", flush=True)
                try:
                    self.http.close()
                except Exception:
                    pass
                time.sleep(delay)
        raise last_exc

    scanner.WizzAYCFClient._request = resilient_request


def _ensure_pdf_catalogue():
    cache_root = os.environ.get("AYCF_CACHE_DIR", str(ROOT / "cache"))
    direct_dir = Path(cache_root) / "direct-data"
    if direct_dir.exists() and any(direct_dir.glob("*.csv")):
        return
    from direct_pdf import refresh_direct_snapshot
    print("[AYCF] No cached official PDF catalogue; fetching one in the background.", flush=True)
    refresh_direct_snapshot(cache_root, os.environ.get("AYCF_PDF_URL", "https://multipass.wizzair.com/aycf-availability.pdf"))


def _json_file(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}


def _status():
    from termux.run_state import read_status
    from termux.auth_recovery import recovery_status
    print(json.dumps({"login_recovery": recovery_status(), "scan": read_status(), "wizz": _json_file(STATE_DIR / "wizz-session-status.json"), "supervisor": _json_file(STATE_DIR / "supervisor-status.json")}, indent=2))


def _repair(*, browser=False, changed=False):
    from termux.auth_recovery import guarded_repair, refresh_timeout
    from termux.run_state import read_status, single_scan_lock
    if read_status().get('state') in {'request_rejected', 'request_repair_required'}:
        print('[AYCF] Review the request pause in System status before repairing login.')
        raise SystemExit(5)
    args = ["bash", str(ROOT / "termux" / "auto-refresh-wizz.sh")]
    env = os.environ.copy()
    if browser:
        args.append('--browser')
    elif changed:
        env['AYCF_VERIFY_LOGIN'] = '1'
    else:
        env['AYCF_CHECK_SAVED_FIRST'] = 'manual'
    with single_scan_lock() as acquired:
        if not acquired:
            print('[AYCF] Scan already in progress. No additional sign-in started.')
            raise SystemExit(75)
        rc = guarded_repair(lambda: subprocess.run(
            args, cwd=str(ROOT), env=env, timeout=refresh_timeout(), check=False,
        ).returncode, manual=True, browser=browser, changed=changed)
    if rc == 0:
        from termux.supervisor import main as supervise
        supervise()
    raise SystemExit(rc)


_runtime_prepared = False


def prepare_runtime():
    global _runtime_prepared
    if _runtime_prepared:
        return
    _patch_scanner(_load_runtime())
    _patch_transport()
    _repair_cached_flight_dates()
    _runtime_prepared = True


_REQUIRED_ENDPOINTS = {
    "index",
    "all_flights",
    "watches.watchlist",
    "watches.add",
    "watches.toggle",
    "watches.remove",
    "watches.check_now",
    "watches.test_notification",
    "stability.page",
    "system_health.page",
    "system_health.status_json",
    "system_health.download_log",
    "system_health.download_diagnostics",
    "system_health.run_scan",
    "system_health.fresh_scan",
    "system_health.full_rescan",
    "system_health.repair_auth",
    "system_health.check_now",
    "multi_search.scan",
}


def _validate_full_console(app) -> None:
    endpoints = {rule.endpoint for rule in app.url_map.iter_rules()}
    missing = sorted(_REQUIRED_ENDPOINTS - endpoints)
    if missing:
        raise RuntimeError("AYCF full console is missing endpoints: " + ", ".join(missing))


def create_web_app():
    """Build the full console for every supported web launcher."""
    prepare_runtime()
    os.environ["AYCF_WEB_PROCESS"] = "true"
    from flask import Response
    from app import create_app as create_base_app
    from cache_db import ScanCacheDB
    from stability_blueprint import bp as stability_bp
    from termux.health_ui import bp as system_health_bp
    from termux.multi_search import bp as multi_search_bp
    from watch_blueprint import create_watch_blueprint

    app = create_base_app(local_catalogue=True)
    app.register_blueprint(system_health_bp)
    app.register_blueprint(multi_search_bp)
    app.register_blueprint(create_watch_blueprint(ScanCacheDB()))
    app.register_blueprint(stability_bp)

    app.jinja_env.globals["system_health_enabled"] = True
    app.jinja_env.globals["multi_search_enabled"] = True
    app.jinja_env.globals["watches_enabled"] = True
    app.jinja_env.globals["stability_enabled"] = True
    app.jinja_env.globals["full_console_enabled"] = True

    @app.context_processor
    def pending_login():
        from flask import request
        from termux.auth_recovery import recovery_status
        if request.endpoint in {"login", "system_health.page"}:
            return {}
        return {"login_notice": recovery_status()}

    @app.get("/favicon.ico")
    def favicon():
        return Response(status=204)

    _validate_full_console(app)
    def load_catalogue():
        try:
            _ensure_pdf_catalogue()
        except Exception:
            app.logger.warning("Catalogue refresh failed. Saved flights and settings remain available. "
                               "Retry Refresh routes when connected.", exc_info=True)
    threading.Thread(target=load_catalogue, name="aycf-catalogue", daemon=True).start()
    app.logger.info("AYCF full console ready: planner, flights, watches, stability, system health and multi-search registered")
    return app


def serve_web(app):
    # Start monitoring only in the real server, never on import or in a scan.
    from termux.ensure_admin import watch
    if (CONFIG_PATH.parent / "env").is_file():
        threading.Thread(target=watch, name="aycf-admin-watch", daemon=True).start()
    app.run(host=os.environ.get("AYCF_BIND_HOST", "127.0.0.1"), port=int(os.environ.get("PORT", "8080")))


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in {"web", "morning", "pending", "fresh", "status", "repair", "browser", "verify-login"}:
        raise SystemExit("Usage: python termux/runtime.py web|morning|pending|fresh|status|repair|browser|verify-login")
    command = sys.argv[1]
    if command != "status" and (STATE_DIR / "planner.down").exists():
        raise SystemExit("AYCF is switched off. Start it from Admin Hub.")
    if command == "status":
        _status()
        return
    if command in {"repair", "browser", "verify-login"}:
        _repair(browser=command == 'browser', changed=command == 'verify-login')
        return

    prepare_runtime()
    print(f"[AYCF] Local DB: {os.environ['AYCF_DB_PATH']}", flush=True)
    if command == "web":
        serve_web(create_web_app())
    else:
        from termux import automated_morning
        force = os.environ.get("AYCF_FORCE_MORNING_SCAN", "false").lower() == "true" or os.environ.get("AYCF_WEB_PROCESS", "false").lower() == "true"
        if command in {'fresh', 'pending'}:
            from termux.fresh_scan import run as fresh_scan
            result = fresh_scan(preserve_completed=True) if command == "pending" else fresh_scan()
        else:
            result = automated_morning.run(force=force)
        print(json.dumps(result, indent=2))
        if isinstance(result, dict) and result.get("ok") is False:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
