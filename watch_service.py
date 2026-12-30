import json
import os
import shutil
import sqlite3
import subprocess
import time
from datetime import date, datetime, timezone
from difflib import get_close_matches
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import flight_eligibility
from airport_catalog import airport_code, airport_labels
from short_trips import BOOKING_CLOSES, OBSERVATION_MAX_AGE
from cache_db import ScanCacheDB
from scan_scope import (AIRPORT_GROUPS, concrete_route_allowed, endpoint_key, endpoint_matches,
                        normalize_name, load_scope, route_allowed, exclusions_fingerprint)


NOTIFICATION_CHANNEL_ID = "aycf-flight-alerts"
NOTIFICATION_CHANNEL_NAME = "AYCF flight alerts"
ANY_DATE_FROM = "0001-01-01"
ANY_DATE_TO = "9999-12-31"


class WatchRouteNotCovered(RuntimeError):
    """The latest completed scan did not check this logical/physical route."""



def watch_db_path() -> str:
    explicit = os.environ.get("AYCF_WATCH_DB", "").strip()
    if explicit:
        return os.path.expanduser(explicit)
    state = os.environ.get("AYCF_STATE_DIR", str(Path.home() / ".local/share/aycf"))
    return str(Path(state) / "aycf_watches.sqlite3")


def _connect(path: str) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _ensure_watch_columns(conn: sqlite3.Connection) -> None:
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(flight_watches)").fetchall()}
    if "any_date" not in columns:
        conn.execute("ALTER TABLE flight_watches ADD COLUMN any_date INTEGER NOT NULL DEFAULT 0")


def _ensure_match_columns(conn: sqlite3.Connection) -> None:
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(flight_watch_matches)").fetchall()}
    if "notification_attempted_at" not in columns:
        conn.execute("ALTER TABLE flight_watch_matches ADD COLUMN notification_attempted_at TEXT")
    if "valid_until" not in columns:
        # Unverified historical matches stay available as previous evidence only.
        conn.execute("ALTER TABLE flight_watch_matches ADD COLUMN valid_until REAL")
    if "notification_error" not in columns:
        conn.execute("ALTER TABLE flight_watch_matches ADD COLUMN notification_error TEXT")


def init_watch_db(path: Optional[str] = None) -> str:
    path = path or watch_db_path()
    with _connect(path) as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS flight_watches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            origin TEXT NOT NULL,
            destination TEXT NOT NULL,
            date_from TEXT NOT NULL,
            date_to TEXT NOT NULL,
            any_date INTEGER NOT NULL DEFAULT 0,
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            last_checked_at TEXT,
            last_error TEXT,
            UNIQUE(origin, destination, date_from, date_to)
        );
        CREATE TABLE IF NOT EXISTS flight_watch_matches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            watch_id INTEGER NOT NULL REFERENCES flight_watches(id) ON DELETE CASCADE,
            flight_date TEXT NOT NULL,
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            available INTEGER NOT NULL DEFAULT 1,
            notified_at TEXT,
            notification_attempted_at TEXT,
            notification_error TEXT,
            UNIQUE(watch_id, flight_date)
        );
        CREATE INDEX IF NOT EXISTS idx_watch_matches_watch ON flight_watch_matches(watch_id, flight_date);
        """)
        _ensure_watch_columns(conn)
        _ensure_match_columns(conn)
    return path


def _now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


class WatchInputError(ValueError):
    def __init__(self, field, message, *, existing_id=None):
        self.field = field
        self.existing_id = existing_id
        super().__init__(message)


_WATCH_LABELS = airport_labels()
_WATCH_CHOICES = sorted(set(_WATCH_LABELS.values()) | {name.title() for name in AIRPORT_GROUPS})


def watch_airport(value, field):
    """Canonicalize exact airports without widening an IATA code to a city."""
    value = str(value or '').strip()
    if not value:
        raise WatchInputError(field, 'Choose an airport or enter its three-letter code.')
    key = normalize_name(value)
    if key in AIRPORT_GROUPS:
        return key.title()
    code = airport_code(value)
    if code in _WATCH_LABELS:
        return _WATCH_LABELS[code]
    lookup = {normalize_name(label): label for label in _WATCH_CHOICES}
    nearest = get_close_matches(key[:100], lookup, n=1, cutoff=.72)
    hint = f' Did you mean {lookup[nearest[0]]}?' if nearest else ''
    raise WatchInputError(field, f'{value[:100]} is not in the Wizz airport list.{hint} Choose an airport to continue.')


def _watch_day(value, field):
    try:
        return date.fromisoformat(value)
    except (ValueError, TypeError):
        raise WatchInputError(field, 'Choose a valid travel date or select Any date.') from None


def add_watch(origin: str, destination: str, date_from: str = "", date_to: Optional[str] = None, any_date: bool = False, path: Optional[str] = None) -> int:
    origin = watch_airport(origin, 'origin')
    destination = watch_airport(destination, 'destination')
    if endpoint_matches(origin, destination) or endpoint_matches(destination, origin):
        raise WatchInputError('destination', "Origin and destination must be different.")
    if any_date:
        start_text, end_text = ANY_DATE_FROM, ANY_DATE_TO
    else:
        start = _watch_day(date_from, 'date_from')
        end = _watch_day(date_to or date_from, 'date_to')
        if end < start:
            raise WatchInputError('date_to', "End date cannot be before start date.")
        if start < date.today():
            raise WatchInputError('date_from', "Watch dates cannot be in the past.")
        if (end - start).days > 62:
            raise WatchInputError('date_to', "A watch date range can be at most 63 days.")
        start_text, end_text = start.isoformat(), end.isoformat()
    path = init_watch_db(path)
    try:
        with _connect(path) as conn:
            # Existing installations may store an alias or an IATA code.
            for saved in conn.execute("SELECT id, origin, destination FROM flight_watches WHERE date_from=? AND date_to=?",
                                      (start_text, end_text)):
                if (endpoint_key(saved['origin']), endpoint_key(saved['destination'])) == (
                        endpoint_key(origin), endpoint_key(destination)):
                    raise WatchInputError('destination', "That watch already exists.", existing_id=saved['id'])
            cur = conn.execute(
                "INSERT INTO flight_watches(origin,destination,date_from,date_to,any_date,created_at) VALUES(?,?,?,?,?,?)",
                (origin, destination, start_text, end_text, 1 if any_date else 0, _now()),
            )
            return int(cur.lastrowid)
    except sqlite3.IntegrityError as exc:
        raise WatchInputError('destination', "That route watch already exists for the same date mode.") from exc


def list_watches(path: Optional[str] = None) -> List[Dict[str, Any]]:
    path = init_watch_db(path)
    with _connect(path) as conn:
        rows = conn.execute("""
          SELECT w.*, w.any_date=0 AND w.date_to<:today AS ended,
                 COUNT(CASE WHEN m.valid_until >= :now THEN 1 END) active_matches,
                 MAX(CASE WHEN m.valid_until >= :now THEN m.flight_date END) latest_match_date,
                 COUNT(CASE WHEN m.valid_until >= :now AND m.notified_at IS NULL THEN 1 END) pending_notifications,
                 COUNT(CASE WHEN m.valid_until IS NULL OR m.valid_until < :now THEN m.id END) previous_matches
          FROM flight_watches w
          LEFT JOIN flight_watch_matches m ON m.watch_id=w.id AND m.available=1
          GROUP BY w.id ORDER BY ended,w.enabled DESC,active_matches DESC,w.id DESC
        """, {'now': flight_eligibility.now_utc().timestamp(), 'today': date.today().isoformat()}).fetchall()
        return [dict(r) for r in rows]


def recent_matches(path: Optional[str] = None, limit: Optional[int] = 50) -> List[Dict[str, Any]]:
    path = init_watch_db(path)
    with _connect(path) as conn:
        rows = conn.execute("""
          SELECT m.*,w.origin,w.destination,w.any_date FROM flight_watch_matches m
          JOIN flight_watches w ON w.id=m.watch_id
          WHERE m.available=1 AND w.enabled=1 AND m.valid_until >= ?
            AND (w.any_date=1 OR w.date_to>=?)
          ORDER BY m.last_seen_at DESC,m.flight_date,m.id DESC LIMIT ?
        """, (flight_eligibility.now_utc().timestamp(), date.today().isoformat(),
              -1 if limit is None else max(1, min(int(limit), 250)))).fetchall()
        return [dict(r) for r in rows]


def set_watch_enabled(watch_id: int, enabled: bool, path: Optional[str] = None) -> bool:
    path = init_watch_db(path)
    with _connect(path) as conn:
        return conn.execute("UPDATE flight_watches SET enabled=? WHERE id=?", (1 if enabled else 0,watch_id)).rowcount > 0


def delete_watch(watch_id: int, path: Optional[str] = None) -> bool:
    path = init_watch_db(path)
    with _connect(path) as conn:
        return conn.execute("DELETE FROM flight_watches WHERE id=?", (watch_id,)).rowcount > 0


def _route_candidate(actual, requested):
    """A city-level check can contain several exact airport observations."""
    return (endpoint_key(actual) == endpoint_key(requested)
            or (normalize_name(actual) in AIRPORT_GROUPS and endpoint_matches(requested, actual))
            or (normalize_name(requested) in AIRPORT_GROUPS and endpoint_matches(actual, requested)))


def _physical_match(actual, requested):
    if normalize_name(actual) in AIRPORT_GROUPS:
        return False
    return airport_code(actual) in _WATCH_LABELS and endpoint_matches(actual, requested)


def _scope_proves_check(row, requested, scope):
    """Prove a checked zero without inferring an airport from its sibling."""
    if row['request_pairs_json']:
        try:
            pairs = json.loads(row['request_pairs_json'])
            return any(_physical_match(a, requested[0]) and _physical_match(b, requested[1])
                       for a, b in pairs)
        except (TypeError, ValueError):
            return False
    for actual, wanted in zip((row['origin'], row['destination']), requested):
        if normalize_name(actual) in AIRPORT_GROUPS and normalize_name(wanted) not in AIRPORT_GROUPS:
            if not any(endpoint_key(name) == endpoint_key(wanted) for name in scope.get('origins') or []):
                return False
    return True


def _watch_evidence(db, watch):
    """Group only verified physical flights by date and track coverage separately."""
    scope = load_scope()
    try:
        requested = (watch_airport(watch['origin'], 'origin'),
                     watch_airport(watch['destination'], 'destination'))
    except WatchInputError as exc:
        raise WatchRouteNotCovered(str(exc)) from exc
    if not route_allowed(*requested, scope):
        raise WatchRouteNotCovered("Paused by scan exclusions. Re-enable the country, airport or route to resume this watch.")
    run = db.latest_completed_pdf_run()
    if not run:
        raise WatchRouteNotCovered("No completed AYCF scan is available yet.")
    run_id = str(run["run_id"])
    try:
        previous_scope = json.loads(str(run.get("scope_json") or "{}"))
    except (ValueError, TypeError):
        previous_scope = {}
    if not isinstance(previous_scope, dict):
        previous_scope = {}
    if exclusions_fingerprint(scope) != exclusions_fingerprint(previous_scope):
        raise WatchRouteNotCovered("Scan exclusions changed, waiting for a completed scan with the current settings.")
    latest = db.latest_pdf_run()
    if latest and latest['run_id'] != run_id:
        raise WatchRouteNotCovered("A newer scan is still in progress.")

    start = str(run.get('departure_start') or ANY_DATE_FROM)[:10]
    end = str(run.get('departure_end') or ANY_DATE_TO)[:10]
    if not watch.get('any_date'):
        start = max(start, watch['date_from'])
        end = min(end, watch['date_to'])
    if start > end:
        raise WatchRouteNotCovered('The selected dates are outside this scan.')
    with db.connect() as conn:
        pairs = conn.execute('SELECT DISTINCT origin,destination FROM route_checks WHERE pdf_run_id=?',
                             (run_id,)).fetchall()
        rows = []
        for origin, destination in pairs:
            if not (_route_candidate(origin, requested[0]) and _route_candidate(destination, requested[1])):
                continue
            rows.extend(conn.execute("""
                SELECT c.origin,c.destination,c.travel_date,c.complete AS check_complete,
                       c.request_pairs_json,c.flight_count,f.physical_origin,f.physical_destination,
                       f.flight_code,f.departure,f.arrival,f.departure_text,f.arrival_text,f.fetched_at
                FROM route_checks c LEFT JOIN route_flights f
                  USING(pdf_run_id,origin,destination,travel_date)
                WHERE c.pdf_run_id=? AND c.origin=? AND c.destination=? AND c.travel_date BETWEEN ? AND ?
            """, (run_id, origin, destination, start, end)))
    now = flight_eligibility.now_utc()
    checked, pending, active = set(), set(), {}
    for row in rows:
        day = date.fromisoformat(row['travel_date'])
        if not row['check_complete']:
            pending.add(day)
            continue
        if _scope_proves_check(row, requested, previous_scope):
            checked.add(day)
        if not str(row['flight_code'] or '').strip():
            if row['flight_count']:
                pending.add(day)  # A nonzero aggregate without flight clocks is insufficient.
            continue
        origin = row['physical_origin'] or row['origin']
        destination = row['physical_destination'] or row['destination']
        if not (_physical_match(origin, requested[0]) and _physical_match(destination, requested[1])
                and concrete_route_allowed(origin, destination, scope)):
            continue
        checked.add(day)
        leg = flight_eligibility.assess_flight(dict(row), now)
        if leg is None:
            continue
        if not leg['local'] or leg['freshness'] != 'recent' or leg['window'] != 'open':
            pending.add(day)
            continue
        expires = min(leg['dep'].astimezone(timezone.utc) - BOOKING_CLOSES,
                      datetime.fromisoformat(leg['checked_utc']) + OBSERVATION_MAX_AGE)
        active[day] = max(active.get(day, 0), expires.timestamp())
    if not checked:
        raise WatchRouteNotCovered(f'{requested[0]} → {requested[1]} has no verified check for these dates.')
    return active, checked - pending


def available_dates_for_watch(db: ScanCacheDB, watch: Dict[str, Any]) -> Set[date]:
    return set(_watch_evidence(db, watch)[0])


def notification_status() -> Dict[str, Any]:
    enabled = os.environ.get("AYCF_NOTIFICATIONS", "true").lower() not in {"0", "false", "off", "no"}
    binary = shutil.which("termux-notification")
    channel_tool = shutil.which("termux-notification-channel")
    if not enabled:
        return {"ok": False, "enabled": False, "available": bool(binary), "detail": "Notifications are disabled by AYCF_NOTIFICATIONS."}
    if not binary:
        return {"ok": False, "enabled": True, "available": False, "detail": "termux-notification is unavailable. Install the Termux:API app and the termux-api package."}
    return {"ok": True, "enabled": True, "available": True, "channel_available": bool(channel_tool), "detail": "Termux notification bridge is installed. AYCF uses its own Android notification channel when supported."}


def _ensure_notification_channel() -> Tuple[bool, str]:
    binary = shutil.which("termux-notification-channel")
    if not binary:
        return True, "Custom notification channels are unavailable; using the default Termux channel."
    try:
        proc = subprocess.run([binary, NOTIFICATION_CHANNEL_ID, NOTIFICATION_CHANNEL_NAME], check=False, timeout=10, capture_output=True, text=True)
    except Exception as exc:
        return False, f"Unable to create the AYCF notification channel: {type(exc).__name__}: {exc}"
    if proc.returncode == 0:
        return True, f"Using Android channel '{NOTIFICATION_CHANNEL_NAME}'."
    detail = (proc.stderr or proc.stdout or f"termux-notification-channel exited {proc.returncode}").strip()
    return False, f"Unable to create the AYCF notification channel: {detail[:300]}"


def _android_notification_visible(title: str, content: str) -> Tuple[Optional[bool], str]:
    binary = shutil.which("termux-notification-list")
    if not binary:
        return None, "Notification-list verification is unavailable."
    time.sleep(0.4)
    try:
        proc = subprocess.run([binary], check=False, timeout=10, capture_output=True, text=True)
    except Exception as exc:
        return None, f"Notification-list verification failed: {type(exc).__name__}: {exc}"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"termux-notification-list exited {proc.returncode}").strip()
        return None, f"Notification-list verification needs Android Notification Access: {detail[:220]}"
    try:
        payload = json.loads(proc.stdout or "[]")
    except Exception:
        return None, "Notification-list verification returned unreadable output."
    if isinstance(payload, dict):
        payload = payload.get("notifications") or payload.get("data") or [payload]
    if not isinstance(payload, list):
        return None, "Notification-list verification returned an unexpected response."
    for item in payload:
        if not isinstance(item, dict):
            continue
        item_title = str(item.get("title") or item.get("notificationTitle") or "")
        item_content = str(item.get("content") or item.get("text") or item.get("notificationContent") or "")
        if item_title == title and (not item_content or item_content == content):
            return True, "Android Notification Access reports the alert as active."
    return None, "The command was accepted, but Notification Access did not confirm the alert. This does not prove posting failed."


def _run_notification(title: str, content: str, notification_id: str) -> Tuple[bool, str]:
    status = notification_status()
    if not status["ok"]:
        return False, str(status["detail"])
    channel_ok, channel_detail = _ensure_notification_channel()
    if not channel_ok:
        return False, channel_detail
    cmd = [str(shutil.which("termux-notification")), "--id", str(notification_id), "--title", title, "--content", content, "--priority", "high", "--sound", "--vibrate", "200,120,200"]
    if shutil.which("termux-notification-channel"):
        cmd.extend(["--channel", NOTIFICATION_CHANNEL_ID])
    try:
        proc = subprocess.run(cmd, check=False, timeout=15, capture_output=True, text=True)
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"termux-notification exited {proc.returncode}").strip()
        return False, detail[:500]
    visible, verify_detail = _android_notification_visible(title, content)
    if visible is True:
        return True, f"Notification posted. {channel_detail} {verify_detail}"
    return True, f"Notification command accepted. {channel_detail} {verify_detail}"


def _watch_notification_id(watch_id: int, flight_date: date) -> str:
    return str(100000 + (int(watch_id) % 8000) * 100 + (flight_date.toordinal() % 100))


def send_termux_notification(origin: str, destination: str, flight_date: date, watch_id: int) -> Tuple[bool, str]:
    return _run_notification("AYCF flight seen", f"{origin} → {destination} · {flight_date.strftime('%a %d %b %Y')} · Confirm in Wizz", _watch_notification_id(watch_id, flight_date))


def send_route_dates_notification(origin: str, destination: str, dates: List[date], watch_id: int) -> Tuple[bool, str]:
    labels = [d.strftime("%d %b") for d in sorted(dates)]
    preview = ", ".join(labels[:4])
    if len(labels) > 4:
        preview += f" +{len(labels)-4} more"
    return _run_notification("AYCF route seen", f"{origin} → {destination} · {preview} · Confirm in Wizz", str(180000 + int(watch_id) % 8000))


def send_test_notification() -> Tuple[bool, str]:
    return _run_notification("AYCF notifications ready", "Test alert from your AYCF flight watcher.", "990001")


def _record_watch(conn, watch, available, checked, notify, summary, attempts):
    """Keep history through missing coverage and retry only still-usable dates."""
    watch_id = watch['id']
    now = _now()
    # Serialize the deduplication decision across automatic and manual checks.
    conn.execute("BEGIN IMMEDIATE")
    if not conn.execute("SELECT 1 FROM flight_watches WHERE id=? AND enabled=1", (watch_id,)).fetchone():
        return
    existing = {date.fromisoformat(row['flight_date']): dict(row) for row in conn.execute(
        "SELECT * FROM flight_watch_matches WHERE watch_id=?", (watch_id,))}
    alerts = []
    for day, prior in existing.items():
        if day not in available and prior['available']:
            # A missing, stale or partial check is not proof a seat disappeared.
            conn.execute("UPDATE flight_watch_matches SET available=?,valid_until=NULL WHERE id=?",
                         (int(day not in checked), prior['id']))
    for day, until in sorted(available.items()):
        prior = existing.get(day)
        newly = prior is None or not prior['available']
        conn.execute("""
            INSERT INTO flight_watch_matches(watch_id,flight_date,first_seen_at,last_seen_at,available,valid_until)
            VALUES(?,?,?,?,1,?)
            ON CONFLICT(watch_id,flight_date) DO UPDATE SET
              last_seen_at=excluded.last_seen_at,valid_until=excluded.valid_until,available=1,
              notified_at=CASE WHEN available=1 THEN notified_at END,
              notification_error=CASE WHEN available=1 THEN notification_error END
        """, (watch_id, day.isoformat(), now, now, until))
        if newly:
            summary["new_matches"] += 1
        if notify and (newly or not prior['notified_at']):
            alerts.append(day)

    # Overlapping watches of the same airport pair can cover the same date.
    # Share delivery, not evidence. Each watch still has to verify the date.
    route = (endpoint_key(watch['origin']), endpoint_key(watch['destination']))
    if alerts:
        covered = conn.execute("""
            SELECT w.origin,w.destination,m.flight_date,m.notified_at FROM flight_watch_matches m
            JOIN flight_watches w ON w.id=m.watch_id
            WHERE w.enabled=1 AND w.id!=? AND m.available=1 AND m.notified_at IS NOT NULL
              AND m.valid_until>=? AND m.flight_date BETWEEN ? AND ?
        """, (watch_id, flight_eligibility.now_utc().timestamp(), alerts[0].isoformat(), alerts[-1].isoformat()))
        for prior in covered:
            if route == (endpoint_key(prior['origin']), endpoint_key(prior['destination'])):
                stamp = prior['notified_at']
                attempts[route, date.fromisoformat(prior['flight_date'])] = (stamp, stamp, None)
    pending = [d for d in alerts if (route, d) not in attempts]
    groups = [pending] if watch['any_date'] else [[d] for d in pending]
    for group in groups:
        cutoff = flight_eligibility.now_utc().timestamp()
        days = [d for d in group if available[d] >= cutoff]
        if not days:
            continue
        if watch['any_date']:
            sent, detail = send_route_dates_notification(watch['origin'], watch['destination'], days, watch_id)
        else:
            sent, detail = send_termux_notification(watch['origin'], watch['destination'], days[0], watch_id)
        summary["notifications" if sent else "notification_failures"] += 1
        for day in days:
            attempts[route, day] = (now if sent else None, now, None if sent else detail[:500])
    conn.executemany("""UPDATE flight_watch_matches SET notified_at=?,notification_attempted_at=?,
                        notification_error=? WHERE watch_id=? AND flight_date=?""",
                     [(*attempts[route, day], watch_id, day.isoformat())
                      for day in alerts if (route, day) in attempts])
    message = None if available or checked else "Waiting for a recent check inside the booking window."
    conn.execute("UPDATE flight_watches SET last_checked_at=?,last_error=? WHERE id=?", (now, message, watch_id))


def check_watches(scan_db: Optional[ScanCacheDB] = None, notify: bool = True, path: Optional[str] = None) -> Dict[str, Any]:
    scan_db = scan_db or ScanCacheDB()
    path = init_watch_db(path)
    summary = dict(checked=0, new_matches=0, notifications=0, notification_failures=0, uncovered=0, errors=0)
    attempts = {}
    with _connect(path) as conn:
        watches = [dict(r) for r in conn.execute(
            "SELECT * FROM flight_watches WHERE enabled=1 AND (any_date=1 OR date_to>=?) ORDER BY any_date DESC,id",
            (date.today().isoformat(),))]
    for watch in watches:
        summary["checked"] += 1
        try:
            available, checked = _watch_evidence(scan_db, watch)
            with _connect(path) as conn:
                _record_watch(conn, watch, available, checked, notify, summary, attempts)
            continue
        except WatchRouteNotCovered as exc:
            summary["uncovered"] += 1
            message = f"Not covered by latest scan: {exc}"
        except Exception as exc:
            summary["errors"] += 1
            message = f"{type(exc).__name__}: {exc}"
        with _connect(path) as conn:
            conn.execute("UPDATE flight_watch_matches SET valid_until=NULL WHERE watch_id=?", (watch['id'],))
            conn.execute("UPDATE flight_watches SET last_checked_at=?,last_error=? WHERE id=?",
                         (_now(), message[:500], watch["id"]))
    try:
        from trip_alerts import check_trip_alerts
        check_trip_alerts(scan_db, load_scope(), notify, _run_notification, summary)
    except (OSError, sqlite3.Error, TypeError, ValueError, KeyError):
        summary['errors'] += 1
    return summary


def watch_city_options(scan_db: Optional[ScanCacheDB] = None) -> List[str]:
    """Offer valid airports even when the next scan has yet to cover the route."""
    return list(_WATCH_CHOICES)
