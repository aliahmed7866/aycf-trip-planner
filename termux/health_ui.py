"""Termux-only Flask health/status console for AYCF."""

from __future__ import annotations

import hmac
import json
import os
import re
import subprocess
import sys
import time
import math
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from flask import Blueprint, Response, abort, flash, jsonify, redirect, render_template, request, send_file, session, url_for

from diagnostic_text import redact_text
from termux.auth_recovery import recovery_status
from termux.diagnostic_downloads import LOG_FILES, log_export, make_bundle

ROOT = Path(__file__).resolve().parent.parent
STATE_DIR = Path(os.environ.get("AYCF_STATE_DIR", str(Path.home() / ".local/share/aycf")))
LOG_DIR = STATE_DIR / "logs"

bp = Blueprint("system_health", __name__)


def _json_file(name: str) -> dict:
    try:
        value = json.loads((STATE_DIR / name).read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}


def _csrf_ok() -> bool:
    expected = str(session.get("csrf_token") or "")
    supplied = str(request.form.get("csrf_token") or request.headers.get("X-CSRF-Token") or "")
    return bool(expected and supplied and hmac.compare_digest(expected, supplied))


def _age(ts) -> int | None:
    try:
        return max(0, int(time.time()) - int(ts))
    except (TypeError, ValueError):
        return None


def _tail_log(name: str, lines: int = 60) -> dict:
    path = LOG_DIR / name
    if not path.exists():
        return {"name": name, "exists": False, "updated_at": None, "age": None, "lines": []}
    try:
        if path.is_symlink() or not path.is_file():
            raise OSError('Not a regular log')
        with path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            start = max(0, handle.tell() - 64 * 1024)
            handle.seek(start)
            data = handle.read(64 * 1024)
            if start:
                data = data.partition(b"\n")[2]  # Drop the partial first line.
            text = redact_text(data.decode("utf-8", errors="replace")).splitlines()[-max(1, min(200, lines)):]
        updated = int(path.stat().st_mtime)
        return {
            "name": name,
            "exists": True,
            "updated_at": updated,
            "age": _age(updated),
            "lines": [line.rstrip("\n") for line in text],
        }
    except Exception as exc:
        return {"name": name, "exists": True, "updated_at": None, "age": None, "lines": [f"Unable to read log: {exc}"]}


def _current_logs() -> dict:
    return {key: _tail_log(name) for key, name in LOG_FILES.items()}


def _shared_rate_limit_status() -> dict:
    """Read the local request budget; a status refresh never contacts Wizz."""
    try:
        from wizz_rate_limit import rate_limit_status, request_budget_status
        return {**rate_limit_status(), "request_budget": request_budget_status()}
    except (ImportError, OSError, ValueError, TypeError, sqlite3.Error):
        return {}


def _retry_timestamp(value) -> float:
    try:
        if isinstance(value, str) and 'T' in value:
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
            timestamp = parsed.replace(tzinfo=timezone.utc).timestamp() if parsed.tzinfo is None else parsed.timestamp()
        else:
            timestamp = float(value)
        return timestamp if math.isfinite(timestamp) and timestamp > 0 else 0
    except (ValueError, TypeError, OverflowError):
        return 0


def _utc_label(timestamp: float) -> str:
    try:
        return datetime.fromtimestamp(timestamp, timezone.utc).strftime('%d %b %Y, %H:%M:%S UTC') if timestamp else ''
    except (ValueError, OverflowError, OSError):
        return ''


def _limit_history(shared: dict, blocked: bool, notice: bool) -> dict:
    """Use the recorded response time, never a later supervisor wake or retry deadline."""
    event = shared.get('last_limit')
    if not isinstance(event, dict):
        event = {}
    observed = _utc_label(_retry_timestamp(event.get('observed_at'))) or _utc_label(
        _retry_timestamp(shared.get('last_rate_limit_at')))
    if not (observed or event or notice):
        return {}
    operation = {'availability': 'Flight search', 'session': 'Session check', 'stations': 'Airport lookup',
                 'catalogue': 'Route catalogue', 'authentication': 'Sign-in'}.get(event.get('operation'))
    facts = []
    if operation:
        facts.append(operation)
    count = event.get('requests_60s')
    if isinstance(count, int) and count >= 0:
        facts.append(f"{count} request{'s' if count != 1 else ''} in the preceding minute")
    if event.get('retry_after_kind') == 'missing':
        facts.append('Wizz gave no retry time')
    wait = _retry_timestamp(event.get('effective_wait_seconds'))
    if wait:
        duration = f'{wait / 60:g} min' if wait % 60 == 0 else f'{math.ceil(wait)}s'
        source = {'policy': 'set by AYCF', 'server': 'requested by Wizz'}.get(event.get('deadline_source'), '')
        facts.append(f'{duration} cooldown {source}'.strip())
    return {'observed': observed or 'Time unavailable', 'facts': ' · '.join(facts),
            'status': 'Active cooldown' if blocked else 'History · no active cooldown'}


def service_retry_summary(scan: dict, supervisor: dict) -> dict:
    """A retry timestamp is an earliest start, not a scheduled alarm."""
    if scan.get('state') != 'service_unavailable':
        return {}
    # Older workers only saved the HTTP status in the scan message.
    error = re.search(r'\bHTTP (5\d\d)\b', str(scan.get('message', '')))
    code = str(scan.get('http_status') or (error.group(1) if error else ''))
    reason = (f'Wizz returned a server error (HTTP {code}) during the scan.'
              if re.fullmatch(r'5\d\d', code) else 'Wizz could not verify some searches.')
    deadline = _retry_timestamp(scan.get('retry_at_epoch')) or _retry_timestamp(scan.get('retry_at'))
    if not deadline and supervisor.get('state') == 'scan_retry_pending':
        deadline = _retry_timestamp(supervisor.get('retry_at'))
    when = _utc_label(deadline)
    due = bool(when and deadline <= time.time())
    if due:
        schedule = f'Ready to retry since {when}. Waiting for the next scheduled wake.'
    elif when:
        schedule = f'AYCF can retry on the first scheduled wake at or after {when}.'
    else:
        schedule = 'AYCF will check again on the next scheduled wake.'
    return {'reason': reason, 'schedule': schedule, 'due': due}


def rate_limit_summary(scan=None, supervisor=None, now=None) -> dict:
    """Describe saved 429 state without changing the session or request budget."""
    if scan is None:
        from termux.run_state import read_status
        scan = read_status()
    supervisor = _json_file('supervisor-status.json') if supervisor is None else supervisor
    shared = _shared_rate_limit_status()
    current = time.time() if now is None else float(now)
    records = [scan, supervisor]
    # A completed/new scan supersedes an older supervisor pause message.
    if (scan.get('state') and scan.get('state') != 'rate_limited' and
            _retry_timestamp(scan.get('updated_at')) >= _retry_timestamp(supervisor.get('updated_at'))):
        records = [scan]
    records = [row for row in records if row.get('state') == 'rate_limited' or str(row.get('http_status')) == '429']
    deadlines = [_retry_timestamp(row.get(key)) for row in records + [shared]
                 for key in ('cooldown_until', 'retry_at')]
    deadline = max(deadlines, default=0)
    blocked = deadline > current or bool(shared.get('blocked') and not deadline)
    notice = blocked or (bool(records) and scan.get('state') != 'service_unavailable')
    intervals = []
    for row in records + [shared]:
        try:
            interval = float(row.get('effective_request_interval', 0))
            if math.isfinite(interval) and interval > 0:
                intervals.append(interval)
        except (ValueError, TypeError):
            pass
    interval = max(intervals, default=0)
    try:
        effective = float(shared.get('effective_request_interval', 0))
        if math.isfinite(effective) and effective > 0:
            interval = effective
    except (ValueError, TypeError):
        pass
    try:
        retry_at = datetime.fromtimestamp(deadline, timezone.utc).isoformat() if deadline else None
        retry_label = _utc_label(deadline) or None
    except (ValueError, OverflowError, OSError):
        retry_at = retry_label = None
    pacing = f'Resumes more slowly, with at least {interval:g}s between requests.' if interval else 'Resumes with slower request pacing.'
    if blocked:
        label = 'Wizz scan paused'
        when = f'until {retry_label}' if retry_label else 'while the request cooldown is active'
        guidance = f'Wizz returned HTTP 429. AYCF pauses requests {when}. {pacing} Saved flights remain searchable and the encrypted session is retained. Authentication repair does not clear this cooldown.'
    elif notice:
        label = 'Cooldown finished' if deadline else 'Wizz retry pending'
        guidance = ('The Wizz cooldown has finished. Pending checks can resume on the next supervisor wake. ' if deadline else
                    'Wizz reported HTTP 429. The next retry time is not available in the saved status. ')
        guidance += f'{pacing} Saved flights and the encrypted session are retained.'
    else:
        label = guidance = ''
    from wizz_rate_limit import NORMAL_REQUESTS_PER_MINUTE, diagnostic_message
    diagnostic = diagnostic_message(shared.get('last_limit'))
    budget = shared.get('request_budget') or {}
    budget_text = (f"{int(budget.get('requests_60s', 0))} / {int(budget.get('limit_per_minute', NORMAL_REQUESTS_PER_MINUTE))} managed attempts in the last minute · "
                   f"{int(budget.get('requests_15m', 0))} in 15 minutes · {int(budget.get('requests_24h', 0))} in 24 hours.")
    if not budget:
        budget_text = 'Request history is unavailable.'
    if budget.get('wait_seconds', 0) > 0 and not blocked:
        budget_text += f" AYCF will wait up to {math.ceil(budget['wait_seconds'])}s before the next request."
    return {'blocked': blocked, 'notice': notice, 'label': label, 'guidance': guidance,
            'request_budget': budget, 'budget_text': budget_text, 'diagnostic': diagnostic,
            'last_limit': shared.get('last_limit'), 'history': _limit_history(shared, blocked, notice),
            'retry_at': retry_at, 'retry_label': retry_label, 'cooldown_until': deadline or None,
            'effective_request_interval': interval or None,
            'remaining_seconds': max(0, int(deadline - current)) if deadline else None}


def _browser_bridge(supervisor: dict, wizz: dict) -> dict:
    """Summarise the most recent Android Chrome/ADB recovery state without polling ADB on every UI refresh."""
    repair_rc = supervisor.get("last_repair_rc")
    try:
        repair_rc = int(repair_rc) if repair_rc is not None else None
    except (TypeError, ValueError):
        repair_rc = None

    session_age = _age(wizz.get("updated_at"))
    repair_age = _age(supervisor.get("last_repair_attempt_at"))
    newer_session = session_age is not None and repair_age is not None and session_age <= repair_age
    if wizz.get("ok") is True and (supervisor.get("health_ok") is True or newer_session):
        return {
            "state": "not_needed",
            "label": "Browser fallback standby",
            "detail": "The encrypted Wizz session is healthy, so Chrome/ADB is not currently needed.",
            "severity": "neutral",
        }

    if repair_rc == 21:
        return {
            "state": "pairing_lost",
            "label": "Last import unavailable",
            "detail": "Termux could not reach a paired phone. Wireless debugging is only used for a Chrome import.",
            "severity": "warning",
        }
    if repair_rc == 22:
        return {
            "state": "devtools_forward_failed",
            "label": "Chrome bridge unavailable",
            "detail": "ADB is connected, but Chrome DevTools could not be exposed to AYCF.",
            "severity": "warning",
        }
    if repair_rc == 23:
        return {
            "state": "chrome_unavailable",
            "label": "Chrome unavailable",
            "detail": "ADB is connected, but Chrome DevTools did not recover automatically.",
            "severity": "warning",
        }
    if repair_rc == 0 and supervisor.get("health_ok") is True:
        return {
            "state": "ready",
            "label": "Browser fallback ready",
            "detail": "The latest automatic authentication repair completed successfully.",
            "severity": "success",
        }
    return {
        "state": "unknown",
        "label": "Browser fallback unknown",
        "detail": "No recent ADB/browser recovery result is available yet.",
        "severity": "neutral",
    }


def _status_card(record: dict, rate_limit: dict, retry: dict, *, supervisor=False) -> dict:
    """Keep original messages for diagnostics without displaying stale instructions."""
    state = record.get('state')
    if retry and supervisor and state in {'scan_retry_pending', 'rate_limited'}:
        return {'title': 'Scan retry pending', 'message': retry['schedule']}
    if retry and not supervisor:
        return {'title': 'Service unavailable', 'message': retry['reason']}
    if state == 'rate_limited' and not rate_limit['blocked']:
        return {'title': 'Previous rate limit', 'message': 'There is no active Wizz cooldown.'}
    title = state or ('not started' if supervisor else 'idle')
    fallback = 'No supervisor status yet.' if supervisor else 'No scan status yet.'
    return {'title': title.replace('_', ' ').title(), 'message': record.get('message') or fallback}


def _snapshot(include_logs: bool = False) -> dict:
    from termux.run_state import read_status

    from route_directory import directory_status
    scan = read_status()
    wizz = _json_file("wizz-session-status.json")
    supervisor = _json_file("supervisor-status.json")
    rate_limit = rate_limit_summary(scan, supervisor)
    recovery = recovery_status()
    blocked = rate_limit['blocked'] or scan.get('state') in {'request_rejected', 'request_repair_required'}
    if blocked:
        recovery = {}
    retry = {}
    if not blocked and not recovery and supervisor.get('state') not in {'launching_scan', 'scan_busy', 'health_retry_pending'}:
        retry = service_retry_summary(scan, supervisor)
    bridge = _browser_bridge(supervisor, wizz)
    if recovery:
        wizz = dict(wizz, ok=False, state=recovery['reason'], detail=recovery['message'])
        bridge = {'state': 'manual_only', 'label': 'On request only', 'severity': 'neutral',
                  'detail': 'Automatic checks leave Chrome and wireless debugging alone.'}
    if rate_limit['notice']:
        bridge = {'state': 'not_needed', 'label': 'Session retained', 'severity': 'neutral',
                  'detail': 'HTTP 429 is a request limit. Browser authentication repair does not clear the cooldown.'}
    health_ok = bool(supervisor.get("health_ok")) and bool(wizz.get("ok"))
    deferred = scan.get("state") == "partial" and scan.get("deferred_to_window")
    needs_attention = (
        rate_limit['notice']
        or scan.get("state") in {"attention_required", "failed", "auth_failed", "service_unavailable", "wizz_authentication_required", "request_rejected", "request_repair_required", "partial", "interrupted"}
        or supervisor.get("state") in {"attention_required", "repair_failed", "unhealthy", "scan_retry_pending", "request_rejected", "request_repair_required"}
        or (bool(wizz) and not bool(wizz.get("ok")))
        or bridge.get("state") in {"pairing_lost", "devtools_forward_failed", "chrome_unavailable"}
    )
    label = 'All systems operational' if health_ok and not needs_attention else 'Attention required'
    if deferred and health_ok and supervisor.get('state') in {'idle', 'healthy', 'scan_retry_pending'}:
        label = 'Partial scan · search available'
    if recovery:
        label = ('Sign-in paused' if recovery['manual'] else
                 'Checking Wizz' if recovery['reason'] == 'checking' else 'Waiting to retry')
    elif retry:
        label = 'Retry due' if retry['due'] else 'Waiting to retry'
    elif supervisor.get('state') == 'health_retry_pending':
        label = 'Waiting to retry'
    auth_failed = scan.get("state") in {"auth_failed", "wizz_authentication_required"}
    setup = recovery.get("reason") == "missing" or (
        not recovery and not auth_failed and not wizz.get("ok")
        and wizz.get("state") in {None, "missing", "needs_initial_capture"}
        and not supervisor.get("last_health_success_at")
    )
    login_waiting = recovery.get("waiting") and not recovery.get("manual")
    repair = not setup and not blocked and (
        auth_failed or recovery.get("manual") or (not recovery and wizz.get("ok") is False)
    )
    result = {
        "login_recovery": recovery,
        "login_setup": setup,
        "login_repair": bool(repair),
        "login_blocked": blocked or bool(login_waiting) or recovery.get("reason") == "checking",
        "first_scan": bool(wizz.get("ok") and not recovery and not blocked
                           and scan.get("state") in {None, "idle", "not_started"}),
        "directory": directory_status(),
        "ok": health_ok and not needs_attention,
        "status_label": rate_limit['label'] if rate_limit['notice'] and not recovery else label,
        "rate_limit": rate_limit,
        "scan_card": _status_card(scan, rate_limit, retry),
        "supervisor_card": _status_card(supervisor, rate_limit, retry, supervisor=True),
        "guidance": recovery.get('message') or rate_limit['guidance'] or (
            supervisor.get('message') if supervisor.get('state') == 'health_retry_pending' else '') or {
            "request_rejected": "Automatic requests are paused after Wizz rejected a request. Check availability in your normal Wizz browser, then deliberately retry the scan when ready.",
            "request_repair_required": "Automatic requests are paused because the captured request did not verify availability. Recapture a successful availability request in Chrome, then run the scan again.",
            "partial": (scan.get("message") if deferred else
                        "Saved verified flights remain searchable. Some airport checks are still unknown. See the scan details for the next retry."),
            "service_unavailable": (f"{retry['reason']} {retry['schedule']} Saved flights remain searchable."
                                    if retry else "Wizz could not verify some searches. Saved flights are still searchable."),
            "interrupted": "The scan was interrupted. Completed checks are preserved; the supervisor can resume pending work.",
        }.get(scan.get("state"), ""),
        "scan": scan,
        "wizz": wizz,
        "supervisor": supervisor,
        "browser_bridge": bridge,
        "ages": {
            "login_attempt": _age(recovery.get("updated_at")),
            "scan": _age(scan.get("updated_at")),
            "wizz": _age(wizz.get("updated_at")),
            "supervisor": _age(supervisor.get("updated_at")),
            "health": _age(supervisor.get("last_health_at")),
            "health_success": _age(supervisor.get("last_health_success_at")),
            "wake": _age(supervisor.get("last_wake_at")),
        },
    }
    if include_logs:
        result["logs"] = _current_logs()
    return result


def _spawn(label: str, args: list[str], log_name: str, *, allow_local_reset: bool = False) -> None:
    rate_limit = rate_limit_summary()
    if rate_limit['blocked'] and not allow_local_reset:
        flash(rate_limit['guidance'], 'warning')
        return
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with open(LOG_DIR / log_name, "ab", buffering=0) as log:
        subprocess.Popen(
            args, cwd=str(ROOT), env=os.environ.copy(), stdout=log,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
    if allow_local_reset and rate_limit['blocked']:
        flash("Reset requested. Wizz requests stay paused until the cooldown ends.", "info")
    else:
        flash(f"{label} started. This page will update automatically.", "info")


@bp.get("/system")
def page():
    return render_template("system_health.html", health=_snapshot(include_logs=True),
                           local_login=_local_login()), 200, {"Cache-Control": "no-store",
                                                             "X-Frame-Options": "DENY"}


@bp.get("/system/status.json")
def status_json():
    include_logs = request.args.get("logs") == "1"
    return jsonify(_snapshot(include_logs=include_logs)), 200, {"Cache-Control": "no-store"}


@bp.get("/system/logs/<key>/download")
def download_log(key):
    if key not in LOG_FILES:
        abort(404)
    metadata, text = log_export(LOG_DIR, key)
    if not metadata['exists']:
        abort(404, description='This log is missing or unreadable.')
    return Response(text, mimetype='text/plain', headers={
        'Content-Disposition': f'attachment; filename="aycf-{key}.log.txt"',
        'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff'})


@bp.get("/system/diagnostics/download")
def download_diagnostics():
    from wizz_rate_limit import rate_limit_events
    try:
        events = rate_limit_events()
    except (OSError, sqlite3.Error):
        events = []
    bundle = make_bundle(LOG_DIR, ROOT, _shared_rate_limit_status(), events)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')
    response = send_file(bundle, mimetype='application/zip', as_attachment=True,
                         download_name=f'aycf-diagnostics-{stamp}.zip', max_age=0)
    response.headers['Cache-Control'] = 'no-store'
    response.headers['X-Content-Type-Options'] = 'nosniff'
    return response


@bp.post("/system/run-scan")
def run_scan():
    if not _csrf_ok():
        flash("Your form expired. Please try again.", "warning")
        return redirect(url_for("system_health.page"))
    env_python = sys.executable
    _spawn(
        "AYCF scan",
        [env_python, str(ROOT / "termux" / "runtime.py"), "morning"],
        "manual-morning.log",
    )
    return redirect(url_for("system_health.page"))


@bp.post("/system/fresh-scan")
def fresh_scan():
    if not _csrf_ok():
        flash("Your form expired. Please try again.", "warning")
        return redirect(url_for("system_health.page"))
    _spawn(
        "Resume pending AYCF checks",
        [sys.executable, str(ROOT / "termux" / "runtime.py"), "pending"],
        "manual-morning.log",
        allow_local_reset=True,
    )
    return redirect(url_for("system_health.page"))


def _local_login():
    from app import _is_loopback_host
    from urllib.parse import urlsplit
    try:
        return (_is_loopback_host(os.environ.get('AYCF_BIND_HOST', '127.0.0.1'))
                and _is_loopback_host(request.remote_addr)
                and _is_loopback_host(urlsplit(request.host_url).hostname)
                and request.headers.get('Origin', request.host_url.rstrip('/')) == request.host_url.rstrip('/')
                and request.headers.get('Sec-Fetch-Site', 'same-origin') in {'same-origin', 'none'})
    except ValueError:
        return False


@bp.post("/system/start-hub")
def start_hub():
    if not _local_login() or not _csrf_ok():
        abort(403)
    from termux.ensure_admin import ensure
    ok, detail = ensure()
    if ok:
        return redirect(f"http://127.0.0.1:{int(os.environ.get('AYCF_ADMIN_PORT', '8079'))}/", code=303)
    flash(detail, "warning")
    return redirect(url_for("system_health.page"), code=303)


@bp.post("/system/repair-auth")
def repair_auth():
    if not _csrf_ok():
        flash("Your form expired. Please try again.", "warning")
        return redirect(url_for("system_health.page"))
    command = request.form.get('action', 'repair')
    if command not in {'repair', 'browser', 'verify-login'}:
        abort(400)
    if command != 'repair' and not _local_login():
        abort(403)
    snapshot = _snapshot()
    if snapshot['login_blocked']:
        flash(snapshot['guidance'] or 'A session check is already in progress.', 'warning')
    elif command == 'verify-login':
        username = request.form.get('username', '').strip()
        password = request.form.get('password', '')
        if not username or not password or len(username) > 320 or len(password) > 512:
            flash('Enter your Wizz email and password.', 'warning')
        else:
            payload = json.dumps({'username': username, 'password': password}, ensure_ascii=False).encode()
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            try:
                with (LOG_DIR / 'auth-repair.log').open('ab', buffering=0) as log:
                    child = subprocess.Popen(
                        [sys.executable, str(ROOT / 'termux/runtime.py'), command],
                        cwd=str(ROOT), env=os.environ.copy(), stdin=subprocess.PIPE,
                        stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                    with child.stdin as pipe:
                        pipe.write(payload)
                flash('Checking flight access. Your login will only be replaced after verification.', 'info')
            except OSError:
                flash('Could not start the login check. Try again once the current scan finishes.', 'warning')
    else:
        _spawn("Chrome session import" if command == 'browser' else "Wizz authentication repair",
               [sys.executable, str(ROOT / "termux/runtime.py"), command], "auth-repair.log")
    return redirect(url_for("system_health.page", _anchor="wizz-login"))


@bp.post("/system/check-now")
def check_now():
    if not _csrf_ok():
        flash("Your form expired. Please try again.", "warning")
        return redirect(url_for("system_health.page"))
    _spawn(
        "Supervisor health check",
        [sys.executable, str(ROOT / "termux" / "supervisor.py")],
        "supervisor.log",
    )
    return redirect(url_for("system_health.page"))


@bp.post("/system/full-rescan")
def full_rescan():
    if not _csrf_ok() or request.form.get("confirm_full_rescan") != "yes":
        flash("Confirm the full rescan before repeating verified checks.", "warning")
        return redirect(url_for("system_health.page"))
    _spawn("Full AYCF rescan", [sys.executable, str(ROOT / "termux" / "runtime.py"), "fresh"],
           "manual-morning.log", allow_local_reset=True)
    return redirect(url_for("system_health.page"))
