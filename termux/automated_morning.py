"""Run the tiered morning scan with on-demand Wizz session renewal."""

import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from cache_db import ScanCacheDB
from route_history import snapshot_latest_run, snapshot_partial_run
from scan_service_errors import ServicePause
from scanner import WizzIntegrationChanged, WizzSessionExpired, WizzRequestRejected
from wizz_rate_limit import WizzRateLimited, check_cooldown, rate_limit_status, record_rate_limit, rate_limit_message
from stability_cache import refresh_stability_cache
import tiered_morning
from termux.run_state import (single_scan_lock, write_status, read_status,
                             automatic_scan_completed_today, request_manual_scan)
from termux.auth_recovery import guarded_repair, recovery_status, refresh_timeout, server_session_recovery_due
from watch_service import check_watches
from scan_observability import log as print, observed_scan

ROOT = Path(__file__).resolve().parent.parent
REFRESH = ROOT / "termux" / "auto-refresh-wizz.sh"


def _refresh(reason: str) -> bool:
    if os.environ.get("AYCF_AUTO_REFRESH_WIZZ_SESSION", "true").lower() != "true":
        return False
    def renew():
        write_status("renewing_auth", reason)
        print(f"[AYCF] Automatic Wizz session refresh: {reason}", flush=True)
        return subprocess.run(["bash", str(REFRESH)], cwd=str(ROOT), env=os.environ.copy(),
                              timeout=refresh_timeout(), check=False).returncode

    rc = guarded_repair(renew)
    if rc == 0:
        write_status("running", "Wizz session ready. Continuing scan.")
        return True
    if read_status().get('state') in {'request_rejected', 'rate_limited'}:
        return False
    print(f"[AYCF] Automatic Wizz refresh was not available (exit {rc}).", flush=True)
    write_status("auth_failed", f"Automatic Wizz renewal exited {rc}.", refresh_exit_code=rc)
    return False


def _is_server_error(exc: requests.HTTPError) -> bool:
    from scan_service_errors import is_service_error
    return is_service_error(exc)


def _refresh_after_server_failures(*, consecutive_500=False) -> bool:
    """Try only validated direct renewal; ambiguous 500s never launch Chrome."""
    check_cooldown()
    if recovery_status().get("waiting") or not server_session_recovery_due(consecutive_500=consecutive_500):
        return False
    print('[AYCF] Repeated HTTP 500 errors. Checking saved access before any sign-in.', flush=True)
    write_status('renewing_auth', 'Checking saved access after repeated server errors.')
    rc = guarded_repair(lambda: subprocess.run(
        [sys.executable, str(ROOT / 'termux' / 'refresh_wizz_direct.py')],
        cwd=str(ROOT), env={**os.environ, 'AYCF_CHECK_SAVED_FIRST': 'wallet' if consecutive_500 else 'outage'},
        timeout=refresh_timeout(), check=False,
    ).returncode)
    check_cooldown()
    if rc in (18, 19):
        label = 'Wizz accepted the saved session' if rc == 18 else 'Wallet check inconclusive'
        print(f'[AYCF] {label}. Keeping the server pause without signing in.', flush=True)
        return False
    if rc == 6:
        raise WizzRateLimited(status=rate_limit_status())
    if rc == 5:
        raise WizzRequestRejected('Wizz rejected direct session recovery with HTTP 418; requests paused.')
    if rc != 0:
        print(f'[AYCF] Direct session recovery did not validate (exit {rc}); retaining outage backoff.', flush=True)
        return False
    write_status('running', 'Fresh Wizz session validated; resuming unfinished checks.')
    return True


def _is_session_expiry(exc: BaseException) -> bool:
    if isinstance(exc, WizzSessionExpired):
        return True
    if not isinstance(exc, WizzIntegrationChanged):
        return False
    text = str(exc).casefold()
    return "session" in text and "expired" in text


def _renewal_required(reason: str) -> dict:
    status = read_status()
    if status.get('state') == 'rate_limited':
        return _rate_limited(WizzRateLimited(status=rate_limit_status()))
    if status.get('state') == 'request_rejected':
        return {'ok': False, 'state': 'request_rejected', 'scan_performed': False,
                'http_status': 418, 'message': status.get('message', reason)}
    recovery = recovery_status()
    if recovery and not recovery['manual']:
        return _service_unavailable('Session check interrupted.', retry_epoch=recovery['retry_at'])
    message = recovery.get('message') or "Wizz sign-in needs attention. Scan progress is preserved."
    print(f"[AYCF] {message}", flush=True)
    write_status("attention_required", message, scan_performed=False)
    return {"ok": False, "state": "wizz_authentication_required", "scan_performed": False, "message": message}


def _retry_details(*, repeated=0) -> dict:
    try:
        delay = max(300, min(21600, int(os.environ.get('AYCF_SCAN_RETRY_SECONDS', '900'))))
    except ValueError:
        delay = 900
    delay = min(21600, delay * (2 ** repeated))
    retry_at_epoch = int(time.time()) + delay
    retry_at = datetime.fromtimestamp(retry_at_epoch, timezone.utc).isoformat()
    return {'retry_at': retry_at, 'retry_at_epoch': retry_at_epoch}


def _partial_retry(result, repeated):
    retry = _retry_details(repeated=repeated)
    if not result.get('pending_airports'):
        return retry
    now = datetime.fromtimestamp(time.time(), timezone.utc)
    due = datetime.fromtimestamp(retry['retry_at_epoch'], timezone.utc)
    # One ordinary retry for a small gap. If no airport recovered, stop for
    # this publication. A retry crossing midnight would expire the entire
    # daily ledger and launch a full scan of yesterday's PDF.
    if result.get('stalled_routes') or due.date() > now.date():
        from termux.supervisor import next_publication_window
        window = next_publication_window(result['publication_day'], now)
        if window is not None:
            return {'retry_at': window.isoformat(), 'retry_at_epoch': int(window.timestamp()),
                    'deferred_to_window': True}
    return retry


def _service_unavailable(reason: str, *, retry_epoch=None, http_status=None) -> dict:
    retry = _retry_details()
    if retry_epoch:
        retry = {'retry_at_epoch': retry_epoch,
                 'retry_at': datetime.fromtimestamp(retry_epoch, timezone.utc).isoformat()}
    retry_at = retry['retry_at']
    message = f"Wizz service is temporarily unavailable; scan progress preserved. Retry after {retry_at} on the next supervisor wake. {reason}".strip()
    print(f"[AYCF] {message}", flush=True)
    performed = bool(read_status().get('progress', {}).get('live_requests'))
    details = {'scan_performed': performed, **retry}
    if http_status is not None:
        details['http_status'] = http_status
    write_status("service_unavailable", message, **details)
    return {"ok": False, "state": "wizz_service_unavailable", "message": message, **details}


def _max_auth_recoveries() -> int:
    try:
        value = int(os.environ.get("AYCF_MAX_AUTH_RECOVERIES_PER_SCAN", "3"))
    except ValueError:
        value = 3
    return max(1, min(8, value))


def _rate_limited(exc, *, scan_performed=False):
    status = getattr(exc, 'status', None) or rate_limit_status()
    if not status.get('blocked'):
        # Compatibility with callers raising the old, metadata-free exception.
        # A normal blocked check reuses its deadline without extending it.
        status = record_rate_limit(0)
    message = rate_limit_message(status)
    details = {key: status[key] for key in ('cooldown_until', 'retry_at', 'effective_request_interval')}
    write_status('rate_limited', message, scan_performed=scan_performed, http_status=429, resume_scan=True, **details)
    print(f'[AYCF] {message}', flush=True)
    return {'ok': False, 'state': 'rate_limited', 'message': message,
            'scan_performed': scan_performed, 'http_status': 429, **details}


def _run_once(force: bool, *, locked_db=None, before_scan=None):
    recoveries = 0
    server_recovery_attempted = False
    max_recoveries = _max_auth_recoveries()

    def reset_after_preflight():
        nonlocal before_scan
        before_scan()
        # Authentication recovery after this point resumes the same run.
        # Do not force another live probe for an already verified airport.
        before_scan = None

    while True:
        try:
            if locked_db is not None:
                check_cooldown()
                result = tiered_morning._run_locked(locked_db, force=force, **({'before_scan': reset_after_preflight} if before_scan else {}))
            else:
                result = tiered_morning.run(force=force)
            if isinstance(result, dict) and result.get('ok') and result.get('state') != 'already_running':
                server_session_recovery_due(success=True)
            return result
        except WizzRateLimited as exc:
            return _rate_limited(exc, scan_performed=True)
        except WizzRequestRejected as exc:
            message = str(exc)
            write_status("request_rejected", message, scan_performed=False, http_status=418)
            print(f"[AYCF] {message}", flush=True)
            return {"ok": False, "state": "request_rejected", "message": message,
                    "scan_performed": False, "http_status": 418}
        except (WizzSessionExpired, WizzIntegrationChanged) as exc:
            if not _is_session_expiry(exc):
                return {'ok': False, 'state': 'request_repair_required', 'reason': str(exc),
                        'scan_performed': bool(read_status().get('progress', {}).get('live_requests'))}
            if recoveries >= max_recoveries:
                return _renewal_required(f"Wizz session expired again after {recoveries} automatic renewal(s): {exc}")
            recoveries += 1
            if not _refresh(f"Wizz session expired during scan; preserving completed checks and resuming ({recoveries}/{max_recoveries})"):
                return _renewal_required(str(exc))
            print(f"[AYCF] Wizz session renewed; resuming preserved scan progress ({recoveries}/{max_recoveries}).", flush=True)
            if read_status().get('progress'):
                force = False
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            return _service_unavailable('Connection interrupted while fetching data. Saved flights are unchanged.')
        except requests.HTTPError as exc:
            if not _is_server_error(exc):
                raise
            # Only a streak of three distinct HTTP 500 checks qualifies for
            # an early wallet probe. A 500 alone cannot establish expiry.
            if (exc.response.status_code == 500 and not server_recovery_attempted
                    and recoveries < max_recoveries):
                server_recovery_attempted = True
                try:
                    renewed = _refresh_after_server_failures(
                        consecutive_500=isinstance(exc, ServicePause) and exc.consecutive_500)
                except WizzRateLimited as limited:
                    return _rate_limited(limited, scan_performed=True)
                except WizzRequestRejected as rejected:
                    write_status('request_rejected', str(rejected), scan_performed=False, http_status=418)
                    return {'ok': False, 'state': 'request_rejected', 'message': str(rejected),
                            'scan_performed': False, 'http_status': 418}
                if renewed:
                    recoveries += 1
                    force = False
                    print('[AYCF] Direct session recovery validated; automatically resuming preserved scan progress.', flush=True)
                    continue
            return _service_unavailable(str(exc), http_status=exc.response.status_code)


def _snapshot_history_after_scan(partial_run_id=None):
    try:
        db = ScanCacheDB()
        summary = snapshot_latest_run(db) if partial_run_id is None else snapshot_partial_run(db, partial_run_id)
        print(f"[AYCF] Route history: {summary}", flush=True)
        return summary
    except Exception as exc:
        print(f"[AYCF] Route history snapshot failed safely: {type(exc).__name__}: {exc}", flush=True)
        return {"ok": False, "error": str(exc)}


def _refresh_stability_after_scan():
    try:
        summary = refresh_stability_cache()
        print(f"[AYCF] Stability cache: {summary['rows']} routes materialized at {summary['generated_at']}", flush=True)
        return summary
    except Exception as exc:
        # Analytics must never cause a successful live scan to fail.
        print(f"[AYCF] Stability cache refresh failed safely: {type(exc).__name__}: {exc}", flush=True)
        return {"ok": False, "error": str(exc)}


def _check_watches_after_scan():
    try:
        summary = check_watches(ScanCacheDB(), notify=True)
        print(f"[AYCF] Watches: checked {summary['checked']} | new {summary['new_matches']} | notifications {summary['notifications']} | uncovered {summary.get('uncovered', 0)} | errors {summary['errors']}", flush=True)
        return summary
    except Exception as exc:
        print(f"[AYCF] Watch check failed safely: {type(exc).__name__}: {exc}", flush=True)
        return {"checked": 0, "new_matches": 0, "notifications": 0, "errors": 1}


def _check_feeders_after_scan(result):
    """Fare collection is optional maintenance and cannot fail a Wizz scan."""
    if not isinstance(result, dict) or not result.get('pdf_run_id'):
        return
    try:
        from termux.feeder_refresh import run as refresh_feeders
        summary = refresh_feeders(scan_lock_owned=True, expected_run_id=result['pdf_run_id'])
        result['feeders'] = summary
        print(f"[AYCF] Manchester fares · {len(summary.get('checked_dates', []))} of "
              f"{len(summary.get('dates', []))} days checked · {summary.get('connections', 0)} connections "
              f"· {summary.get('state', 'unknown')}", flush=True)
    except Exception:
        result['feeders'] = {'state': 'error', 'message': 'Fare checks deferred; AYCF scan results are preserved.'}


def run(force: bool = False):
    with single_scan_lock() as acquired:
        if not acquired:
            message = "A scan is already running; duplicate launch ignored."
            print(f"[AYCF] {message}", flush=True)
            return {"ok": True, "state": "already_running", "scan_performed": False, "message": message}

        if force:
            request_manual_scan()
        status = read_status()
        if (not force and status.get('state') == 'partial' and status.get('deferred_to_window')
                and time.time() < status.get('retry_at_epoch', 0)):
            return {'ok': True, 'skipped': True, 'state': 'deferred',
                    'scan_performed': False, 'reason': status.get('message', '')}
        if (not force and not status.get('fresh_reset_pending') and
                not status.get('fresh_pending') and automatic_scan_completed_today(status)):
            message = 'A scan already completed today (UTC); next automatic scan is tomorrow. Manual reruns remain available.'
            print(f'[AYCF] {message}', flush=True)
            return {'ok': True, 'skipped': True, 'state': 'already_current',
                    'scan_performed': False, 'reason': message}

        if status.get('fresh_reset_pending'):
            db = ScanCacheDB()
            with db.scan_lock() as db_free:
                if not db_free:
                    return {"ok": True, "state": "already_running", "scan_performed": False}
                from termux.fresh_scan import _run_preflight_reset
                return _run_preflight_reset(db)
        return _run_with_lock(force=force)


@observed_scan
def _run_with_lock(force=False, *, locked_db=None, before_scan=None):
    """Run while the caller owns the process lock (and optionally the DB lock)."""
    try:
        check_cooldown()
    except WizzRateLimited as exc:
        return _rate_limited(exc)
    previous_status = read_status()
    write_status("running", "Preparing AYCF scan.", force=bool(force))
    try:
        options = {'locked_db': locked_db} if locked_db is not None else {}
        if before_scan:
            options['before_scan'] = before_scan
        result = _run_once(force=force, **options)
    except Exception as exc:
        write_status("failed", str(exc), error_type=type(exc).__name__)
        raise

    if isinstance(result, dict) and result.get("state") in {
        "wizz_authentication_required",
        "wizz_service_unavailable",
        "request_rejected",
        "rate_limited",
    }:
        return result

    if isinstance(result, dict) and result.get("state") == "request_repair_required":
        write_status("request_repair_required", result["reason"], scan_performed=result.get("scan_performed", False))
        print(f"[AYCF] {result['reason']}", flush=True)
        return result

    if isinstance(result, dict) and result.get("state") == "partial":
        if result.get("scan_run_id") is not None:
            result["history"] = _snapshot_history_after_scan(result["scan_run_id"])
        repeated = 0
        if (not force and not before_scan and previous_status.get("state") == "partial"
                and result.get("pdf_run_id")
                and previous_status.get("pdf_run_id") == result["pdf_run_id"]
                and previous_status.get("unknown_checks") == result["unknown_checks"]
                and result.get("route_day_checks") == 0
                and previous_status.get("updated_at", 0) >= int(time.time()) - 86400):
            repeated = min(3, previous_status.get("repeated_partial_retries", 0) + 1)
        result.update(_partial_retry(result, repeated))
        result["repeated_partial_retries"] = repeated
        if result.get('deferred_to_window'):
            when = datetime.fromtimestamp(result['retry_at_epoch'], timezone.utc).strftime('%d %b, %H:%M UTC')
            message = f"{result['reason']} Next automatic scan from {when}. You can retry manually sooner."
        else:
            message = f"{result['reason']} Retry after {result['retry_at']} on the next supervisor wake."
        write_status("partial", message, scan_performed=True, unknown_checks=result["unknown_checks"],
                     retry_at=result['retry_at'], retry_at_epoch=result['retry_at_epoch'],
                     repeated_partial_retries=repeated,
                     **{key: result[key] for key in ("pdf_run_id", "flights_found", "resumed_checks",
                         "airport_verified", "airport_unknown", "pending_airports", "deferred_to_window",
                         "progress") if key in result})
        _check_feeders_after_scan(result)
        return result

    if isinstance(result, dict) and (result.get("state") == "already_running" or
            (result.get("skipped") and "already running" in result.get("reason", "").lower())):
        write_status("already_running", "A scan is already running; this launch did not complete a scan.", scan_performed=False)
        return result
    if isinstance(result, dict) and (result.get("ok") is False or
            (result.get("skipped") and result.get("state") != "already_current" and
             "already scanned" not in result.get("reason", "").lower())):
        write_status("failed", result.get("reason", "Scan did not complete."), scan_performed=False)
        return result

    history_summary = _snapshot_history_after_scan()
    stability_summary = _refresh_stability_after_scan()
    watch_summary = _check_watches_after_scan()
    _check_feeders_after_scan(result)
    if isinstance(result, dict):
        result["history"] = history_summary
        result["stability_cache"] = stability_summary
        result["watches"] = watch_summary
    scan_performed = True
    if isinstance(result, dict):
        scan_performed = bool(result.get("scan_performed", not result.get("skipped", False)))
    write_status(
        "complete",
        "AYCF scan completed successfully." if scan_performed else "AYCF scan was already current; maintenance checks completed.",
        scan_performed=scan_performed,
        watches=watch_summary,
        history=history_summary,
        stability_cache=stability_summary,
        **{key: result[key] for key in ('pdf_run_id', 'scope_id', 'progress', 'refresh_policy', 'directory') if isinstance(result, dict) and key in result},
    )
    return result
