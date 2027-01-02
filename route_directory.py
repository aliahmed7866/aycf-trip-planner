"""Directed airport routes captured from the authenticated Multipass route menu.

This narrows PDF-backed requests; it never supplies AYCF availability.
"""
import json
import hashlib
import os
import re
import time
from pathlib import Path

# Route topology is structural data, not a short-lived authentication token.
# A successful capture remains usable until another successful capture replaces
# it.  Scheduled maintenance may refresh it, but age or a failed refresh must
# never make the scanner fall back to speculative airport pairs.
REFRESH_AFTER_SECONDS = 30 * 86400
REFRESH_RETRY_SECONDS = 86400


def directory_path():
    return Path(os.environ.get('AYCF_CONFIG_DIR', str(Path.home() / '.config/aycf'))) / 'airport_routes.json'


def _code(station):
    if not isinstance(station, dict):
        return None
    value = str(station.get('iata') or station.get('iataCode') or station.get('id') or '').upper()
    return value if re.fullmatch('[A-Z]{3}', value) else None


def parse_directory(rows):
    routes, invalid = {}, set()
    if not isinstance(rows, list):
        return routes
    for row in rows:
        if not isinstance(row, dict):
            continue
        origin = _code(row.get('departureStation'))
        arrivals = row.get('arrivalStations')
        if not origin:
            continue
        # Missing/empty/lazy-loaded rows cannot establish excluded destinations.
        if not isinstance(arrivals, list) or not arrivals or any(_code(s) is None for s in arrivals):
            invalid.add(origin)
            continue
        routes.setdefault(origin, set()).update(_code(s) for s in arrivals if _code(s) != origin)
    return {a: sorted(bs) for a, bs in sorted(routes.items()) if a not in invalid and bs}


def _fingerprint(routes):
    raw = json.dumps(routes, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def save_directory(rows):
    return _save_routes(parse_directory(rows))


def _save_routes(routes, captured_at=None):
    from termux.wizz_runtime import write_runtime
    if not routes:
        return False
    now = captured_at or int(time.time())
    previous = load_directory()
    fingerprint = _fingerprint(routes)
    unchanged = previous.get('fingerprint') == fingerprint or previous.get('routes') == routes
    write_runtime(directory_path(), {
        'source': 'Multipass CVO.routes',
        'captured_at': now,
        'first_captured_at': previous.get('first_captured_at', previous.get('captured_at', now)),
        'fingerprint': fingerprint,
        'revision': int(previous.get('revision', 1 if previous else 0)) + (0 if unchanged else 1),
        'routes': routes,
    })
    return True


def _valid_routes(routes):
    def valid(code):
        return isinstance(code, str) and re.fullmatch('[A-Z]{3}', code)

    return isinstance(routes, dict) and bool(routes) and all(
        valid(a) and isinstance(bs, list) and bs and all(valid(b) for b in bs)
        for a, bs in routes.items())


def load_directory(now=None):
    try:
        data = json.loads(directory_path().read_text())
        data['captured_at'] = int(data['captured_at'])
        age = (time.time() if now is None else now) - data['captured_at']
        routes = data['routes']
        # Reject corrupt data and implausible future timestamps, but deliberately
        # do not expire a valid topology snapshot merely because it is old.
        if data.get('source') != 'Multipass CVO.routes' or age < -300 or not _valid_routes(routes):
            return {}
        data.setdefault('fingerprint', _fingerprint(routes))
        data.setdefault('revision', 1)
        data.setdefault('first_captured_at', data['captured_at'])
        return data
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
        return {}


def pair_listed(origin_code, destination_code, directory):
    routes = directory.get('routes', {})
    # No evidence for an origin must not silently remove its routes.
    return not origin_code or not destination_code or origin_code not in routes or destination_code in routes[origin_code]


def _maintenance_path():
    return directory_path().with_name('airport_routes_maintenance.json')


def _maintenance():
    try:
        state = json.loads(_maintenance_path().read_text())
        age = time.time() - int(state['attempt'])
        if state['result'] == 'scheduled' and _pending_path().is_file() and 0 <= age < REFRESH_AFTER_SECONDS:
            return state
        if state['result'] in {'pending', 'unavailable', 'invalid'} and 0 <= age < REFRESH_RETRY_SECONDS:
            return state
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        pass
    return {}


def directory_status():
    data = load_directory()
    age = max(0, int(time.time() - data['captured_at'])) if data else None
    due = age is None or age >= REFRESH_AFTER_SECONDS
    status = {'state': 'missing', 'age_seconds': age, 'refresh_due': due, 'active': bool(data)}
    message = 'Airport directory missing. The scanner still checks airports using the PDF.'
    if data:
        status.update(state='maintenance_due' if due else 'current', captured_at=data['captured_at'],
                      persistent=True, fingerprint=data['fingerprint'], revision=data['revision'],
                      departure_airports=len(data['routes']))
        message = f"Airport directory active · {len(data['routes'])} departures · {age // 86400} days old."
    if due:
        maintenance = _maintenance()
        if maintenance.get('result') == 'scheduled':
            message += ' Updated routes will be applied at the next scan.'
            status['refresh_pending'] = True
        elif maintenance:
            retry = int(maintenance['attempt']) + REFRESH_RETRY_SECONDS
            when = time.strftime('%d %b %H:%M UTC', time.gmtime(retry))
            reason = {'invalid': 'No usable route menu.', 'unavailable': 'Could not fetch the route menu.',
                      'pending': 'Directory check in progress or interrupted.'}[maintenance['result']]
            message += f' {reason} Automatic retry from {when}.'
            status.update(last_refresh_attempt=maintenance['attempt'], retry_at_epoch=retry,
                          refresh_result=maintenance['result'])
        else:
            message += ' Automatic refresh due at the next scan or session check.'
    return {**status, 'message': message}


# Only decode JSON assigned to the authenticated route menu. A wallet may
# initialise CVO first and fill its routes later. Never run page scripts.
_MENU = re.compile(r"""(?<![\w.])(?:window\s*\.\s*)?CVO\s*
    (?P<routes>\.\s*routes|\[\s*["']routes["']\s*\])?\s*=\s*
    (?P<encoded>JSON\.parse\(\s*)?""", re.X)


def _menu(html):
    if not isinstance(html, str) or not html or len(html) > 16_000_000:
        return {}
    if re.search(r"""name\s*=\s*['"]password['"]""", html, re.I):
        return {}
    decoder = json.JSONDecoder()
    for match in _MENU.finditer(html):
        try:
            data, end = decoder.raw_decode(html, match.end())
            if match['encoded']:
                if not isinstance(data, str) or not html[end:].lstrip().startswith(')'):
                    continue
                data = json.loads(data)
            if not match['routes']:
                data = data.get('routes') if isinstance(data, dict) else None
            if not isinstance(data, list) or not data:
                continue
            routes = parse_directory(data)
            # A partly populated list must not silently drop malformed rows.
            if routes and all(isinstance(row, dict) and _code(row.get('departureStation')) in routes
                              for row in data):
                return routes
        except (ValueError, TypeError, RecursionError):
            continue
    return {}


def _pending_path():
    return directory_path().with_name('airport_routes_pending.json')


def _store_menu(routes, *, stage=False, captured_at=None):
    from termux.wizz_runtime import write_runtime
    if not _valid_routes(routes):
        return False
    old = load_directory()
    previous = old.get('routes', {})
    # Reject implausibly small automatic snapshots (e.g. one lazy-loaded
    # origin). The explicit Chrome import remains available for large changes.
    if (len(routes) * 5 < len(previous) * 4 or
            sum(map(len, routes.values())) * 5 < sum(map(len, previous.values())) * 4):
        return False
    if stage and routes != previous:
        write_runtime(_pending_path(), {'routes': routes, 'captured_at': int(time.time()),
                                        'base': old.get('fingerprint')})
        return True
    return _save_routes(routes, captured_at)


def capture_from_html(html):
    try:
        return _store_menu(_menu(html))
    except (ValueError, TypeError, OSError):
        return False


def _apply_pending():
    """Adopt changed routes before computing the scan identity, never mid-plan."""
    path = _pending_path()
    if not path.is_file():
        return False
    try:
        candidate = json.loads(path.read_text())
        current = load_directory()
        stamp = int(candidate['captured_at'])
        if (candidate['base'] != current.get('fingerprint')
                or stamp <= current.get('captured_at', 0)
                or not 0 <= time.time() - stamp < REFRESH_AFTER_SECONDS):
            return False
        return _store_menu(candidate['routes'], captured_at=stamp)
    except (ValueError, TypeError, OSError, KeyError, OverflowError):
        return False
    finally:
        path.unlink(missing_ok=True)


def refresh_if_due(client=None, *, stage=False):
    """Share one daily maintenance attempt across health checks and scan starts."""
    from scanner import PRIVATE_PAGE, WizzAYCFClient, WizzSessionExpired
    from termux.run_state import process_lock
    from termux.wizz_runtime import write_runtime
    from wizz_rate_limit import check_cooldown
    import requests

    try:
        if not stage and _pending_path().is_file():
            with process_lock(directory_path().with_suffix('.lock')) as acquired:
                if acquired and _apply_pending():
                    return True
        if not directory_status()['refresh_due'] or _maintenance():
            return False
        if client is None:
            from session_vault import SessionVault
            if not os.environ.get('AYCF_SESSION_ENCRYPTION_KEY'):
                return False
            try:
                saved = SessionVault().load()
            except RuntimeError:
                # The scanner owns any decision about login or repair.
                return False
            if not saved or not saved.get('cookies'):
                return False
            client = WizzAYCFClient(saved)
        with process_lock(directory_path().with_suffix('.lock')) as acquired:
            if not acquired or not directory_status()['refresh_due'] or _maintenance():
                return False
            check_cooldown()
            now = int(time.time())

            def record(result):
                write_runtime(_maintenance_path(), {'attempt': now, 'result': result})

            record('pending')
            try:
                response = client._request('GET', PRIVATE_PAGE, allow_redirects=False, timeout=8,
                                           retry_server_errors=False, headers={'Accept': 'text/html'})
            except (requests.RequestException, WizzSessionExpired):
                record('unavailable')
                return False
            if response.status_code != 200 or not _store_menu(_menu(response.text), stage=stage):
                record('invalid')
                return False
            if stage and _pending_path().is_file():
                record('scheduled')
            else:
                _maintenance_path().unlink(missing_ok=True)
            return True
    except (OSError, ValueError, TypeError, KeyError, OverflowError):
        # Missing/corrupt local maintenance state cannot fail a flight scan.
        return False
