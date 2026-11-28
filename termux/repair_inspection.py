"""Explain a single app's port conflicts without running any app, update or installer."""
import json
import os
import sys
from urllib.parse import urlsplit

from termux import admin_hub as hub, port_contract as ports


class InspectionError(ValueError):
    """A safely printable diagnostic; never include a raw endpoint or setting."""


def _read_registry(path):
    # The panel tolerates damaged registrations by falling back to defaults.
    # A diagnostic must not recommend a port from an incomplete inventory.
    try:
        data = json.loads(path.read_text())
        rows = data['apps']
        if not isinstance(rows, list) or any(not isinstance(r, dict) or
                not isinstance(r.get('id'), str) or not r['id'] or not r.get('name') for r in rows):
            raise ValueError()
        if len({r['id'] for r in rows}) != len(rows):
            raise ValueError()
        return data
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise InspectionError(f'Cannot verify {path.name}; check the registry before choosing a port.') from exc


def _port(value):
    port = int(value)
    if not 1 <= port <= 65535:
        raise ValueError()
    return port


def _settings(row, selected):
    values = {}
    try:
        if row.get('port') is not None:
            values['registry'] = _port(row['port'])
        saved = ports.saved_port(row['id'], hub.HOME, hub._service_dir('muso').parent, hub.CONFIG_DIR)
        if saved is not None:
            values['launcher'] = _port(saved)
        for key, label in (('open_url', 'open link'), ('health_url', 'health link')):
            if row.get(key):
                url = urlsplit(row[key])
                if hub._is_loopback_host(url.hostname or '') and url.scheme in ('http', 'https'):
                    values[label] = _port(url.port if url.port is not None else (443 if url.scheme == 'https' else 80))
                elif selected:
                    raise ValueError()
    except (OSError, ValueError, TypeError, AttributeError) as exc:
        raise InspectionError(f"Cannot verify {row['name']} port settings; review its launcher and registered links.") from exc
    return values


def inspect_port(app_id):
    try:
        try:
            admin = _port(os.environ.get('AYCF_ADMIN_PORT', '8079'))
        except ValueError as exc:
            raise InspectionError('Invalid Admin Hub port. Check AYCF_ADMIN_PORT.') from exc
        # update_status() can create lock files when checking stale update results.
        rows = hub._load_registry(load_update_status=False, read_registry=_read_registry)
        target = next((row for row in rows if row['id'] == app_id), None)
        if target is None:
            raise InspectionError('Unknown app ID. Registered IDs: ' + ', '.join(row['id'] for row in rows))
        claims = {admin: ['Admin Hub']}
        own = _settings(target, selected=True)
        for row in rows:
            if row is target:
                continue
            values = _settings(row, selected=False)
            for port in set(values.values()):
                labels = ', '.join(key for key, val in values.items() if val == port)
                claims.setdefault(port, []).append(f"{row['name']} ({labels})")
    except InspectionError as exc:
        print('Inspection stopped:', exc, file=sys.stderr)
        return 2
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        print('Inspection stopped: cannot read the full app registry. Check its settings.', file=sys.stderr)
        return 2

    print(f"{target['name']} [{app_id}]")
    for key in ('registry', 'launcher', 'open link', 'health link'):
        print(f"  {key}: {own.get(key, 'not set')}")
    if 'registry' not in own:
        print('No registered port. Review this entry in the Hub.')
        return 1
    mismatched = len(set(own.values())) > 1
    if mismatched:
        print('The configured ports do not agree.')
    privileged = any(port < 1024 for port in own.values())
    if privileged:
        print('A configured port is outside the Hub repair range (1024–65535).')
    conflicts = sorted(set(own.values()) & claims.keys())
    for port in conflicts:
        print(f"Port {port} is also claimed by {', '.join(claims[port])}.")
    candidates = [own.get('launcher'), own['registry'], ports.DEFAULTS.get(app_id), *range(8090, 8190)]
    for port in dict.fromkeys(candidates):
        if port is None or port < 1024 or port in claims:
            continue
        if ports.available(port):
            print(f'Candidate: {port} (free on loopback at inspection time).')
            break
        if port in (own.get('launcher'), own['registry']):
            print(f'Port {port} is not free to bind. Check its owner in the Hub before changing it.')
            break
    else:
        print('No free candidate in the repair range.')
        return 1
    return int(mismatched or privileged or bool(conflicts))
