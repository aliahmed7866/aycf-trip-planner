"""Keep saved launch ports, registry endpoints and port ownership consistent."""
import json
import os
from pathlib import Path
import shlex
import socket
from urllib.parse import urlsplit, urlunsplit

DEFAULTS = dict(aycf=8080, sunscape=8091, expenses=8082, mediahub=8083,
                places=8094, notes=8086, muso=8765, akhlaq=8786)
CONFIGS = {
    'aycf': ('aycf/env', 'PORT'), 'expenses': ('expense-manager/env', 'EXPENSE_PORT'),
    'mediahub': ('mediahub/env', 'MEDIAHUB_PORT'), 'places': ('places/env', 'PLACES_PORT'),
    'notes': ('notes/env', 'NOTES_PORT'),
}


def read_assignments(path):
    values = {}
    if not path.is_file():
        return values
    for line in path.read_text().splitlines():
        try:
            parts = shlex.split(line, comments=True)
        except ValueError:
            continue
        if parts[:1] == ['export']:
            parts = parts[1:]
        for part in parts:
            if '=' in part:
                key, value = part.split('=', 1)
                values[key] = value
    return values


def config_path(app_id, home, service_root, aycf_config):
    if app_id == 'aycf':
        return aycf_config / 'env', 'PORT'
    if app_id == 'muso':
        return service_root / 'muso/muso.conf', 'MUSO_SERVICE_PORT'
    if app_id in CONFIGS:
        relative, key = CONFIGS[app_id]
        prefix = {'expenses': 'EXPENSE', 'mediahub': 'MEDIAHUB', 'places': 'PLACES', 'notes': 'NOTES'}[app_id]
        directory = Path(os.environ.get(prefix + '_CONFIG_DIR', str(home / '.config' / Path(relative).parent)))
        path = Path(os.environ.get('EXPENSE_ENV_FILE', str(directory / 'env'))) if app_id == 'expenses' else directory / 'env'
        return path, key
    if app_id == 'sunscape':
        return Path(os.environ.get('SUNSCAPE_CONFIG_DIR', str(home / '.config/sunscape'))) / 'service.json', 'port'
    return None, None


def saved_port(app_id, home, service_root, aycf_config):
    path, key = config_path(app_id, home, service_root, aycf_config)
    if not path or not path.is_file():
        return None
    values = json.loads(path.read_text()) if path.suffix == '.json' else read_assignments(path)
    value = values.get(key)
    if value is None:
        return None
    return int(value)


def endpoint(url, port):
    parsed = urlsplit(url)
    return urlunsplit((parsed.scheme or 'http', f'127.0.0.1:{port}', parsed.path, parsed.query, parsed.fragment))


def issues(rows, admin_port, home, service_root, aycf_config):
    occupied = {int(admin_port): ['Admin Hub']}
    problems = {}
    for row in rows:
        app_id = row['id']
        if not row.get('port'):
            continue
        try:
            port = int(row['port'])
            if not 1024 <= port <= 65535:
                raise ValueError('out of range')
            occupied.setdefault(port, []).append(row.get('name', app_id))
            for key in ('health_url', 'open_url'):
                url = row.get(key)
                if url and urlsplit(url).port != port:
                    problems[app_id] = f'{key.replace("_", " ")} disagrees with port {port}.'
            saved = saved_port(app_id, home, service_root, aycf_config)
            if saved is not None and saved != port:
                problems[app_id] = f'Launcher uses {saved}, but Hub is registered on {port}.'
        except (ValueError, TypeError, KeyError, OSError) as exc:
            problems[app_id] = 'Invalid or unreadable saved port settings.'
    for row in rows:
        try:
            owners = occupied.get(int(row.get('port', 0)), [])
        except (ValueError, TypeError):
            continue
        if len(owners) > 1:
            problems[row['id']] = f'Port {row["port"]} is shared by ' + ', '.join(owners) + '.'
    return problems


def available(port):
    try:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(('127.0.0.1', int(port)))
        return True
    except (OSError, ValueError, TypeError):
        return False


def choose_ports(rows, admin_port, healthy, home, service_root, aycf_config):
    preferred = {row['id']: saved_port(row['id'], home, service_root, aycf_config) or
                 int(row.get('port') or DEFAULTS.get(row['id'], 8090)) for row in rows}
    reserved = set(preferred.values()) | {int(admin_port)}
    used = {int(admin_port)}
    result = {}
    for row in rows:
        old = preferred[row['id']]
        candidates = [old, DEFAULTS.get(row['id'], old), *range(8090, 8190)]
        for candidate in dict.fromkeys(candidates):
            if candidate in used or not 1024 <= candidate <= 65535:
                continue
            if candidate != old and candidate in reserved:
                continue
            if available(candidate) or (candidate == old and healthy(row, candidate)):
                result[row['id']] = candidate
                used.add(candidate)
                break
        else:
            raise RuntimeError(f'No free dedicated port for {row["id"]}; existing settings preserved.')
    return result


def write_saved_port(app_id, port, home, service_root, aycf_config):
    path, key = config_path(app_id, home, service_root, aycf_config)
    if not path or not path.is_file():
        return
    original = path.read_text()
    backup = path.with_name(path.name + '.before-hub-port-repair')
    if not backup.exists():
        backup.write_text(original)
        backup.chmod(0o600)
    if path.suffix == '.json':
        data = json.loads(original)
        data.update(port=port, health_url=f'http://127.0.0.1:{port}/health', open_url=f'http://127.0.0.1:{port}')
        content = json.dumps(data, indent=2) + '\n'
    else:
        # Preserve all unrelated settings, including credentials and data paths.
        if read_assignments(path).get(key) == str(port):
            return
        # Append an override instead of dropping a multi-assignment user line.
        content = original.rstrip('\n') + f'\nexport {key}={port}\n'
    temp = path.with_name(path.name + '.hub-tmp')
    temp.write_text(content)
    temp.chmod(0o600)
    temp.replace(path)
