"""Bounded startup checks with endpoint and launcher failure details."""
import argparse
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


def admin_probe():
    """Only a refused loopback connection permits unattended startup."""
    try:
        port = int(os.environ.get('AYCF_ADMIN_PORT', '8079'))
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        return 'blocked', 'Invalid AYCF_ADMIN_PORT in the AYCF configuration.'
    address = f'http://127.0.0.1:{port}/'
    connection = HTTPConnection('127.0.0.1', port, timeout=2)
    try:
        try:
            connection.connect()
        except ConnectionRefusedError:
            return 'missing', f'Admin Hub is offline on port {port}.'
        connection.request('GET', '/health')
        response = connection.getresponse()
        if response.status != 200:
            return 'blocked', f'Port {port} returned HTTP {response.status}.'
        data = json.loads(response.read(8192))
        if not isinstance(data, dict) or data.get('service') != 'aycf-admin':
            return 'blocked', f'Port {port} belongs to another app or an older process.'
        if data.get('ok') is not True:
            return 'blocked', f'Admin Hub reports a problem on port {port}.'
        return 'ready', f'Admin Hub ready at {address}'
    except (OSError, HTTPException, ValueError, RecursionError) as exc:
        return 'blocked', f'Could not verify Admin Hub on port {port} ({type(exc).__name__}).'
    finally:
        connection.close()


def check(service):
    if service == 'admin':
        status, detail = admin_probe()
        return status == 'ready', detail
    port = os.environ.get("PORT", "8080")
    identity = "aycf"
    url = f"http://127.0.0.1:{port}/health"
    try:
        with urlopen(url, timeout=2) as response:
            data = json.load(response)
        if not isinstance(data, dict) or data.get("service") != identity:
            return False, f"{identity} on port {port}: endpoint belongs to another app or an older process"
        if data.get("ok") is not True:
            return False, f"{identity} on port {port}: app reports unhealthy"
        return True, f"{identity} on port {port}: ready"
    except HTTPError as exc:
        detail = f"HTTP {exc.code}"
    except URLError as exc:
        detail = str(exc.reason)
    except (OSError, ValueError) as exc:
        detail = str(exc)
    return False, f"{identity} on port {port}: {detail}"


def wait_ready(services, timeout):
    deadline = time.monotonic() + timeout
    previous = None
    while True:
        results = {service: check(service) for service in services}
        failures = {service: detail for service, (ok, detail) in results.items() if not ok}
        if not failures:
            for _, detail in results.values():
                print(detail, flush=True)
            return {}
        if failures != previous:
            for detail in failures.values():
                print(detail, flush=True)
            previous = failures
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return failures
        time.sleep(min(1, remaining))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("service", nargs="?", choices=["all", "web", "admin"], default="all")
    parser.add_argument("--wait", action="store_true")
    parser.add_argument("--missing", action="store_true", help="Only succeed when the Admin Hub port refuses connections")
    args = parser.parse_args()
    if args.missing:
        if args.service != 'admin' or args.wait:
            parser.error('Use admin --missing to check whether startup is safe')
        return 0 if admin_probe()[0] == 'missing' else 1
    root = Path(os.environ.get("AYCF_APP_DIR", str(Path(__file__).resolve().parent.parent)))
    state = Path(os.environ.get("AYCF_STATE_DIR", str(Path.home() / ".local/share/aycf")))
    services = []
    if args.service in {"all", "web"} and not (state / "planner.down").exists():
        services.append("web")
    if args.service in {"all", "admin"} and (root / "termux/admin_hub.py").exists():
        services.append("admin")
    timeout = max(1, min(300, float(os.environ.get("AYCF_STARTUP_TIMEOUT", "120")))) if args.wait else 0
    failures = wait_ready(services, timeout)
    if failures and args.wait:
        for service in failures:
            path = state / "logs" / (service + ".log")
            print(f"Recent startup output from {path}", flush=True)
            try:
                with path.open('rb') as log:
                    log.seek(0, 2)
                    log.seek(max(0, log.tell() - 12000))
                    lines = log.read().decode('utf-8', errors='replace').splitlines()
                print("\n".join(lines[-30:]), flush=True)
            except OSError as exc:
                print(str(exc), flush=True)
        print("Startup failed. " + " | ".join(failures.values()), flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
