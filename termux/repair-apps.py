#!/usr/bin/env python3
"""Repair installed Hub apps and dedicate ports without discarding local edits."""
import argparse
from contextlib import ExitStack
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys

if __name__ == '__main__':
    sys.dont_write_bytecode = True  # Do not populate a read-only inspection's checkout.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from termux import admin_hub as hub, port_contract as ports


def run(command, row, log, extra_env=None):
    result = subprocess.run(command, cwd=row['working_dir'], env={**hub.app_environment(row), **(extra_env or {})},
                            stdout=log, stderr=subprocess.STDOUT, timeout=1200)
    if result.returncode:
        raise RuntimeError(f'Command failed ({result.returncode}); see {log.name}')


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--apply', action='store_true', help='Update installed apps, synchronize ports and verify power state')
    modes.add_argument('--inspect', metavar='APP_ID', action='append',
                       help='Diagnose one registered app’s ports without running its launcher or applying any changes')
    args = parser.parse_args()
    if args.inspect:
        if len(args.inspect) != 1:
            parser.error('--inspect accepts one app ID at a time')
        from termux.repair_inspection import inspect_port
        return inspect_port(args.inspect[0])
    rows = [row for row in hub._load_registry() if row.get('port')]
    from urllib.parse import urlsplit
    for row in rows:
        for key in ('open_url', 'health_url'):
            if row.get(key) and not hub._is_loopback_host(urlsplit(row[key]).hostname or ''):
                raise RuntimeError(f"{row['name']} has a remote endpoint; leave it unchanged and review its registration first.")
    service_root = hub._service_dir('muso').parent
    def identity(row, port):
        probe = {**row, 'health_url': ports.endpoint(row.get('health_url', '/health'), port)}
        return hub._app_health(probe)[0] or (port == row.get('port') and bool(hub._owned_pids(row)))
    allocation = ports.choose_ports(rows, os.environ.get('AYCF_ADMIN_PORT', '8079'), identity,
                                     hub.HOME, service_root, hub.CONFIG_DIR)
    for row in rows:
        print(f"{row['name']}: {allocation[row['id']]}" + (' (not installed)' if not Path(row['working_dir']).is_dir() else ''), flush=True)
    if not args.apply:
        print('Run again with --apply to install this port and service repair.')
        return 0
    hub.LOG_DIR.mkdir(parents=True, exist_ok=True)
    from termux import hub_services
    failed = []
    # Use the same locks as panel controls and detached Hub updates.
    with ExitStack() as stack:
        deploy_lock = stack.enter_context((hub.STATE_DIR / 'deploy.flock').open('a'))
        fcntl.flock(deploy_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for row in sorted(rows, key=lambda r: r['id']):
            stack.enter_context(hub.runtime_action(row['id']))
        snapshots = {row['id']: hub._off_file(row).exists() for row in rows}
        hub_services.install()
        updated = []
        for row in rows:
            if row['id'] == 'aycf' or not Path(row['working_dir']).is_dir():
                continue
            root = Path(row['working_dir'])
            try:
                dirty = subprocess.check_output(['git', '-c', 'core.fileMode=false', 'status', '--porcelain', '--untracked-files=no'], cwd=root, text=True)
                if dirty.strip():
                    raise RuntimeError('Local edits preserved; commit or review them before repair.')
                branch = subprocess.check_output(['git', 'branch', '--show-current'], cwd=root, text=True).strip()
                if branch != row.get('update_branch'):
                    raise RuntimeError(f'Expected {row.get("update_branch")}; checkout is {branch}.')
                with (hub.LOG_DIR / f"repair-{row['id']}.log").open('w') as log:
                    run(['git', 'fetch', 'origin', branch], row, log)
                    run(['git', '-c', 'core.fileMode=false', 'merge', '--ff-only', 'FETCH_HEAD'], row, log)
                updated.append(row['id'])
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                failed.append(row['id'])
                print(f"{row['name']}: {exc}", flush=True)
        # Stop only instances whose endpoint changes, using checkout/service ownership.
        for row in rows:
            if row['id'] in failed or row['id'] == 'aycf':
                allocation[row['id']] = int(row['port'])
                continue
            saved = ports.saved_port(row['id'], hub.HOME, service_root, hub.CONFIG_DIR)
            if Path(row['working_dir']).is_dir() and (saved or row['port']) != allocation[row['id']]:
                old = {**row, 'port': saved or row['port']}
                hub.stop_app(old)
        registry = hub.REGISTRY_PATH
        registry.parent.mkdir(parents=True, exist_ok=True)
        with registry.with_name(registry.name + '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            payload = json.loads(registry.read_text()) if registry.exists() else {'apps': []}
            if not isinstance(payload, dict) or not isinstance(payload.get('apps'), list):
                raise RuntimeError('Invalid registry; original settings preserved.')
            backup = registry.with_name(registry.name + '.before-port-repair')
            if registry.exists() and not backup.exists():
                backup.write_bytes(registry.read_bytes())
                backup.chmod(0o600)
            by_id = {row['id']: row for row in payload['apps']}
            for row in rows:
                if row['id'] in failed:
                    continue
                port = allocation[row['id']]
                if row['id'] != 'aycf':
                    ports.write_saved_port(row['id'], port, hub.HOME, service_root, hub.CONFIG_DIR)
                saved = by_id.setdefault(row['id'], {'id': row['id'], 'name': row['name']})
                saved.update(port=port, working_dir=row['working_dir'],
                             open_url=ports.endpoint(row.get('open_url', '/'), port),
                             health_url=ports.endpoint(row.get('health_url', '/api/health' if row['id'] == 'muso' else '/health'), port))
            payload['apps'] = list(by_id.values())
            temp = registry.with_name(registry.name + '.repair-tmp')
            temp.write_text(json.dumps(payload, indent=2) + '\n')
            temp.chmod(0o600)
            temp.replace(registry)
        for app_id in updated:
            row = hub._find_app(app_id)
            try:
                if row.get('port_conflict'):
                    raise RuntimeError(row['port_conflict'])
                # Remove legacy direct instances before runit takes ownership.
                hub.stop_app(row)
                with (hub.LOG_DIR / f'repair-{app_id}.log').open('a') as log:
                    if app_id in {'sunscape', 'expenses', 'mediahub', 'notes'}:
                        run(['bash', 'termux/install-service.sh'], row, log)
                    elif app_id == 'places':
                        run(['bash', 'termux/install.sh'], row, log)
                    elif app_id == 'muso':
                        run([str(Path(row['working_dir']) / '.venv/bin/python'), '-m', 'pip', 'install', '-r', 'requirements.txt'], row, log)
                        run(['bash', 'termux/service.sh', 'install'], row, log,
                            {'MUSO_INSTALL_PAUSED': '1' if snapshots[app_id] else '0'})
                    elif app_id == 'akhlaq':
                        run(['node', '--check', 'server.mjs'], row, log)
                        hub_services.install_akhlaq(row)
                    else:
                        command = hub._install_command(row)
                        if command:
                            run(command, row, log)
                row = hub._find_app(app_id)
                hub.change_power(row, 'stop' if snapshots[app_id] else 'start')
                print(f"{row['name']}: {'OFF' if snapshots[app_id] else 'ON and healthy'} · port {row['port']}", flush=True)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                failed.append(app_id)
                print(f"{row['name']}: repair needs attention: {exc}", flush=True)
        problems = [f"{row['name']}: {row['port_conflict']}" for row in hub._load_registry() if row.get('port_conflict')]
        aycf = hub._find_app('aycf')
        if aycf and not hub._off_file(aycf).exists() and not hub._app_health(aycf)[0]:
            problems.append('AYCF is set to On but its health check failed. Restart it from the Hub.')
        for problem in problems:
            print(problem, flush=True)
        if failed or problems:
            print('Repair incomplete. Logs are in ' + str(hub.LOG_DIR), flush=True)
            return 1
    print('Dedicated ports verified. Installed apps match their saved On/Off settings.', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
