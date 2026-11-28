"""Exercise the actual Termux shell entry point with an isolated eight-app registry."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest


SOURCE = Path(__file__).resolve().parents[1] / 'termux'


class RepairInspectionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.home = self.root / 'home'
        self.checkout = self.home / 'aycf-trip-planner'
        self.source = self.checkout / 'termux'
        self.source.mkdir(parents=True)
        for name in ('repair-apps.sh', 'repair-apps.py', 'repair_inspection.py', 'admin_hub.py',
                     'checkout_processes.py', 'port_contract.py', 'apps.json.example'):
            shutil.copy(SOURCE / name, self.source / name)
        self.config = self.home / '.config/aycf'
        self.config.mkdir(parents=True)
        self.registry = self.config / 'apps.json'
        self.env = dict(HOME=str(self.home), PREFIX=str(self.home / 'termux-prefix'),
                        PATH=str(Path(sys.executable).parent) + os.pathsep + os.defpath, LANG='C.UTF-8')
        # A stale result normally causes the panel to probe/create its operation lock.
        state = self.home / '.local/share/aycf/hub-updates'
        state.mkdir(parents=True)
        (state / 'places.json').write_text('{"state":"running"}')
        for marker in (self.home / '.local/state/places/down', self.home / 'termux-prefix/var/service/notes/down'):
            marker.parent.mkdir(parents=True)
            marker.touch()

    def overrides(self, *rows):
        self.registry.write_text(json.dumps({'apps': list(rows)}))

    def saved(self, app, port):
        env = self.home / '.config' / app / 'env'
        env.parent.mkdir(exist_ok=True)
        env.write_text(f'export {app.upper()}_PORT={port}\nPRIVATE_SETTING=do-not-print\n')

    def snapshot(self):
        def entry(path):
            st = path.stat()
            return (st.st_mode, st.st_mtime_ns,
                    hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None)
        return {str(p.relative_to(self.root)): entry(p) for p in self.root.rglob('*')}

    def cli(self, *args, rc=0):
        before = self.snapshot()
        p = subprocess.run(['bash', 'termux/repair-apps.sh', *args], cwd=self.checkout,
                           env=self.env, text=True, capture_output=True, timeout=10)
        self.assertEqual(self.snapshot(), before, 'inspection changed files or directories')
        self.assertEqual(p.returncode, rc, (p.stdout, p.stderr))
        self.assertNotIn('Traceback', p.stderr)
        self.assertNotIn('do-not-print', p.stdout + p.stderr)
        return p.stdout + p.stderr

    def test_notes_reports_registration_without_touching_either_power_marker(self):
        self.saved('notes', 8086)
        output = self.cli('--inspect', 'notes')
        self.assertIn('Notes [notes]', output)
        self.assertIn('registry: 8086', output)
        self.assertIn('launcher: 8086', output)
        self.assertIn('open link: 8086', output)
        self.assertIn('health link: 8086', output)
        self.assertNotIn('Run again with --apply', output)

    def test_places_keeps_other_apps_registered_saved_endpoint_and_admin_ports(self):
        self.env['AYCF_ADMIN_PORT'] = '8090'
        self.saved('places', 8086)  # Notes' registered port.
        self.saved('notes', 8094)   # Places' built-in fallback.
        self.overrides(
            {'id': 'places', 'name': 'Places', 'port': 8090},
            {'id': 'custom', 'name': 'Other', 'port': 8091,
             'open_url': 'http://localhost:8092/custom', 'health_url': 'http://[::1]:8093/health'},
        )
        output = self.cli('--inspect', 'places', rc=1)
        self.assertIn('Port 8086 is also claimed by Notes', output)
        self.assertIn('Port 8090 is also claimed by Admin Hub', output)
        chosen = int(output.split('Candidate: ')[1].split()[0])
        self.assertGreaterEqual(chosen, 8095)
        self.assertLess(chosen, 8190)

    def test_displays_saved_only_collision_even_when_other_app_is_off(self):
        self.saved('places', 8086)
        output = self.cli('--inspect', 'notes', rc=1)
        self.assertIn('Places (launcher)', output)

    def test_busy_target_port_does_not_claim_ownership_or_recommend_moving(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            sock.listen()
            port = sock.getsockname()[1]
            self.overrides({'id': 'notes', 'name': 'Notes', 'port': port})
            output = self.cli('--inspect', 'notes')
            self.assertIn(f'Port {port} is not free to bind', output)
            self.assertNotIn('Candidate:', output)
            sock.setblocking(False)
            with self.assertRaises(BlockingIOError):
                sock.accept()  # No health request, even against a busy loopback endpoint.

    def test_exhausted_range_does_not_borrow_a_port_from_an_unrelated_row(self):
        rows = [dict(id=f'other-{port}', name=f'Other {port}', port=port) for port in range(8090, 8190)]
        self.env['AYCF_ADMIN_PORT'] = '8086'
        self.overrides(*rows)
        output = self.cli('--inspect', 'notes', rc=1)
        self.assertIn('No free candidate', output)
        self.assertNotIn('Candidate:', output)

    def test_privileged_or_invalid_ports_are_not_reported_as_clean(self):
        self.overrides({'id': 'notes', 'name': 'Notes', 'port': 80})
        self.assertIn('outside the Hub repair range', self.cli('--inspect', 'notes', rc=1))
        self.env['AYCF_ADMIN_PORT'] = 'not-a-port'
        self.assertIn('Invalid Admin Hub port', self.cli('--inspect', 'places', rc=2))

    def test_unknown_id_is_rejected_without_applying(self):
        self.assertIn('Unknown app ID', self.cli('--inspect', 'not-installed-id', rc=2))

    def test_apply_and_inspect_cannot_be_combined_in_either_order(self):
        for args in [('--inspect', 'notes', '--apply'), ('--apply', '--inspect', 'places')]:
            with self.subTest(args=args):
                self.assertIn('not allowed', self.cli(*args, rc=2))

    def test_multiple_ids_and_abbreviated_apply_are_rejected(self):
        self.cli('--inspect', 'notes', '--inspect', 'places', rc=2)
        self.cli('--ap', rc=2)

    def test_remote_target_fails_closed_without_leaking_or_probing_link(self):
        self.overrides({'id': 'places', 'name': 'Places',
                        'health_url': 'https://example.invalid/health?token=do-not-print'})
        output = self.cli('--inspect', 'places', rc=2)
        self.assertIn('Cannot verify Places port settings', output)
        self.assertNotIn('Candidate:', output)

    def test_invalid_unselected_launcher_blocks_unsafe_advice(self):
        self.saved('places', 'not-a-port')
        output = self.cli('--inspect', 'notes', rc=2)
        self.assertIn('Cannot verify Places port settings', output)
        self.assertNotIn('Candidate:', output)

    def test_broken_override_never_falls_back_silently(self):
        for broken in ('{', '{"apps":{}}', '{"apps":[{"id":"broken"}]}',
                       '{"apps":[{"id":"places","name":"A"},{"id":"places","name":"B"}]}'):
            with self.subTest(broken=broken):
                self.registry.write_text(broken)
                output = self.cli('--inspect', 'notes', rc=2)
                self.assertIn('Cannot verify apps.json', output)
                self.assertNotIn('Candidate:', output)


if __name__ == '__main__':
    unittest.main()
