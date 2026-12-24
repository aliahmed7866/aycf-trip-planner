"""Run the real shell controller with an offline phone and login fixture."""
import os
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "termux" / "auto-refresh-wizz.sh"


def launch(tmp_path, rc, *args):
    log = tmp_path / 'calls'
    scripts = {
        'python': """if [ "${2:-}" = --cooldown-only ]; then exit 0; fi
echo "python:$1" >> "$LOG"
case "$1" in
    */repair_wizz_runtime.py) exit 0 ;;
    */refresh_wizz_direct.py) exit "$RESULT" ;;
    */refresh_wizz_from_chrome.py)
        [ "$AYCF_IMPORT_CHROME_ONLY" = 1 ] || exit 90
        exit "$RESULT" ;;
esac
exit 91""",
        'curl': """echo '{"webSocketDebuggerUrl":"ws://browser"}'""",
        'adb': """echo "adb:$*" >> "$LOG"
if [ "$1" = devices ]; then printf 'List of devices attached\\nphone:5555\\tdevice\\n'; fi""",
    }
    for name, script in scripts.items():
        command = tmp_path / name
        command.write_text('#!/bin/bash\n' + script + '\n')
        command.chmod(0o700)
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", LOG=str(log), RESULT=str(rc),
               AYCF_CONFIG_DIR=str(tmp_path / 'config'), AYCF_APP_DIR=str(ROOT))
    process = subprocess.run(['bash', str(SCRIPT), *args], env=env, capture_output=True, timeout=10)
    return process.returncode, log.read_text()


@pytest.mark.parametrize('exit_code', [0, 2, 5, 6, 10, 12, 13, 14, 15, 17, 20])
def test_automatic_login_preserves_first_result_and_never_uses_adb(tmp_path, exit_code):
    code, calls = launch(tmp_path, exit_code)
    assert code == exit_code
    assert calls.count('refresh_wizz_direct.py') == 1
    assert 'auto_login_wizz.py' not in calls and 'adb:' not in calls


@pytest.mark.parametrize('rc,expected', [(4, 24), (0, 0), (6, 6)])
def test_explicit_import_does_not_submit_password_or_restart_chrome(tmp_path, rc, expected):
    code, calls = launch(tmp_path, rc, '--browser')
    assert code == expected
    assert calls.count('refresh_wizz_from_chrome.py') == 1
    assert 'auto_login_wizz.py' not in calls and 'refresh_wizz_direct.py' not in calls
    assert 'force-stop' not in calls and 'forward --remove' in calls
