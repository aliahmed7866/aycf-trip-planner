#!/data/data/com.termux/files/usr/bin/bash
set -euo pipefail
APP_DIR="${AYCF_APP_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
ENV_FILE="${AYCF_CONFIG_DIR:-$HOME/.config/aycf}/env"
[ -f "$ENV_FILE" ] || { echo "Missing $ENV_FILE; run termux/setup.sh first." >&2; exit 1; }
hub_port_override="${PORT:-}"
source "$ENV_FILE"
[ -z "$hub_port_override" ] || export PORT="$hub_port_override"
state="${AYCF_STATE_DIR:-$HOME/.local/share/aycf}"
mkdir -p "$state"
if [ "${AYCF_SERVICE_MANAGED:-}" != 1 ] && [ -n "${PREFIX:-}" ] && [ -f "$PREFIX/var/service/aycf-web/run" ]; then
  exec python "$APP_DIR/termux/hub_services.py" web
fi
exec 7>"$state/planner-web.lock"
# Keep the advisory lock on the inherited descriptor even on older installs.
python -c 'import fcntl
try: fcntl.flock(7, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    print("AYCF startup is already owned by another launcher; waiting for its health check.", flush=True)
    raise SystemExit(1)' || exit 0
[ ! -e "$state/planner.down" ] || exit 0
cd "$APP_DIR"
# Keep the historical process-match text in argv for the admin hub while
# running the integrated watch-enabled entrypoint.
exec python watch_app.py termux/runtime.py web
