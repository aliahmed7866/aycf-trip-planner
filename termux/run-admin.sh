#!/data/data/com.termux/files/usr/bin/bash
set -euo pipefail
APP_DIR="${AYCF_APP_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
CONFIG_DIR="${AYCF_CONFIG_DIR:-$HOME/.config/aycf}"
ENV_FILE="$CONFIG_DIR/env"
[ -f "$ENV_FILE" ] || { echo "Missing $ENV_FILE; run termux/setup.sh first." >&2; exit 1; }
source "$ENV_FILE"
STATE_DIR="${AYCF_STATE_DIR:-$HOME/.local/share/aycf}"
export AYCF_APP_DIR="$APP_DIR"

# Keep the admin browser session stable across restarts. If the user already
# provides FLASK_SECRET_KEY in env, respect it; otherwise generate one once and
# persist it outside the Git checkout.
mkdir -p "$STATE_DIR"
if [ "${AYCF_SERVICE_MANAGED:-}" != 1 ] && [ -n "${PREFIX:-}" ] && [ -f "$PREFIX/var/service/aycf-admin/run" ]; then
  exec python "$APP_DIR/termux/hub_services.py" admin
fi
exec 6>"$STATE_DIR/admin-web.lock"
python -c 'import fcntl
try: fcntl.flock(6, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError: raise SystemExit(1)' || exit 0
if [ -z "${FLASK_SECRET_KEY:-}" ]; then
  SECRET_FILE="$STATE_DIR/admin-flask-secret"
  if [ ! -s "$SECRET_FILE" ]; then
    umask 077
    python - <<'PY' > "$SECRET_FILE.tmp"
import secrets
print(secrets.token_urlsafe(48))
PY
    mv "$SECRET_FILE.tmp" "$SECRET_FILE"
    chmod 600 "$SECRET_FILE"
  fi
  export FLASK_SECRET_KEY="$(cat "$SECRET_FILE")"
fi

cd "$APP_DIR"
# Recover only apps previously switched on in the panel.
if [ "${AYCF_HUB_ONLY:-}" != 1 ] && compgen -G "${AYCF_STATE_DIR:-$HOME/.local/share/aycf}/hub-updates/*.on" >/dev/null; then
  python "$APP_DIR/termux/recover_apps.py" >>"${AYCF_STATE_DIR:-$HOME/.local/share/aycf}/logs/app-recovery.log" 2>&1 </dev/null 6>&- &
fi
exec python termux/admin_hub.py
