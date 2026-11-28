#!/data/data/com.termux/files/usr/bin/bash
set -euo pipefail
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
env_file="${AYCF_CONFIG_DIR:-$HOME/.config/aycf}/env"
[ ! -f "$env_file" ] || source "$env_file"
export AYCF_APP_DIR="$APP_DIR"
exec python "$APP_DIR/termux/repair-apps.py" "$@"
