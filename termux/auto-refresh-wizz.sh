#!/data/data/com.termux/files/usr/bin/bash
set -euo pipefail

# Manual invocations do not pass through run-web.sh/run-admin.sh, so source the
# same Termux env before any repair/auth process starts. This keeps runtime,
# vault, state, and optional custom config paths identical across every stage.
ENV_FILE="${AYCF_CONFIG_DIR:-$HOME/.config/aycf}/env"
if [ -f "$ENV_FILE" ]; then
  # shellcheck disable=SC1090
  source "$ENV_FILE"
fi

APP_DIR="${AYCF_APP_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
DEVTOOLS_PORT="${AYCF_CHROME_DEVTOOLS_PORT:-9222}"

# A local cooldown check runs before login, endpoint repair or Android work.
# Exit 6 means the provider asked us to wait, not that credentials expired.
check_wizz_cooldown() {
  python "$APP_DIR/termux/refresh_wizz_from_chrome.py" --cooldown-only || exit "$?"
}
check_wizz_cooldown

# Repair older Chrome captures that saved the endpoint-discovery GET request
# instead of the POST JSON availability template. This is safe and idempotent.
python "$APP_DIR/termux/repair_wizz_runtime.py" || true

# Never turn an ambiguous response, rejected password or challenge into
# another password submission. Only the dedicated user action imports Chrome.
if [ "${1:-}" = "--check-saved" ]; then
  export AYCF_CHECK_SAVED_FIRST=manual
fi
if [ "${1:-}" != "--browser" ]; then
  exec python "$APP_DIR/termux/refresh_wizz_direct.py"
fi
export AYCF_IMPORT_CHROME_ONLY=1

if ! command -v adb >/dev/null 2>&1; then
  echo "[AYCF] Browser fallback unavailable because adb is not installed/reachable."
  exit 21
fi

connected_device() {
  adb devices 2>/dev/null | awk 'NR>1 && $2=="device" {print $1; exit}'
}

try_connect() {
  local addr="$1"
  [ -n "$addr" ] || return 1
  adb connect "$addr" >/dev/null 2>&1 && return 0
  ANDROID_NO_USE_FWMARK_CLIENT=1 adb connect "$addr" >/dev/null 2>&1 && return 0
  if command -v fakeroot >/dev/null 2>&1; then
    fakeroot env ANDROID_NO_USE_FWMARK_CLIENT=1 adb connect "$addr" >/dev/null 2>&1 && return 0
  fi
  return 1
}

discover_and_connect() {
  local mdns_list addr port
  mdns_list="$(adb mdns services 2>/dev/null | awk '/_adb-tls-connect\._tcp/ {print $NF}' || true)"
  [ -n "$mdns_list" ] || return 1
  for addr in $mdns_list; do
    port="${addr##*:}"
    if [[ "$port" =~ ^[0-9]+$ ]]; then
      # Same-device Samsung/Android commonly accepts localhost even when the
      # mDNS record advertises the Wi-Fi address.
      try_connect "127.0.0.1:$port" || try_connect "localhost:$port" || try_connect "$addr" || true
      [ -n "$(connected_device || true)" ] && return 0
    else
      try_connect "$addr" || true
      [ -n "$(connected_device || true)" ] && return 0
    fi
  done
  return 1
}

start_adb_normal() {
  adb start-server >/dev/null 2>&1 || true
}

start_adb_fwmark() {
  # ANDROID_NO_USE_FWMARK_CLIENT only helps same-device networking when the ADB
  # server itself inherited it. Restarting merely the client is insufficient if
  # a normal adb server is already running.
  adb kill-server >/dev/null 2>&1 || true
  ANDROID_NO_USE_FWMARK_CLIENT=1 adb start-server >/dev/null 2>&1 || true
}

start_adb_fakeroot_fwmark() {
  command -v fakeroot >/dev/null 2>&1 || return 1
  adb kill-server >/dev/null 2>&1 || true
  fakeroot env ANDROID_NO_USE_FWMARK_CLIENT=1 adb start-server >/dev/null 2>&1 || true
}

# Wireless debugging being enabled does not guarantee that Termux's current ADB
# server can reach adbd. The Android debugging port can rotate, and on Samsung a
# server started without the fwmark workaround can fail even though pairing is
# still valid. Try progressively stronger same-device recovery modes before
# declaring Wireless debugging unavailable.
start_adb_normal
DEVICE="$(connected_device || true)"
if [ -z "$DEVICE" ]; then
  discover_and_connect || true
  DEVICE="$(connected_device || true)"
fi
if [ -z "$DEVICE" ]; then
  echo "[AYCF] ADB device not visible; restarting ADB with Android same-device networking workaround."
  start_adb_fwmark
  discover_and_connect || true
  DEVICE="$(connected_device || true)"
fi
if [ -z "$DEVICE" ] && command -v fakeroot >/dev/null 2>&1; then
  echo "[AYCF] ADB still unavailable; retrying same-device discovery through fakeroot."
  start_adb_fakeroot_fwmark || true
  discover_and_connect || true
  DEVICE="$(connected_device || true)"
fi
if [ -z "$DEVICE" ]; then
  echo "[AYCF] Browser fallback unavailable: Could not reach the paired phone. Check wireless debugging before importing again."
  exit 21
fi

echo "[AYCF] Chrome session import connected to Android."

cleanup() { adb forward --remove "tcp:$DEVTOOLS_PORT" >/dev/null 2>&1 || true; }
trap cleanup EXIT

forward_devtools() {
  adb forward --remove "tcp:$DEVTOOLS_PORT" >/dev/null 2>&1 || true
  adb forward "tcp:$DEVTOOLS_PORT" localabstract:chrome_devtools_remote >/dev/null 2>&1
}

devtools_ok() {
  command -v curl >/dev/null 2>&1 || return 1
  curl --silent --show-error --fail --max-time 4 "http://127.0.0.1:$DEVTOOLS_PORT/json/version" 2>/dev/null | grep -q 'webSocketDebuggerUrl'
}

# Only import an existing, user-selected session. Do not stop Chrome,
# open tabs or resubmit credentials if Chrome needs the user's attention.
if ! forward_devtools || ! devtools_ok; then
  echo "[AYCF] Open the signed-in Wizz page in Chrome before importing."
  exit 23
fi
rc=0
python "$APP_DIR/termux/refresh_wizz_from_chrome.py" || rc=$?
case "$rc" in
  3) exit 23 ;;
  4) exit 24 ;;
  *) exit "$rc" ;;
esac
