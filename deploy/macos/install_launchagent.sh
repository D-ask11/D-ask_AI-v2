#!/bin/sh
# Render the LaunchAgent for this user and load it. Usage: install_launchagent.sh [install|uninstall|status]
set -eu

DASK_ROOT="${DASK_ROOT:-/opt/dask}"
LABEL=com.dask.service
LOG_DIR="$HOME/Library/Logs/dask"
TARGET="$HOME/Library/LaunchAgents/$LABEL.plist"
SOURCE="$(cd "$(dirname "$0")" && pwd)/$LABEL.plist.in"
DOMAIN="gui/$(id -u)"

case "${1:-install}" in
  install)
    mkdir -p "$LOG_DIR" "$(dirname "$TARGET")"
    sed -e "s#@DASK_ROOT@#$DASK_ROOT#g" -e "s#@LOG_DIR@#$LOG_DIR#g" "$SOURCE" > "$TARGET"
    plutil -lint "$TARGET" >/dev/null
    launchctl bootout "$DOMAIN/$LABEL" 2>/dev/null || true
    launchctl bootstrap "$DOMAIN" "$TARGET"
    echo "loaded $LABEL; log: $LOG_DIR/service.log"
    ;;
  uninstall)
    launchctl bootout "$DOMAIN/$LABEL" 2>/dev/null || true
    rm -f "$TARGET"
    echo "removed $LABEL"
    ;;
  status)
    launchctl print "$DOMAIN/$LABEL" | sed -n '1,20p'
    ;;
  *) echo "usage: $0 [install|uninstall|status]" >&2; exit 2 ;;
esac
