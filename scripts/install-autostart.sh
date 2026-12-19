#!/bin/bash
# Optional: start the dashboard server automatically at login (LaunchAgent).
#
# Usage:  ./scripts/install-autostart.sh
# Remove: launchctl bootout "gui/$(id -u)/com.marketdashboard.server"
#         rm ~/Library/LaunchAgents/com.marketdashboard.server.plist
#
# Use this when the Mac is dedicated to running the dashboard as a local server
# (the browser is NOT opened automatically - use ~/Desktop/TradingView.command for that).

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
PY="$PROJECT_DIR/.venv/bin/python"
LABEL="com.marketdashboard.server"
PLIST="$HOME/Library/LaunchAgents/${LABEL}.plist"
LOG="$PROJECT_DIR/data/server.log"

if [ ! -x "$PY" ]; then
  echo "ERROR: $PY not found. Run ./setup.sh first." >&2
  exit 1
fi

mkdir -p "$HOME/Library/LaunchAgents" "$PROJECT_DIR/data"

cat > "$PLIST" <<PLIST_EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>${PY}</string>
    <string>-m</string>
    <string>uvicorn</string>
    <string>server.main:app</string>
    <string>--host</string>
    <string>0.0.0.0</string>
    <string>--port</string>
    <string>8000</string>
  </array>
  <key>WorkingDirectory</key>
  <string>${PROJECT_DIR}</string>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>${LOG}</string>
  <key>StandardErrorPath</key>
  <string>${LOG}</string>
</dict>
</plist>
PLIST_EOF

UID_NUM="$(id -u)"
launchctl bootout "gui/${UID_NUM}/${LABEL}" 2>/dev/null || true
launchctl bootstrap "gui/${UID_NUM}" "$PLIST"

echo "Installed LaunchAgent: $PLIST"
echo "The server will start at login and serve http://127.0.0.1:8000/"
echo "Log file: $LOG"
echo "Uninstall: launchctl bootout \"gui/${UID_NUM}/${LABEL}\" && rm \"$PLIST\""
