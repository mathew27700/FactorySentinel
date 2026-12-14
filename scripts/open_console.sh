#!/usr/bin/env bash
# Open the FactorySentinel Console in its own window, like a desktop program.
# Uses Microsoft Edge (or Chrome) in app mode: no tabs, no address bar, the console's own icon.
set -euo pipefail
URL=${1:-http://localhost:8090}
for i in $(seq 1 30); do curl -sf "$URL/api/health" >/dev/null 2>&1 && break; sleep 1; done
EDGE="/mnt/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"
if [ -x "$EDGE" ]; then "$EDGE" --app="$URL" --window-size=1600,960 >/dev/null 2>&1 &
elif command -v google-chrome >/dev/null; then google-chrome --app="$URL" >/dev/null 2>&1 &
elif command -v open >/dev/null; then open "$URL"
else xdg-open "$URL"; fi
echo "FactorySentinel Console: $URL"
