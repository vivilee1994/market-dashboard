#!/bin/bash
# Generates a double-clickable macOS launcher ("TradingView.command") for this project.
#
# Usage:
#   scripts/make-launcher.sh [PROJECT_DIR] [OUTPUT_PATH]
# Defaults:
#   PROJECT_DIR = the folder that contains this script's parent folder (the repo root)
#   OUTPUT_PATH = ~/Desktop/TradingView.command

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="${1:-$(cd "$SCRIPT_DIR/.." && pwd)}"
OUT="${2:-$HOME/Desktop/TradingView.command}"
TEMPLATE="$SCRIPT_DIR/launcher.template"

if [ ! -f "$TEMPLATE" ]; then
  echo "ERROR: template not found: $TEMPLATE" >&2
  exit 1
fi
if [ ! -d "$PROJECT_DIR/server" ]; then
  echo "ERROR: not a market-dashboard folder: $PROJECT_DIR" >&2
  exit 1
fi

mkdir -p "$(dirname "$OUT")"

# Replace the @PROJECT_DIR@ placeholder with the real path.
python3 - "$TEMPLATE" "$OUT" "$PROJECT_DIR" <<'PY'
import sys

template, out, project_dir = sys.argv[1:4]
with open(template, "r", encoding="utf-8") as fh:
    text = fh.read()
text = text.replace("@PROJECT_DIR@", project_dir)
with open(out, "w", encoding="utf-8") as fh:
    fh.write(text)
PY

chmod +x "$OUT"
echo "Launcher written to: $OUT"
echo "Project folder:      $PROJECT_DIR"
