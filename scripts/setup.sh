#!/bin/bash
# One-time setup on a fresh Mac:
#   1. creates the Python virtualenv (.venv) and installs requirements.txt
#   2. builds frontend/dist if it is missing (needs Node.js + npm)
#   3. installs the desktop launcher (~/Desktop/TradingView.command)
#
# Usage:  cd market-dashboard && ./setup.sh

set -euo pipefail

cd "$(cd "$(dirname "$0")" && pwd)"
echo "==> Project: $PWD"

# --- Python 3.12 (preferred) or whatever python3 is available ---------------
PYTHON_BIN="${PYTHON_BIN:-python3.12}"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  PYTHON_BIN="$(command -v python3 || true)"
fi
if [ -z "$PYTHON_BIN" ]; then
  echo "ERROR: Python not found. Install Python 3.12 (e.g. 'brew install python@3.12') and re-run ./setup.sh" >&2
  exit 1
fi
PY_VER="$("$PYTHON_BIN" -c 'import sys; print("%d.%d.%d" % sys.version_info[:3])')"
echo "==> Python: $PYTHON_BIN ($PY_VER)"
case "$PY_VER" in
  3.12.*) ;;
  *) echo "WARNING: requirements.txt is pinned for Python 3.12; $PY_VER may fail to install." ;;
esac

# --- virtualenv + Python packages -------------------------------------------
if [ ! -x .venv/bin/python ]; then
  echo "==> Creating virtualenv .venv"
  "$PYTHON_BIN" -m venv .venv
fi
echo "==> Installing Python packages (requirements.txt)"
.venv/bin/python -m pip install --quiet --upgrade pip
.venv/bin/pip install --quiet -r requirements.txt

# --- frontend build (only when missing) --------------------------------------
if [ ! -f frontend/dist/index.html ]; then
  echo "==> Building frontend (npm install && npm run build)"
  if ! command -v npm >/dev/null 2>&1; then
    echo "ERROR: npm not found. Install Node.js (https://nodejs.org) or copy frontend/dist from the source Mac." >&2
    exit 1
  fi
  (cd frontend && npm install && npm run build)
else
  echo "==> frontend/dist already built (skipping)"
fi

# --- .env check ---------------------------------------------------------------
if [ ! -f .env ]; then
  echo "WARNING: .env not found. Create it next to this script with:"
  echo "  SHIOAJI_API_KEY=your_key"
  echo "  SHIOAJI_SECRET_KEY=your_secret"
else
  echo "==> .env found"
fi

mkdir -p data

# --- desktop launcher ----------------------------------------------------------
./scripts/make-launcher.sh "$PWD"

echo ""
echo "==> Setup complete."
echo "    Double-click ~/Desktop/TradingView.command to start the dashboard,"
echo "    or run:  .venv/bin/python -m uvicorn server.main:app --host 0.0.0.0 --port 8000"
