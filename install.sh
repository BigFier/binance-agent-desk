#!/usr/bin/env bash
set -euo pipefail

# One-click installer for Binance Agent Desk (macOS / Linux)
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$REPO_ROOT"

WITH_DEV=0
SKIP_SETUP=0
AGENT_TARGET="all"

for arg in "$@"; do
  case "$arg" in
    --dev) WITH_DEV=1 ;;
    --skip-setup) SKIP_SETUP=1 ;;
    --target=*) AGENT_TARGET="${arg#*=}" ;;
  esac
done

echo ""
echo "=== Binance Agent Desk · One-Click Installer (Unix) ==="

# 1. Locate Python >= 3.11
PY_CMD=""
for cand in python3.12 python3.11 python3 python; do
  if command -v "$cand" >/dev/null 2>&1; then
    VER="$("$cand" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")' 2>/dev/null || true)"
    MAJ="${VER%%.*}"
    MIN="${VER#*.}"
    if [[ -n "$MAJ" && -n "$MIN" ]] && (( MAJ > 3 || (MAJ == 3 && MIN >= 11) )); then
      PY_CMD="$cand"
      echo "[1/4] Found Python $VER ($cand)"
      break
    fi
  fi
done

if [[ -z "$PY_CMD" ]]; then
  echo "ERROR: Python 3.11+ is required." >&2
  exit 1
fi

# 2. Create isolated .venv
if [[ ! -x "$REPO_ROOT/.venv/bin/python" ]]; then
  echo "[2/4] Creating virtual environment in .venv ..."
  "$PY_CMD" -m venv "$REPO_ROOT/.venv"
else
  echo "[2/4] Reusing existing virtual environment (.venv)"
fi

VENV_PY="$REPO_ROOT/.venv/bin/python"
DESK_BIN="$REPO_ROOT/.venv/bin/desk"

# 3. Install package
echo "[3/4] Installing dependencies and CLI/MCP entrypoints ..."
"$VENV_PY" -m pip install --upgrade pip --quiet
if [[ "$WITH_DEV" -eq 1 ]]; then
  "$VENV_PY" -m pip install -e ".[dev]" --quiet
else
  "$VENV_PY" -m pip install -e "." --quiet
fi

# 4. Initialize safe .env and agent adapters
if [[ ! -f "$REPO_ROOT/.env" ]]; then
  cp "$REPO_ROOT/.env.example" "$REPO_ROOT/.env"
  echo "[4/4] Created safe read-only .env from .env.example (BINANCE_TESTNET=true, ALLOW_TRADING=false)"
else
  echo "[4/4] Preserved existing .env"
fi

"$DESK_BIN" agent-init --target "$AGENT_TARGET" >/dev/null

echo ""
echo "Installation complete!"
echo "  Activate venv:  source .venv/bin/activate"
echo "  Setup wizard:   .venv/bin/desk setup"
echo "  Health check:   .venv/bin/desk doctor"
echo "  Start cockpit:  .venv/bin/desk cockpit --port 8890"
echo "  MCP server:     .venv/bin/desk-mcp"
echo ""

if [[ "$SKIP_SETUP" -eq 0 ]]; then
  "$DESK_BIN" setup
fi
