#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
VENV_DIR="${ORCA_IM_VENV:-$REPO_ROOT/.venv}"

if [ "$(uname -s)" != "Darwin" ]; then
  echo "Warning: orca-im-bridge is built for macOS first; LaunchAgent integration requires macOS." >&2
fi

find_orca_cli() {
  if [ -n "${ORCA_IM_ORCA_BIN:-}" ] && [ -x "$ORCA_IM_ORCA_BIN" ]; then
    printf '%s\n' "$ORCA_IM_ORCA_BIN"
    return 0
  fi
  if [ -n "${ORCA_CLI_COMMAND:-}" ] && [ -x "$ORCA_CLI_COMMAND" ]; then
    printf '%s\n' "$ORCA_CLI_COMMAND"
    return 0
  fi
  if command -v orca >/dev/null 2>&1; then
    command -v orca
    return 0
  fi
  for candidate in \
    "/Applications/Orca.app/Contents/Resources/bin/orca" \
    "$HOME/Applications/Orca.app/Contents/Resources/bin/orca"; do
    if [ -x "$candidate" ]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  return 1
}

find_python310() {
  local candidates=(
    "${ORCA_IM_PYTHON:-}"
    "$(command -v python3 2>/dev/null || true)"
    "/opt/homebrew/bin/python3"
    "/usr/local/bin/python3"
    "/Library/Frameworks/Python.framework/Versions/Current/bin/python3"
    "$(command -v python3.13 2>/dev/null || true)"
    "$(command -v python3.12 2>/dev/null || true)"
    "$(command -v python3.11 2>/dev/null || true)"
    "$(command -v python3.10 2>/dev/null || true)"
  )
  local py
  for py in "${candidates[@]}"; do
    [ -n "$py" ] && [ -x "$py" ] || continue
    if "$py" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 10) else 1)' >/dev/null 2>&1; then
      printf '%s\n' "$py"
      return 0
    fi
  done
  return 1
}

ORCA_BIN="$(find_orca_cli || true)"
if [ -z "$ORCA_BIN" ]; then
  echo "Error: Orca CLI not found. Please install Orca.app or set ORCA_CLI_COMMAND." >&2
  exit 1
fi
echo "Found Orca CLI: $ORCA_BIN"

PYTHON_BIN="$(find_python310 || true)"
if [ -n "$PYTHON_BIN" ]; then
  echo "Found Python >= 3.10: $PYTHON_BIN ($("$PYTHON_BIN" --version 2>&1))"
fi

if [ -n "$PYTHON_BIN" ] && "$PYTHON_BIN" -m pip --version >/dev/null 2>&1; then
  if [ ! -d "$VENV_DIR" ]; then
    "$PYTHON_BIN" -m venv "$VENV_DIR"
  fi
  "$VENV_DIR/bin/python3" -m pip install --upgrade pip >/dev/null
  "$VENV_DIR/bin/python3" -m pip install -e "$REPO_ROOT"
elif command -v uv >/dev/null 2>&1; then
  echo "Using uv to create isolated .venv and install editable package..."
  if [ -n "$PYTHON_BIN" ]; then
    uv venv --python "$PYTHON_BIN" --allow-existing "$VENV_DIR"
  else
    uv venv --python ">=3.10" --allow-existing "$VENV_DIR"
  fi
  uv pip install --python "$VENV_DIR/bin/python3" -e "$REPO_ROOT"
elif [ -n "$PYTHON_BIN" ]; then
  if [ ! -d "$VENV_DIR" ]; then
    "$PYTHON_BIN" -m venv "$VENV_DIR"
  fi
  "$VENV_DIR/bin/python3" -m ensurepip --upgrade
  "$VENV_DIR/bin/python3" -m pip install -e "$REPO_ROOT"
else
  echo "Error: Python >= 3.10 (or uv) is required. Install via Homebrew: brew install python" >&2
  exit 1
fi

chmod +x "$REPO_ROOT/bin/orca-im"

echo ""
echo "Installation complete!"
echo "  CLI binary: $VENV_DIR/bin/orca-im"
echo "  Wrapper:    $REPO_ROOT/bin/orca-im"
echo "Next:"
echo "  $REPO_ROOT/bin/orca-im discover"
echo "  $REPO_ROOT/bin/orca-im setup weixin --open-qr --install-service --install-skill --send-test"
