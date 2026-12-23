#!/usr/bin/env bash
# run.sh — run the Python libtorrent example from this project directory.
# Usage:
#   ./run.sh <info-hash> [options]
#
# Env optional:
#   UV_PROJECT_ENVIRONMENT — uv environment path (default: /tmp/btr-venv)
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$SCRIPT_DIR"

export UV_PROJECT_ENVIRONMENT="${UV_PROJECT_ENVIRONMENT:-/tmp/btr-venv}"
exec uv run main.py "$@"
