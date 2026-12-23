#!/usr/bin/env bash
# run.sh — run the Go hash-on-handshake prototype.
# Usage:
#   ./run.sh [client options]
#
# Examples:
#   ./run.sh
#   ./run.sh -listen 10.89.0.1:51413 -allow 10.89.0.209/32 -debug -wire-debug
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$SCRIPT_DIR"
exec go run . "$@"
