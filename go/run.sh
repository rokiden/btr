#!/usr/bin/env bash
# run.sh — build the Go hash-on-handshake prototype into a temporary directory and run it.
# Usage:
#   ./run.sh [client options]
#
# Examples:
#   ./run.sh -listen 10.89.0.1:51413 -api-listen 10.89.0.1:51414 -data-dir /var/lib/btr-go-peer -allow 10.89.0.209/32
#   ./run.sh -listen 10.89.0.1:51413 -api-listen 10.89.0.1:51414 -data-dir /var/lib/btr-go-peer -allow 10.89.0.209/32 -debug -wire-debug
#
# Env optional:
#   BTR_TMP_ROOT — parent of the temporary build directory only (default: /tmp); it is not used for the
#                  relay data directory, which is selected solely by the required -data-dir flag
#
# Functions:
#   die            MESSAGE  print an error to stderr and exit 1
#   cleanup                 remove the temporary build directory (EXIT trap)
#   on_signal      SIG      record SIG and forward it to the running child
#   run_child      CMD...   run CMD, forwarding signals; return its exit status
#   signal_status  SIG      print the shell exit status for SIG (128 + number)
set -euo pipefail

##############################################################################
# functions
##############################################################################

# die #######################################################################
# Actions:
# - print "[Error] MESSAGE" to stderr
# - exit 1
# Usage:
#   die "go build failed"
die() { printf '\033[31m[Error]\033[0m %s\n' "$*" >&2; exit 1; }

# cleanup ###################################################################
# Actions:
# - remove BUILD_DIR when it was created
# Notes:
# - runs on every exit path, including build failure and signal-driven shutdown
# Usage:
#   trap cleanup EXIT
# shellcheck disable=SC2329 # invoked indirectly by the EXIT trap
cleanup() {
    [[ -z "$BUILD_DIR" ]] || rm -rf -- "$BUILD_DIR"
}

# on_signal #################################################################
# Actions:
# - record the signal name in RECEIVED
# - forward the signal to CHILD_PID while a child is running
# Notes:
# - a signal that arrives before the child starts is forwarded by run_child
# Usage:
#   trap 'on_signal TERM' TERM
# shellcheck disable=SC2329 # invoked indirectly by the INT/TERM/HUP traps
on_signal() {
    RECEIVED=$1
    if [[ -n "$CHILD_PID" ]]; then
        kill -s "$1" "$CHILD_PID" 2>/dev/null || true
    fi
}

# run_child #################################################################
# Actions:
# - start CMD in the background and record its pid in CHILD_PID
# - forward a signal recorded before the start
# - wait for CMD to exit, retrying after each trapped signal
# - return CMD's exit status (128 + N when it died from signal N)
# Notes:
# - bash wait returns early on a trapped signal while CMD still runs; kill -0 detects this
# Usage:
#   rc=0; run_child "$BIN" -listen 10.89.0.1:51413 || rc=$?
run_child() {
    local _rc=0
    "$@" &
    CHILD_PID=$!
    if [[ -n "$RECEIVED" ]]; then
        kill -s "$RECEIVED" "$CHILD_PID" 2>/dev/null || true
    fi
    while :; do
        _rc=0
        wait "$CHILD_PID" || _rc=$?
        kill -0 "$CHILD_PID" 2>/dev/null || break
    done
    CHILD_PID=""
    return "$_rc"
}

# signal_status ############################################################
# Actions:
# - print 128 plus the number of signal SIG
# Usage:
#   exit "$(signal_status INT)"
signal_status() { echo $((128 + $(kill -l "$1"))); }

##############################################################################
# variables
##############################################################################

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
BUILD_DIR=""
CHILD_PID=""
RECEIVED=""

##############################################################################
# main
##############################################################################

cd "$SCRIPT_DIR"
trap cleanup EXIT
# Bash cannot trap a signal that was ignored on entry: a non-interactive `cmd &` job starts with
# SIGINT ignored, and `nohup` ignores SIGHUP. Such a wrapper cannot forward those signals; send
# SIGTERM instead.
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM
trap 'on_signal HUP' HUP

BUILD_DIR=$(mktemp -d "${BTR_TMP_ROOT:-/tmp}/btr-go-peer-run.XXXXXX") \
    || die "cannot create build directory under ${BTR_TMP_ROOT:-/tmp}"
BIN="$BUILD_DIR/btr-go-peer"

rc=0
run_child go build -o "$BIN" . || rc=$?
if [[ -n "$RECEIVED" ]]; then
    exit "$(signal_status "$RECEIVED")"
fi
(( rc == 0 )) || die "go build failed with status $rc"

rc=0
run_child "$BIN" "$@" || rc=$?
exit "$rc"
