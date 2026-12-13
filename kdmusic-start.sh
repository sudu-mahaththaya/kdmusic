#!/usr/bin/env bash
# KD Music — one-click start.
# Uses the public KD Music relay by default, so rooms and chat work with
# friends anywhere. To use the included relay on this PC instead, run:
#   YTM_JAM_SERVER=ws://127.0.0.1:8787 ./start.sh
# (that starts the local relay while the app runs and stops it after).
# Any other YTM_JAM_SERVER=ws://host:port points the app at your relay.
# Extra arguments are passed to the app.
set -eu

# Resolve symlinks too (`kdmusic` in ~/.local/bin points here).
SRC=$(readlink -f "$0" 2>/dev/null || printf '%s' "$0")
DIR=$(CDPATH= cd -- "$(dirname -- "$SRC")" && pwd)
cd "$DIR"

SERVER_PID=""
# Only the exact local address opts into the included relay; unset means
# the app's built-in public relay.
if [ "${YTM_JAM_SERVER:-}" = "ws://127.0.0.1:8787" ]; then
    export YTM_JAM_SERVER
    if ! (exec 3<>/dev/tcp/127.0.0.1/8787) 2>/dev/null; then
        ./kdmusic-jam --addr 127.0.0.1:8787 >>kdmusic-jam.log 2>&1 &
        SERVER_PID=$!
        sleep 1
    fi
fi

cleanup() {
    if [ -n "$SERVER_PID" ]; then
        kill "$SERVER_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

./kdmusic "$@"
