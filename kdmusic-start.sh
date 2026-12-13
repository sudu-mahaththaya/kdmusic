#!/usr/bin/env bash
# KD Music — one-click start.
# Starts the included Jam relay on 127.0.0.1:8787 if nothing is answering
# there, points the app at it, and stops the relay again when the app
# closes. No configuration, no commands to remember.
#
# Override the relay with YTM_JAM_SERVER=ws://host:port (then no local
# relay is started). Extra arguments are passed to the app.
set -eu

# Resolve symlinks too (`kdmusic` in ~/.local/bin points here).
SRC=$(readlink -f "$0" 2>/dev/null || printf '%s' "$0")
DIR=$(CDPATH= cd -- "$(dirname -- "$SRC")" && pwd)
cd "$DIR"

export YTM_JAM_SERVER="${YTM_JAM_SERVER:-ws://127.0.0.1:8787}"

SERVER_PID=""
if [ "$YTM_JAM_SERVER" = "ws://127.0.0.1:8787" ]; then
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
