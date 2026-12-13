#!/bin/sh
# Install KD Music for this user, the easy way — one command:
#
#   curl -fsSL https://raw.githubusercontent.com/sudu-mahaththaya/kdmusic/main/linux/install.sh | sh
#
# It downloads the latest KD Music all-in-one pack (app + Jam relay) from
# GitHub Releases and installs it like the pack's own installer does:
# ~/.local/lib/kdmusic, a `kdmusic` command, and a "KD Music" entry with
# the blue logo in your app menu. Missing system libraries get installed
# with the package manager (that step asks for your password).
#
# Run from inside an extracted pack instead, and it installs that pack:
#   ./install.sh
# `install.sh --uninstall` removes it again.
set -e

repo=sudu-mahaththaya/kdmusic
lib=$HOME/.local/lib/kdmusic

if [ "$1" = "--uninstall" ] && [ -f "$lib/install.sh" ]; then
    exec "$lib/install.sh" --uninstall
fi

# The pack to install: beside this script, or (run from the web) the latest release.
here=$(cd "$(dirname "$0")" 2>/dev/null && pwd || true)
if [ ! -f "$here/kdmusic" ] || [ ! -f "$here/kdmusic-jam" ]; then
    arch=$(uname -m)
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    url=$(curl -fsSL "https://api.github.com/repos/$repo/releases/latest" \
        | grep -o "https://[^\"]*/kdmusic-[0-9][^\"/]*-all-linux-$arch\.tar\.gz" | head -n 1)
    [ -n "$url" ] || {
        echo "No KD Music Linux $arch download in the latest release yet."
        echo "Build it from source instead: clone the repo, run ./build-all.sh,"
        echo "then ./install.sh from the pack in target/pack/."
        exit 1
    }
    echo "Downloading $(basename "$url")"
    curl -fL# "$url" | tar -xz -C "$tmp"
    here=$(dirname "$(find "$tmp" -name kdmusic-jam -type f | head -n 1)")
fi

# The pack's own installer does the rest (files, menu entry, libraries).
exec "$here/install.sh"
