#!/bin/sh
# KD Music — build the finished all-in-one pack:
#   target/kdmusic-<version>-all-linux-<arch>.tar.gz
# containing:
#   kdmusic          the app (opens as its own app, blue logo)
#   kdmusic-jam      the Listen together (Jam) relay, fully Rust
#   start.sh         portable launcher: starts the relay, opens the app
#   install.sh       easy installer like ytm-rs's (menu entry + icon)
#   kdmusic.png      the blue KD Music logo
#   KD-MUSIC.txt     usage notes, README.md, LICENSE
# The per-platform installers (installer/, linux/, macos/) still ship the
# app alone under its internal name; this pack is the product as named
# and run by its users.
set -eu
cd "$(dirname "$0")"

version=$(grep -m1 '^version' Cargo.toml | cut -d'"' -f2)
arch=$(uname -m)

cargo build --release --locked
cargo build --release --locked --manifest-path jam-server/Cargo.toml

dir="target/pack/kdmusic-$version-all"
mkdir -p "$dir"
cp target/release/ytm-rs "$dir/kdmusic"
cp jam-server/target/release/ytm-jam-server "$dir/kdmusic-jam"
cp kdmusic-start.sh "$dir/start.sh"
cp kdmusic-install.sh "$dir/install.sh"
cp assets/kdmusic.png assets/kdmusic-256.png "$dir/"
cp README.md LICENSE "$dir/"
chmod +x "$dir/kdmusic" "$dir/kdmusic-jam" "$dir/start.sh" "$dir/install.sh"

cat > "$dir/KD-MUSIC.txt" <<'EOF'
KD Music — all-in-one pack (app + Jam relay, fully Rust, blue logo)

EASY INSTALL: run ./install.sh
  Installs KD Music like ytm-rs installs: app and Jam relay in
  ~/.local/lib/kdmusic, a `kdmusic` command, and a "KD Music" entry
  with the blue logo in your app menu. It opens as its own separate
  app (own icon and name), next to any ytm-rs install; your profile
  and sign-ins are shared and untouched. Remove it any time with
  ~/.local/lib/kdmusic/install.sh --uninstall

PORTABLE: run ./start.sh
  Starts the included Jam relay by itself, opens KD Music already
  connected to it, and stops the relay when you close the app.
  No install needed; delete the folder to remove it.

Listen together rooms have chat, and just two lovely roles: the
host is the King, and he can crown one special person as his
Queen — click Queen on her in the People list. The pink heart
badge shows in the list and in chat.

Just the app: ./kdmusic  (talks to the public relay by itself;
music playback never needs a server)

Another relay: YTM_JAM_SERVER=ws://host:port ./start.sh
Just the relay (for friends to connect to):
  ./kdmusic-jam --addr 0.0.0.0:8787
  Plain ws:// — put a TLS terminator in front for wss://.
EOF

pack="target/kdmusic-$version-all-linux-$arch.tar.gz"
tar -czf "$pack" -C target/pack "kdmusic-$version-all"
echo "packed: $pack"
ls -lh "$pack"
tar -tzf "$pack"
