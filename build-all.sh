#!/bin/sh
# KD Music — build the finished all-in-one pack:
#   target/kdmusic-<version>-all-linux-<arch>.tar.gz
# containing:
#   kdmusic          the app (opens as its own app, blue logo)
#   kdmusic-jam      the Listen together (Jam) relay, fully Rust
#   start.sh         portable launcher (public relay by default)
#   install.sh       easy installer like ytm-rs's (menu entry + icon)
#   kdmusic.png      the blue KD Music logo
#   KD-MUSIC.txt     usage notes, README.md, LICENSE
# The per-platform installers (installer/, linux/, macos/) still ship the
# app alone under its internal name; this pack is the product as named
# and run by its users.
set -eu
cd "$(dirname "$0")"

# Nightly releases set YTM_VERSION to the version they lead up to plus the
# build number; name the pack after it so the updater finds the right asset.
version=${YTM_VERSION:-$(grep -m1 '^version' Cargo.toml | cut -d'"' -f2)}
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
cp LICENSE linux/LICENSE-openssl.txt "$dir/"

# The pack's README is KD Music's own (the repo README.md is upstream's).
cat > "$dir/README.md" <<'EOF'
# KD Music

![KD Music logo](kdmusic.png)

A native, fast YouTube Music desktop client in Rust — no browser, no
Electron. KD Music adds room chat and party roles (King, Queen, DJ,
Mod, VIP, Partner) to Listen Together (Jam), and ships as one easy
all-in-one pack.

## Install on your device

Full guide with pictures: https://sudu-mahaththaya.github.io/kdmusic/site/#install

- **Linux** (this pack): `./install.sh` for a proper install, or
  `./start.sh` to just run it. Rooms and chat use the public KD Music
  relay by default. See KD-MUSIC.txt.
- **Windows**: download `kdmusic-setup-<version>.exe` from
  https://github.com/sudu-mahaththaya/kdmusic/releases and run it
  (More info -> Run anyway if SmartScreen warns). Portable zip there too.
- **macOS**: download the `kdmusic-setup-<version>-macos-<chip>.dmg`
  from Releases, drag KD Music to Applications, and right-click -> Open
  the first time (the app is not notarized yet).

## Listen together

Host a party, share the 6-letter code (or the copy-link), and friends
join from their KD Music — anywhere. Chat, reactions and roles are
built in: the host is the King; he can crown a Queen, hand the decks
to a DJ, appoint a Mod, VIP someone, or let the party approve join
requests. Anyone can show a Partner badge of their own.

## Credits

Based on [ytm-rs](https://github.com/grapedjuice/ytm-rs) by grapedjuice
and its contributors. Created and maintained by Sudu Mahaththaya.
Licensed under GPL-3.0 — see LICENSE.
EOF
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

Listen together parties have chat and reactions, and roles for
everyone: the host is the King, he can crown a Queen, hand the
decks to a DJ, appoint a Mod or VIP someone from the People list,
and anyone can show a Partner badge. Badges show in the list and
in chat. If the host drops, the party waits for them — then the
longest-waiting guest takes over.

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
