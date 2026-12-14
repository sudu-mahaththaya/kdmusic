<p align="center">
  <img src="assets/kdmusic.png" width="112" height="112" alt="KD Music logo">
</p>

# KD Music

A native, fast YouTube Music desktop client in Rust — no browser, no Electron.
KD Music adds **room chat** and the lovely **King & Queen** roles to Listen
Together (Jam), ships a **fully-Rust Jam relay**, and comes as one easy
all-in-one pack that sets everything up by itself.

Based on the excellent [ytm-rs](https://github.com/grapedjuice/ytm-rs) by
**grapedjuice** and its contributors (see [Credits](#credits)).

**Website:** https://sudu-mahaththaya.github.io/kdmusic/site/ ·
**Download:** [GitHub Releases](https://github.com/sudu-mahaththaya/kdmusic/releases)

## Features

- **Native desktop app** — home, search, library, playlists, uploads,
  downloads, themes, animated backgrounds, Discord presence, scrobbling.
- **Listen together (Jam)** — host a party, share the 6-letter code, and up
  to 16 people hear the same song at the same moment. Name the party, give
  it a vibe, lock it, and set how the queue is kept in order. If the host's
  connection drops, the party waits for them to come back — and hands the
  crown to the longest-waiting guest if they don't.
- **Room chat** — talk while you listen, with reactions, a pinned line and
  slowmode. The relay stamps who said what and when, keeps the last 50
  lines for late joiners, and unread lines count up in the sidebar while
  you're on another page.
- **Roles for the party** — the host is the **King** 👑. In the People list
  he can crown a **Queen** 💗, hand the decks to a **DJ**, appoint a
  **Mod** who can remove songs, mute and kick, or VIP someone past the
  queue cap. Anyone can also show a **Partner** badge of their own — yours
  to show or hide, with no powers attached.
- **Fully Rust, easy to share** — the all-in-one pack below includes the app
  *and* its Jam relay (`kdmusic-jam`). No server account needed for music;
  for rooms with friends, run the included relay on a PC or small server and
  both apps point at it.

## Get KD Music (Windows, Linux, macOS)

Full illustrated guide: <https://sudu-mahaththaya.github.io/kdmusic/site/#install> —
the short version per device:

### Windows

1. Download `kdmusic-setup-<version>.exe` from the newest
   [release](../../releases) (`-arm64` only for ARM Windows; most PCs use
   the plain one). On an older release with no setup exe yet, use the
   portable zip below instead.
2. Run it and click through Install. If SmartScreen warns (the app is not
   code-signed yet), click **More info → Run anyway**.
3. Open **KD Music** from the Start menu. It updates itself afterwards.

No installer handy? The portable zip on the same page works too: unzip it
anywhere and run `ytm-rs.exe` inside (yes, that file is KD Music) — it
also self-updates. Uninstall in Settings → Apps → KD Music.

### macOS

1. Download the disk image for your chip from the newest
   [release](../../releases): `kdmusic-setup-<version>-macos-aarch64.dmg`
   (Apple silicon) or `-macos-x86_64.dmg` (Intel). Older releases name the
   same file `ytm-rs-setup-…-macos-….dmg`.
2. Drag **KD Music** to Applications.
3. First launch: macOS warns the app is not notarized yet — right-click
   (Control-click) it in Applications → **Open** → **Open**. After that it
   just opens, and updates itself afterwards.

A portable zip is on the Releases page too (unzip anywhere; same
first-open step).

### Linux (x86_64)

**Easiest — one command:**
```sh
curl -fsSL https://raw.githubusercontent.com/sudu-mahaththaya/kdmusic/main/linux/install.sh | sh
```
This downloads the latest all-in-one pack (app + Jam relay) from GitHub
Releases and installs it for your user:

- app and relay in `~/.local/lib/kdmusic`, with `kdmusic` and `kdmusic-jam` commands;
- a **KD Music** entry with the blue logo in your app menu — it opens as its
  own separate app, beside any ytm-rs install (your sign-ins/profile are shared);
- any missing system libraries installed automatically with your package
  manager (the step asks for your password);
- remove it any time with `~/.local/lib/kdmusic/install.sh --uninstall`.

Or download `kdmusic-<version>-all-linux-x86_64.tar.gz` from the
[Releases](../../releases), extract it, then either:

**Install it properly (easy, recommended):**
```sh
./install.sh
```
This puts KD Music in `~/.local/lib/kdmusic`, adds a `kdmusic` command and a
**KD Music** entry with the blue logo in your app menu. Remove it any time
with `~/.local/lib/kdmusic/install.sh --uninstall`.

**Or just run it (portable):**
```sh
./start.sh
```
Opens KD Music connected to the public KD Music relay by default — rooms and
chat work with friends anywhere, nothing to configure. (To use the included
relay on this PC instead: `YTM_JAM_SERVER=ws://127.0.0.1:8787 ./start.sh`.)

## Listen together with friends

By default both apps talk to the public KD Music relay, so hosting/joining
just works — share the code and tap **Queen** on your special person. 💗

To use your own relay instead — on the same Wi-Fi: on one PC run
`./kdmusic-jam --addr 0.0.0.0:8787` and keep it open. On the other PC start
KD Music pointing at that PC
(`hostname -I` shows its address):
```sh
YTM_JAM_SERVER=ws://192.168.1.5:8787 kdmusic
```
Then host a room, share the code, and tap **Queen** on your special person in
the People list. 💗 The same works across the internet with the relay on any
always-on server both apps can reach.

## Build from source

See the upstream [Building from source](https://github.com/grapedjuice/ytm-rs#building-from-source)
notes for the system libraries each platform needs, then:
```sh
cargo build --release --locked     # the app
cargo test --locked                # full test suite
cargo clippy --locked --all-targets -- -D warnings
./build-all.sh                     # the finished all-in-one pack (app + relay)
```

## Credits

- **KD Music** — created and maintained by **Sudu Mahaththaya**.
- **Original app** — based on [ytm-rs](https://github.com/grapedjuice/ytm-rs),
  created by **grapedjuice**, with thanks to all the ytm-rs contributors for
  the code this stands on.
- Upstream acknowledgements carry over: [egui](https://github.com/emilk/egui)
  for the interface, rodio and Symphonia for audio, YouTube Music's own web
  API for browsing and library, theme presets adapted from Better Lyrics,
  fingerprinting code from SongRec, and the Inter / DM Sans / Lucide
  fonts and icons.

## License

KD Music is licensed under [GPL-3.0](LICENSE), the same license as the
original ytm-rs code it is based on.
