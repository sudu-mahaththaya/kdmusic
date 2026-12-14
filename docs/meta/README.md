<img src="assets/icon.svg" width="64" height="64" alt="">

# yt music — ytm-rs fork (chat + performance)

A fork of [grapedjuice/ytm-rs](https://github.com/grapedjuice/ytm-rs)
(a native YouTube Music desktop client in Rust/egui).
The clone lives in **`upstream/`** (its own git repo — commit and push
there, e.g. to your fork); this folder is the DeepAI Code workspace
around it.

**Workspace layout:** the KD Music products now live as standalone sibling
repos — desktop at `../kdmusic` (github.com/sudu-mahaththaya/kdmusic) and
Android at `../kdmusic-android` (github.com/sudu-mahaththaya/kdmusic-android).
This folder keeps only the meta docs plus the `upstream/` clone and the
`upstream-pr/` PR worktree.

## What changed in this fork (ready to release, v0.4.3)

**Chat in Listen together (Jam)** — `src/jam.rs`, `src/ui/jam.rs`,
`server/src/lib.rs`, `locales/en-US/jam.ftl`:

- A chat panel at the top of the room page (right under the share code):
  messages, a 500-character input, Enter or **Send** to post, focus kept
  in the field. Your own lines name in the accent color.
- Lines that arrive while you're on another page count up in the
  sidebar (`Listen together · N new`) until you open the page.
- The relay stamps sender id/name/time itself (clients can't forge
  them), strips control characters, trims, caps at 500 chars, ignores
  empty lines, and keeps the last 50 messages for late joiners
  (delivered in `welcome.chat`). Clients keep the newest 100, de-duped
  by id, in server-time order.
- Backwards compatible both ways: older clients skip the new message
  type; a new client talking to an older relay gets a friendly
  "Chat needs a newer jam server" notice and the room stays connected
  (`bad` errors no longer drop the socket — they never should have,
  the relay keeps it open for a single bad frame).

**Performance** (measured, debug profile, 120-song room state):

- Host state frames serialize **once** straight to the wire instead of
  building a `serde_json::Value` tree; the log line no longer
  serializes the whole state again just to count its kilobytes
  (size now comes from the send itself).
  Probe: 300 state serializations, old 473 ms → new 254 ms (**1.86×**).
- The jam event pump no longer allocates a `Vec` every frame while in
  a room (it drained nothing most frames).
- The relay serializes each broadcast **once per room**, not once per
  socket (a state goes to up to 16 people), and the member-list
  updates likewise.

**KD Music — the finished pack.** `./build-all.sh` (in `upstream/`)
builds app + Jam relay and packs them as
`target/kdmusic-<version>-all-linux-<arch>.tar.gz`, with the binaries
renamed for users: `kdmusic` (app), `kdmusic-jam` (relay) and
`start.sh`. `./start.sh` does everything itself — starts the included
relay, opens the app already pointed at it, stops the relay on exit —
so there is nothing to configure. `./install.sh` in the pack is the
easy installer (like upstream's: `~/.local/lib/kdmusic`, a `kdmusic`
command, app-menu entry with the blue KD Music logo, `--uninstall`
to remove) and KD Music opens as its own separate app. Roles: in a
room just two lovely roles: the host is the King, and can tap
Queen on one special person — a pink heart badge, synced to
everyone and shown in chat too. (Internally the crates/packages
still carry the upstream `ytm-rs` name; only the shipped pack is
rebranded. The profile/sign-ins are shared with any ytm-rs install.)

## Build, test, run

```sh
cd upstream
cargo build --release            # the app (see its README for system deps)
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked              # 1190 passed, 49 ignored
```

Verified for this release: clippy clean, full test suite green,
`cargo build --release --locked` succeeds, relay unit tests (6) green,
smoke-test client compiles/clippy-clean.

Try chat with two instances (dev hooks):

```sh
YTM_JAM_HOST=K7QZX9 ./target/debug/ytm-rs   # window 1: hosts the room
YTM_JAM_JOIN=K7QZX9 ./target/debug/ytm-rs   # window 2: joins it
# in either: YTM_JAM_SCRIPT chat lines also work, e.g.
# YTM_JAM_SCRIPT="5:chat=hello room" (no commas in the text)
```

## Deploy the chat relay

Chat needs the updated relay. The app points at
`wss://ytm-rs-jam.grapedjuice.workers.dev` by default, or
`$YTM_JAM_SERVER` if set. Two relays, both Rust, same protocol:

**Fully Rust, no Cloudflare (recommended)** — `upstream/jam-server/`
is the whole relay as one standalone binary: no Node, no Wrangler,
no account. Rooms live in memory (a restart forgets them).

```sh
cd upstream/jam-server
cargo build --release
./target/release/ytm-jam-server --addr 0.0.0.0:8787   # plain ws:// front it with TLS for wss://
YTM_JAM_SERVER=ws://127.0.0.1:8787 ./ytm-rs           # point the app at it
# verify parity with the Worker: cd ../server/smoke && JAM_URL=ws://127.0.0.1:8787 cargo run
```

**Cloudflare Worker** — `upstream/server/` (v0.2.0), Durable Objects,
to deploy your own:

```sh
cd upstream/server
npx wrangler dev        # local relay on ws://127.0.0.1:8787
# smoke (in server/smoke): cargo run   — covers chat broadcast,
# cleaning, sender echo, and history for late joiners
npx wrangler login && npx wrangler deploy
# point the app at it:
YTM_JAM_SERVER=wss://ytm-rs-jam.<your-subdomain>.workers.dev ./ytm-rs
```

Until the new relay is deployed, the app still works against the old
one — playback, queue and controls as before, and chat shows the
"newer jam server" notice instead of failing.

## Release checklist

- [x] `cargo clippy --locked --all-targets -- -D warnings`
- [x] `cargo test --locked` (app + relay)
- [x] `cargo build --release --locked`
- [x] Ran the app: Listen together page renders with the chat panel
      (off-screen dev screenshot).
- [x] Standalone Rust relay (`jam-server/`): unit tests + clippy green,
      and the full smoke suite passes against it unchanged (chat
      broadcast/cleaning/echo/history, rate limit, `/stats`, grace
      rejoin, host promotion, end). The sandbox could not reach the
      public Cloudflare relay, so a live run against that one still
      wants your deploy below.
- [ ] Deploy a relay (`jam-server/` binary anywhere, or `server/`
      via wrangler) so public rooms get chat
- [ ] Tag `v0.4.3` in `upstream/` after pushing to your fork
