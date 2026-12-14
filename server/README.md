# ytm-rs Jam server

The relay behind ytm-rs "Jam" (listen together). It's a Cloudflare Worker written in Rust
with [workers-rs](https://github.com/cloudflare/workers-rs). Each room is one SQLite-backed
Durable Object, which means it runs on the Workers free plan. Audio never passes through
it. Every client streams from YouTube itself, and the server only relays small JSON control
messages. It also keeps the host's last state so late joiners can catch up.

## Fully Rust, no Cloudflare: the standalone binary

[`../jam-server/`](../jam-server/) is this same relay as one Rust binary (`ytm-jam-server`):
no Node, no Wrangler, no account — the whole stack (app + relay) stays Rust.

```sh
cd ../jam-server
cargo build --release
./target/release/ytm-jam-server --addr 0.0.0.0:8787   # or --port 8787 / $ADDR / $PORT
```

Point the app at it with `YTM_JAM_SERVER=ws://your-host:8787`. It speaks plain `ws://`,
so front it with a TLS terminator (Caddy, nginx, …) for `wss://`. Rooms and stats are
kept in memory: the 5-minute emptied-room grace, host promotion and the same `/stats`
shape all work the same, but a restart forgets every room (where the Worker keeps them
in Durable Objects). The smoke test passes against it unchanged:

```sh
cd ../server/smoke && JAM_URL=ws://127.0.0.1:8787 cargo run
```

## Deploy

You need Rust with the `wasm32-unknown-unknown` target (`rustup target add wasm32-unknown-unknown`)
and Node (for `npx`). Wrangler runs the build for you through `worker-build`.

```sh
cd server
npx wrangler login
npx wrangler deploy
```

The worker comes up at `https://ytm-rs-jam.<your-subdomain>.workers.dev`.

## Develop and test

```sh
npx wrangler dev              # serves ws://127.0.0.1:8787, no account needed
cd smoke && cargo run         # end-to-end smoke test against it (JAM_URL overrides the address)
```

## Metrics

The dashboard is [grapedjuice.github.io/ytm-rs/jam/stats](https://grapedjuice.github.io/ytm-rs/jam/stats/) (`site/jam/stats/`).
`GET /stats` returns aggregate JSON from a single `Stats` Durable Object: live rooms and
listeners (and the biggest room), totals (rooms created, joins, guest joins, rooms ended,
sessions and their average length), all-time peaks, and the last 30 days of rooms, joins
and peak listeners (UTC). It never includes room codes or names.

Rooms report on every join, leave and end, plus a heartbeat every 10 minutes while people
are in them. A room that stops reporting for 25 minutes drops out of the live counts (Stats sweeps every
5 minutes, so it can take up to 30), and `/stats` answers are reused for 20 seconds. Each
report is also logged as JSON (`{"jam": "create", "room": ..., "members": ...}`), so
Workers Logs can query it.

## Protocol (v1)

The client side is `src/jam.rs` (connection) and `src/ui/jam.rs` (sync). Here is a summary.

- **Codes** are 6 characters from `ABCDEFGHJKMNPQRSTUVWXYZ23456789`. Input is case-insensitive.
  Anything else gets HTTP 400.
- **Connect** with `GET /jam/{CODE}?create=1|0&name=<name>&v=1` as a WebSocket.
  - `create=1` makes you host. If the room has members, you get `taken`.
  - `create=0` joins. If the room doesn't exist, you get `not_found`. If you join an
    emptied room during its 5-minute grace period, you become host.
  - A room holds at most 16 members, after that you get `full`.
  - Names are trimmed and stripped of control characters, then cut to 32 chars.
    An empty name becomes "Guest".
- **Keepalive**: send the literal text `ping` and the runtime answers `pong` without waking
  the object.
- **Server to client** messages:
  - `welcome` holds you, host, control, members, the chat history, the stored state and tick, and the server time.
  - `members` goes out on every join, leave and host change.
  - `control` tells everyone whether guests may control playback.
  - `state` and `tick` are stamped with `ts` and go to everyone except the sender.
  - `req` reaches the host only.
  - `chat` goes to everyone, the sender included, stamped with the relay's `from`, `name` and `ts`.
  - `pong`, `error`, and `ended` round out the set.
- **Client to server**:
  - `ping {c}` is for clock sync.
  - Only the host can send `state`, `tick`, `control {on}` and `end`. Anyone else gets `denied`.
  - `req {cmd}` is forwarded to the host. `toggle`, `skip`, `prev`, `seek` and
    `jump` need guest control on (or a DJ/Mod role); `add` and `next` obey
    the host's queue switch.
  - `chat {id, text}`: anyone may send. The relay strips control characters, trims
    and cuts the text to 500 characters (an empty result is `bad`), keeps the given
    `id` if it's a plain one (up to 64 letters, digits, `-` or `_`), stamps the
    line, keeps the last 50 in storage for late joiners, and broadcasts it. Clients
    from before chat get an unreadable message they skip; a chat line sent to an
    older relay gets `bad` ("unknown message type"), which newer clients show as
    "chat needs a newer server" and stay connected.
  - `role {id, role}`: the host (the King) gives a member one special
    role — `queen`, `dj`, `mod` or `vip` — or takes it away with
    `role: null`. Everyone gets the whole map as `roles`, late joiners get
    it in `welcome`, and a role leaves with its member. Anyone else gets
    `denied`. DJ/Mod steering commands pass the `req` gate even when guest
    control is off, and the host app re-checks the sender's role. VIP (and
    DJ/Mod) skip the host's per-guest song cap.
  - `flair {flair}`: a member shows their own `partner` badge (`null`
    hides it). It only ever applies to the sender, lives in its own
    `flairs` map, and grants nothing.
  - `party {party}`: the host or a Mod sets the party name, topic, vibe
    (allowlisted), lock, member cap, slowmode and request-approval flag.
    A locked party refuses new joins (`locked`, close 4003) unless the
    joiner presents a live resume token.
  - `transfer {id}` (host only): hands the crown over. `mute {id, secs}`,
    `kick {id}`, `chatclear` and `pin {id}` are host/Mod actions; a Mod
    cannot touch the host, Queen, DJ or another Mod. A kick removes the
    member and their resume tombstone, so they never resurrect.
  - `react {e}` (allowlisted emoji, broadcast, never stored) and
    `presence {s}` (`playing`/`paused`/`buffering`, broadcast on change).
  - `req` kinds `remove`/`move` (by queue-entry id), `love` and
    `voteskip` are forwarded to the host, who authorizes them (owner or
    Mod for remove/move; love toggles, vote-skip needs a majority).
  - With `approval` on, a new guest's socket waits as *pending*: it gets
    `pending_approval`, the host gets the `pending` list, and only
    `ping`/`bye` pass. `admit {id, allow}` (host only) sends the welcome
    (allow) or a `rejected` error and close (deny); unanswered requests
    expire after a minute. Resume-token rejoins never wait.
  - `window {from}` asks the host for a queue slice starting at an
    absolute index; the host answers with `slice {to, off, slice}`
    (host only, unicast, songs cleaned like a state's). Guests fetch
    slices beyond their shared window so a promoted host carries the
    whole queue. `window_from` on a state says where its window starts.
  - Every `welcome` carries a single-use `resume` token. Presenting it
    (`?resume=`) within two minutes of a drop rejoins on the same member
    id — role, flair and queue ownership restored. A dropped *host* keeps
    the crown for a 60-second migration grace (`host_away` in `members`);
    after that the earliest-joined member takes over at the next *epoch*
    (stamped on `state`/`tick`), their assigned role stripped. A
    deliberate `bye` promotes at once. Note: guests hold the host's shared
    queue window (20 before, 100 after the playing song) plus whatever
    slices they fetched beyond it (see `window` above); a promoted host
    assembles the queue from the window and those slices, so songs past
    both (e.g. added while they were fetching) don't carry over.
  - `bye` leaves the room.
- **Errors** are `not_found`, `taken`, `full` and `bad`. These close the socket with
  4004, 4009, 4029 and 4000. `rate`, `denied`, and `bad` for a single bad frame keep the
  socket open.
- **Rules**:
  - Chat goes to the whole room, sender included; state and tick still skip the sender.
  - When the host leaves, the earliest-joined member becomes host.
  - When the room empties, the storage alarm wipes it 5 minutes later unless someone rejoins.
  - Each socket is rate-limited to a burst of 20 messages, refilling at 5/s.
  - Frames are capped at 256 KB.
