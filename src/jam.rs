//! Listen together ("Jam"): a room on a small relay server (`server/`) that keeps
//! everyone on the same song at the same moment.
//!
//! No audio goes through the server: each member streams the song from YouTube like
//! any other. The host's app is the authority: it sends the queue and play state, and
//! guests follow it. Guests' requests (add a song, and pause/skip/seek when the host
//! allows it) go to the host, which applies them and sends the new state.
//!
//! The socket lives on the backend's tokio runtime; the UI talks to it through
//! channels and is woken when something arrives.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crossbeam_channel::{Receiver, Sender, unbounded};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::model::Track;

/// The relay: KD Music's own public relay (chat and the Queen role included,
/// so a code from any KD Music copy joins anywhere). `YTM_JAM_SERVER`
/// overrides it (e.g. `ws://127.0.0.1:8787` for the included local relay).
const SERVER: &str = "wss://kdmusic-jam.sudu-mahaththaya.workers.dev";

/// Room codes: no 0/O, 1/I/L, so they survive being read out loud.
pub const ALPHABET: &str = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
pub const CODE_LEN: usize = 6;

/// Link that opens the app (through the KD Music website) and joins the room.
pub fn share_link(code: &str) -> String {
    format!("https://sudu-mahaththaya.github.io/kdmusic/site/jam/?c={code}")
}

/// A fresh random room code.
pub fn new_code() -> String {
    use std::hash::{BuildHasher, Hasher};
    // RandomState is seeded randomly per process; mix in the time for each call.
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos());
    let mut n = h.finish();
    let chars = ALPHABET.as_bytes();
    (0..CODE_LEN)
        .map(|_| {
            let c = chars[(n % chars.len() as u64) as usize] as char;
            n /= chars.len() as u64;
            c
        })
        .collect()
}

/// `code` cleaned up (case, spaces, dashes) if it's a valid room code: the 6 characters
/// themselves, or Morphe Music's 8-character form of them, `JM` in front (`JMAB-C234`).
pub fn normalize_code(code: &str) -> Option<String> {
    let c: String = code.chars().filter(|c| !c.is_whitespace() && *c != '-').collect::<String>().to_ascii_uppercase();
    let key = if c.len() == CODE_LEN + 2 { c.strip_prefix("JM")? } else { &c };
    (key.len() == CODE_LEN && key.chars().all(|ch| ALPHABET.contains(ch))).then(|| key.to_owned())
}

#[derive(Clone, Debug, Deserialize)]
pub struct Member {
    pub id: String,
    pub name: String,
}

/// The one special role the host can give a member: the Queen, shown with
/// her own icon and color in the room. The host is the King and keeps the
/// crown, so a room has exactly two roles, never more.
pub const ROLE_QUEEN: &str = "queen";

pub fn role_known(role: &str) -> bool {
    role == ROLE_QUEEN
}

/// The roles worth keeping from a relay's map: known ones, for members still here.
fn clean_roles(roles: HashMap<String, String>) -> HashMap<String, String> {
    roles.into_iter().filter(|(_, role)| role_known(role)).collect()
}

/// An added occurrence of a song in the room's queue.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueueEntry {
    pub id: String,
    pub owner: String,
    pub by: Option<String>,
}

impl QueueEntry {
    pub fn new(owner: String, by: Option<String>) -> Self {
        Self { id: uuid::Uuid::new_v4().to_string(), owner, by }
    }
}

/// The host's queue and playback, as sent to guests.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RoomState {
    pub queue: Vec<Track>,
    pub index: usize,
    /// Who added which song (by video ID), for songs guests added.
    #[serde(default)]
    pub by: HashMap<String, String>,
    /// Which member added which song (video ID → member ID), for the per-guest cap.
    #[serde(default)]
    pub owner: HashMap<String, String>,
    /// Occurrence metadata aligned with queue rows. The maps are for older clients.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<Option<QueueEntry>>,
    pub vid: String,
    /// Position in ms at `ts`.
    pub pos: u64,
    pub playing: bool,
    /// Set by the host. Missing (older hosts): the old fixed cap.
    #[serde(default)]
    pub guest_waiting: GuestCap,
}

/// Songs one guest may have waiting in the queue at once. Sent as a number, or `null`
/// for no limit. Defaults to 5, the cap before hosts could pick one (#775).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GuestCap(Option<u32>);

impl GuestCap {
    pub const UNLIMITED: Self = Self(None);

    pub const fn songs(n: u32) -> Self {
        Self(Some(n))
    }

    /// The cap, or `None` when there's no limit.
    pub fn limit(self) -> Option<u32> {
        self.0
    }
}

impl Default for GuestCap {
    fn default() -> Self {
        Self::songs(5)
    }
}

/// Where playback is, without the queue (the host's periodic heartbeat).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Tick {
    pub vid: String,
    pub pos: u64,
    pub playing: bool,
}

impl Tick {
    /// Position now, given when (locally) it was at `pos`.
    pub fn position_at(&self, at: Instant) -> Duration {
        let pos = Duration::from_millis(self.pos);
        if self.playing { pos + at.elapsed() } else { pos }
    }
}

/// Longest chat message, in characters. The relay enforces the same.
pub const MAX_CHAT_CHARS: usize = 500;
/// Chat messages kept on screen; older ones fall off.
pub const CHAT_KEPT: usize = 100;

/// One line of the room chat. `from` and `name` are the relay's, not the sender's
/// claim: it stamps both, and `ts` is its clock in ms.
#[derive(Clone, Debug, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub from: String,
    pub name: String,
    pub text: String,
    #[serde(default)]
    pub ts: i64,
}

/// A chat text as it may be shown: control characters out, trimmed, cut to
/// `MAX_CHAT_CHARS`. `None` when nothing is left.
pub fn clean_chat(text: &str) -> Option<String> {
    let plain: String = text.chars().filter(|c| !c.is_control()).collect();
    let plain = plain.trim();
    (!plain.is_empty()).then(|| plain.chars().take(MAX_CHAT_CHARS).collect())
}

/// What a guest asks the host to do.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "k", rename_all = "lowercase")]
pub enum Cmd {
    Add { track: Track },
    /// Play next.
    Next { track: Track },
    Toggle,
    Skip,
    Prev,
    Seek { pos: u64 },
    Jump { index: usize },
}

impl Cmd {
    /// Only allowed while the host lets everyone control playback.
    pub fn is_control(&self) -> bool {
        !matches!(self, Cmd::Add { .. } | Cmd::Next { .. })
    }
}

#[derive(Debug)]
pub enum Event {
    /// Joined (or rejoined after a dropped connection).
    Welcome { you: String, host: String, control: bool, queue: bool, members: Vec<Member>, roles: HashMap<String, String>, chat: Vec<ChatMessage> },
    Members { host: String, members: Vec<Member> },
    /// The host's special roles, by member id (everyone gets the whole map).
    Roles { roles: HashMap<String, String> },
    /// What guests may do: control playback, add songs.
    Control { on: bool, queue: bool },
    /// The host's state; `Instant` is when (locally) playback was at `state.pos`.
    State(RoomState, Instant),
    Tick(Tick, Instant),
    /// For the host: a guest's request.
    Req { from: String, name: String, cmd: Cmd },
    /// A line of room chat, the sender's own included (the relay echoes it).
    Chat(ChatMessage),
    /// A request the server turned down (`denied`, `rate`, `bad`), the room keeps going.
    Notice(String),
    /// The connection is gone for good: a reason to show.
    Closed(String),
    Reconnecting,
}

enum Out {
    Text(String),
    Leave,
}

pub struct Jam {
    pub code: String,
    out: mpsc::UnboundedSender<Out>,
    events: Receiver<Event>,
}

impl Jam {
    /// Channel-backed connection for checking the UI's outbound commands without a relay.
    #[cfg(test)]
    pub(crate) fn test_connection() -> (Jam, impl FnMut() -> Vec<serde_json::Value>) {
        let (out, mut commands) = mpsc::unbounded_channel();
        let (_, events) = unbounded();
        let conn = Jam { code: "ABC234".into(), out, events };
        let read = move || {
            std::iter::from_fn(|| commands.try_recv().ok())
                .map(|m| match m { Out::Text(t) => serde_json::from_str(&t).unwrap(), Out::Leave => serde_json::json!({ "t": "bye" }) })
                .collect()
        };
        (conn, read)
    }

    /// Connect to room `code`: `create` starts it (we're the host), otherwise join.
    pub fn start(backend: &crate::backend::Backend, code: String, create: bool, name: String) -> Jam {
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        let (ev_tx, ev_rx) = unbounded();
        let wake = backend.clone();
        let task = Conn { code: code.clone(), create, name, events: ev_tx, wake: Arc::new(move || wake.wake()), offset: Arc::new(AtomicI64::new(0)) };
        backend.spawn(task.run(out_rx));
        Jam { code, out: out_tx, events: ev_rx }
    }

    pub fn try_recv(&self) -> Option<Event> {
        self.events.try_recv().ok()
    }

    fn send(&self, v: serde_json::Value) {
        let _ = self.out.send(Out::Text(v.to_string()));
    }

    /// One serialization straight to the wire, where `send` would first build a
    /// `Value` tree. State is the big one (up to 120 songs) and goes out per change.
    fn send_tagged<T: Serialize>(&self, kind: &str, v: &T) -> usize {
        #[derive(Serialize)]
        struct Stamped<'a, T: Serialize> {
            t: &'a str,
            #[serde(flatten)]
            v: &'a T,
        }
        match serde_json::to_string(&Stamped { t: kind, v }) {
            Ok(s) => {
                let len = s.len();
                let _ = self.out.send(Out::Text(s));
                len
            }
            Err(_) => 0,
        }
    }

    /// The frame's size in bytes (0 when it could not be written), for the host's log.
    pub fn send_state(&self, s: &RoomState) -> usize {
        self.send_tagged("state", s)
    }

    pub fn send_tick(&self, t: &Tick) {
        self.send_tagged("tick", t);
    }

    /// A line of room chat. The relay stamps who sent it and echoes it to everyone,
    /// the sender included, so nothing is shown until it comes back.
    pub fn send_chat(&self, text: &str) -> bool {
        let Some(text) = clean_chat(text) else { return false };
        self.send(serde_json::json!({ "t": "chat", "id": uuid::Uuid::new_v4().to_string(), "text": text }));
        true
    }

    /// Host: give a member a special role (`dj`, `vip`), or take it away (`None`).
    pub fn set_role(&self, member: &str, role: Option<&str>) {
        self.send(serde_json::json!({ "t": "role", "id": member, "role": role }));
    }

    /// Host: let guests control playback (`on`) and add songs (`queue`).
    pub fn set_control(&self, on: bool, queue: bool) {
        self.send(serde_json::json!({ "t": "control", "on": on, "queue": queue }));
    }

    pub fn request(&self, cmd: Cmd) {
        self.send(serde_json::json!({ "t": "req", "cmd": cmd }));
    }

    /// Host: close the room for everyone.
    pub fn end(&self) {
        self.send(serde_json::json!({ "t": "end" }));
    }

    pub fn leave(&self) {
        let _ = self.out.send(Out::Leave);
    }
}

impl Drop for Jam {
    fn drop(&mut self) {
        self.leave();
    }
}

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "lowercase")]
enum In {
    Welcome {
        you: String,
        host: String,
        control: bool,
        #[serde(default = "yes")]
        queue: bool,
        members: Vec<Member>,
        #[serde(default)]
        roles: HashMap<String, String>,
        #[serde(default)]
        chat: Vec<ChatMessage>,
        state: Option<Stamped<RoomState>>,
        tick: Option<Stamped<Tick>>,
        now: i64,
    },
    Members { host: String, members: Vec<Member> },
    Roles {
        #[serde(default)]
        roles: HashMap<String, String>,
    },
    Control {
        on: bool,
        #[serde(default = "yes")]
        queue: bool,
    },
    State(Stamped<RoomState>),
    Tick(Stamped<Tick>),
    Req { from: String, name: String, cmd: Cmd },
    Chat(ChatMessage),
    Pong { c: i64, s: i64 },
    Error { code: String, msg: Option<String> },
    Ended,
}

impl In {
    /// The message with every song in it checked (see `peer_track`): `None` when one
    /// fails, since a queue missing a song would no longer match its index.
    fn checked(self) -> Option<Self> {
        Some(match self {
            In::Welcome { you, host, control, queue, members, roles, chat, state, tick, now } => {
                let roles = clean_roles(roles);
                let state = match state {
                    Some(s) => Some(Stamped { v: s.v.checked()?, ts: s.ts }),
                    None => None,
                };
                let chat = chat.into_iter().filter_map(checked_chat).collect();
                In::Welcome { you, host, control, queue, members, roles, chat, state, tick, now }
            }
            In::State(s) => In::State(Stamped { v: s.v.checked()?, ts: s.ts }),
            In::Req { from, name, cmd: Cmd::Add { track } } => In::Req { from, name, cmd: Cmd::Add { track: peer_track(track)? } },
            In::Req { from, name, cmd: Cmd::Next { track } } => In::Req { from, name, cmd: Cmd::Next { track: peer_track(track)? } },
            In::Chat(m) => In::Chat(checked_chat(m)?),
            In::Roles { roles } => In::Roles { roles: clean_roles(roles) },
            m => m,
        })
    }
}

/// A chat line as it may be shown (see `clean_chat`); `None` when empty. The relay
/// already cleaned it, but a line in the welcome history could come from storage a
/// member filled before that, so check again on the way in.
fn checked_chat(mut m: ChatMessage) -> Option<ChatMessage> {
    m.text = clean_chat(&m.text)?;
    Some(m)
}

impl RoomState {
    fn checked(mut self) -> Option<Self> {
        if !self.vid.is_empty() && !is_video_id(&self.vid) {
            return None;
        }
        self.queue = self.queue.into_iter().map(peer_track).collect::<Option<_>>()?;
        if !self.entries.is_empty() {
            let mut ids = std::collections::HashSet::new();
            if self.entries.len() != self.queue.len() || !self.entries.iter().flatten().all(|e| !e.id.is_empty() && ids.insert(&e.id)) {
                return None;
            }
        }
        Some(self)
    }
}

/// A song from another member of the room, who could send anything: only a YouTube
/// video ID, which ends up in file names, and only pictures from YouTube's own image
/// hosts over https, which are fetched and handed to the system's media controls.
fn peer_track(mut t: Track) -> Option<Track> {
    if !is_video_id(&t.id) || t.stands_for.as_deref().is_some_and(|v| !is_video_id(v)) {
        return None;
    }
    t.thumbs.retain(|th| youtube_image(&th.url));
    Some(t)
}

/// 11 letters, digits, `-` or `_`.
pub fn is_video_id(id: &str) -> bool {
    id.len() == 11 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// An https link to one of the hosts YouTube's pictures come from.
fn youtube_image(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://") else { return false };
    let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let ours = |domain: &str| host == domain || host.strip_suffix(domain).is_some_and(|sub| sub.ends_with('.'));
    host.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-') && (ours("ytimg.com") || ours("googleusercontent.com") || ours("ggpht.com"))
}

#[derive(Deserialize)]
struct Stamped<T> {
    #[serde(flatten)]
    v: T,
    ts: i64,
}

fn yes() -> bool {
    true
}

/// Why a connection ended.
enum End {
    /// Left, or the room ended: nothing to show or retry.
    Done(Option<String>),
    /// The server refused us (bad code, full...): show it, don't retry.
    Refused(String),
    /// The network dropped: try again.
    Dropped(String),
}

struct Conn {
    code: String,
    create: bool,
    name: String,
    events: Sender<Event>,
    wake: Arc<dyn Fn() + Send + Sync>,
    /// Server clock minus ours, in ms.
    offset: Arc<AtomicI64>,
}

impl Conn {
    fn emit(&self, e: Event) {
        let _ = self.events.send(e);
        (self.wake)();
    }

    /// When (locally) the server time `ts` was.
    fn local_instant(&self, ts: i64) -> Instant {
        let age = ((crate::unix_ms() as i64) + self.offset.load(Ordering::Relaxed) - ts).clamp(0, 60_000);
        Instant::now() - Duration::from_millis(age as u64)
    }

    async fn run(mut self, mut out: mpsc::UnboundedReceiver<Out>) {
        let mut retries = 0;
        loop {
            let started = Instant::now();
            let end = self.session(&mut out).await;
            // Drops spread over a long jam shouldn't add up to giving up.
            if started.elapsed() > Duration::from_secs(120) {
                retries = 0;
            }
            match end {
                End::Done(msg) => {
                    if let Some(m) = msg {
                        self.emit(Event::Closed(m));
                    }
                    return;
                }
                End::Refused(msg) => {
                    self.emit(Event::Closed(msg));
                    return;
                }
                End::Dropped(e) => {
                    log::warn!("jam: connection dropped: {e}");
                    // The room survives a few minutes without anyone in it; rejoin it.
                    self.create = false;
                    retries += 1;
                    if retries > 6 {
                        self.emit(Event::Closed(crate::tr!("jam-connection-lost").to_owned()));
                        return;
                    }
                    self.emit(Event::Reconnecting);
                    tokio::time::sleep(Duration::from_secs(2 * retries)).await;
                    // Leaving while reconnecting.
                    if matches!(out.try_recv(), Ok(Out::Leave)) || out.is_closed() {
                        return;
                    }
                }
            }
        }
    }

    async fn session(&mut self, out: &mut mpsc::UnboundedReceiver<Out>) -> End {
        let base = std::env::var("YTM_JAM_SERVER").unwrap_or_else(|_| SERVER.to_owned());
        let create = if self.create { "1" } else { "0" };
        let url = url::Url::parse_with_params(&format!("{}/jam/{}", base.trim_end_matches('/'), self.code), [("create", create), ("name", &self.name), ("v", "1")]);
        // Through the proxy setting, like everything else.
        let connect = async {
            let u = url?;
            let host = u.host_str().unwrap_or_default().to_owned();
            let port = u.port_or_known_default().unwrap_or(443);
            let tcp = crate::proxy::connect(&host, port).await?;
            anyhow::Ok(tokio_tungstenite::client_async_tls(u.as_str(), tcp).await?)
        };
        let ws = match tokio::time::timeout(Duration::from_secs(10), connect).await {
            Ok(Ok((ws, _))) => ws,
            Ok(Err(e)) => return End::Dropped(e.to_string()),
            Err(_) => return End::Dropped("timed out".into()),
        };
        let (mut tx, mut rx) = ws.split();
        let mut keepalive = tokio::time::interval(Duration::from_secs(25));
        keepalive.tick().await;
        // Clock sync: a few pings right after joining; the quickest round trip wins.
        let mut sync = tokio::time::interval(Duration::from_millis(200));
        let mut pings_left = 0u32;
        let mut best_rtt = i64::MAX;
        let mut last_rx = Instant::now();
        loop {
            tokio::select! {
                msg = out.recv() => match msg {
                    Some(Out::Text(t)) => {
                        if let Err(e) = tx.send(Message::text(t)).await {
                            return End::Dropped(e.to_string());
                        }
                    }
                    Some(Out::Leave) | None => {
                        let _ = tx.send(Message::text(r#"{"t":"bye"}"#)).await;
                        let _ = tx.close().await;
                        return End::Done(None);
                    }
                },
                _ = keepalive.tick() => {
                    // The server answers every ping; silence means the connection is dead.
                    if last_rx.elapsed() > Duration::from_secs(60) {
                        return End::Dropped("no reply from the server".into());
                    }
                    if let Err(e) = tx.send(Message::text("ping")).await {
                        return End::Dropped(e.to_string());
                    }
                }
                _ = sync.tick(), if pings_left > 0 => {
                    pings_left -= 1;
                    let _ = tx.send(Message::text(format!(r#"{{"t":"ping","c":{}}}"#, crate::unix_ms()))).await;
                }
                msg = rx.next() => {
                    last_rx = Instant::now();
                    let text = match msg {
                        Some(Ok(Message::Text(t))) => t,
                        Some(Ok(Message::Close(_))) | None => return End::Dropped("closed by server".into()),
                        Some(Ok(_)) => continue,
                        Some(Err(e)) => return End::Dropped(e.to_string()),
                    };
                    if text.as_str() == "pong" {
                        continue;
                    }
                    let Ok(m) = serde_json::from_str::<In>(&text) else {
                        log::warn!("jam: unreadable message {text}");
                        continue;
                    };
                    // What other members sent is checked before anything uses it.
                    let Some(m) = m.checked() else {
                        log::warn!("jam: dropped a message with a song that isn't a YouTube video");
                        continue;
                    };
                    match m {
                        In::Welcome { you, host, control, queue, members, roles, chat, state, tick, now } => {
                            // A first guess until the pings answer.
                            self.offset.store(now - (crate::unix_ms() as i64), Ordering::Relaxed);
                            pings_left = 5;
                            self.create = false;
                            self.emit(Event::Welcome { you, host, control, queue, members, roles: clean_roles(roles), chat });
                            if let Some(s) = state {
                                let at = self.local_instant(s.ts);
                                self.emit(Event::State(s.v, at));
                            }
                            if let Some(t) = tick {
                                let at = self.local_instant(t.ts);
                                self.emit(Event::Tick(t.v, at));
                            }
                        }
                        In::Members { host, members } => self.emit(Event::Members { host, members }),
                        In::Roles { roles } => self.emit(Event::Roles { roles: clean_roles(roles) }),
                        In::Control { on, queue } => self.emit(Event::Control { on, queue }),
                        In::State(s) => {
                            let at = self.local_instant(s.ts);
                            self.emit(Event::State(s.v, at));
                        }
                        In::Tick(t) => {
                            let at = self.local_instant(t.ts);
                            self.emit(Event::Tick(t.v, at));
                        }
                        In::Req { from, name, cmd } => self.emit(Event::Req { from, name, cmd }),
                        In::Chat(m) => self.emit(Event::Chat(m)),
                        In::Pong { c, s } => {
                            let rtt = (crate::unix_ms() as i64) - c;
                            if rtt >= 0 && rtt < best_rtt {
                                best_rtt = rtt;
                                self.offset.store(s - (c + rtt / 2), Ordering::Relaxed);
                            }
                        }
                        In::Error { code, msg } => {
                            let text = match code.as_str() {
                                "not_found" => crate::tr!("jam-not-found").to_owned(),
                                "taken" => crate::tr!("jam-code-taken").to_owned(),
                                "full" => crate::tr!("jam-full").to_owned(),
                                // The relay says why in English: the reasons it gives, in the app's language.
                                "denied" => match msg.as_deref() {
                                    Some("Only the host can control playback") => crate::tr!("jam-host-only-playback").to_owned(),
                                    Some("The host turned off adding songs") => crate::tr!("jam-adding-off").to_owned(),
                                    Some(m) if !m.eq_ignore_ascii_case("only the host can do that") => m.to_owned(),
                                    _ => crate::tr!("jam-host-only").to_owned(),
                                },
                                "rate" => crate::tr!("jam-slow-down").to_owned(),
                                // A relay from before chat answers a chat line this way.
                                "bad" if msg.as_deref() == Some("unknown message type") => crate::tr!("jam-chat-unsupported").to_owned(),
                                "bad" => msg.unwrap_or_else(|| code.clone()),
                                _ => msg.unwrap_or(code.clone()),
                            };
                            // `bad` is one refused frame; the relay keeps the socket open for it.
                            if matches!(code.as_str(), "denied" | "rate" | "bad") {
                                self.emit(Event::Notice(text));
                            } else {
                                return End::Refused(text);
                            }
                        }
                        In::Ended => return End::Done(Some(crate::tr!("jam-host-ended").to_owned())),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes() {
        for _ in 0..50 {
            let c = new_code();
            assert_eq!(normalize_code(&c).as_deref(), Some(c.as_str()));
            assert_eq!(normalize_code(&format!("JM{c}")).as_deref(), Some(c.as_str()));
        }
        assert_eq!(normalize_code(" abc-234 ").as_deref(), Some("ABC234"));
        // Morphe Music's form: JM in front, with or without its hyphen, any case.
        assert_eq!(normalize_code(" jmab-c234 ").as_deref(), Some("ABC234"));
        assert_eq!(normalize_code("JMABC234").as_deref(), Some("ABC234"));
        // A plain code may start with JM itself.
        assert_eq!(normalize_code("JMAB23").as_deref(), Some("JMAB23"));
        assert_eq!(normalize_code("JMJMAB23").as_deref(), Some("JMAB23"));
        assert_eq!(normalize_code("XXAB-C234"), None);
        assert_eq!(normalize_code("JMAB-C23O"), None);
        assert_eq!(normalize_code("JMABC2345"), None);
        assert_eq!(normalize_code("ABC23O"), None);
        assert_eq!(normalize_code("ABC2345"), None);
    }

    #[test]
    fn songs_from_the_room_are_checked() {
        let song = |id: &str, thumb: &str| Track { id: id.into(), thumbs: vec![crate::model::Thumb { url: thumb.into(), width: 60, height: 60 }], ..Default::default() };
        let ok = "https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg";
        assert!(peer_track(song("dQw4w9WgXcQ", ok)).is_some_and(|t| t.thumbs.len() == 1));
        // An ID that would be a path, or anything that isn't a video ID.
        for id in ["../../../../x", r"C:\Windows\x", r"\\host\share\x", "/tmp/ytmrs-poc", "dQw4w9WgXcQ/", "short", ""] {
            assert!(peer_track(song(id, ok)).is_none(), "{id}");
        }
        // Pictures from anywhere else are dropped; the song stays.
        for url in [
            r"file://\\host\share\a.jpg",
            "http://i.ytimg.com/vi/x/a.jpg",
            "https://evil.example/a.jpg",
            "https://ytimg.com.evil.example/a.jpg",
            "https://evilytimg.com/a.jpg",
            "https://user@i.ytimg.com/a.jpg",
            "https://i.ytimg.com:8080/a.jpg",
            "https://127.0.0.1/a.jpg",
        ] {
            assert!(peer_track(song("dQw4w9WgXcQ", url)).is_some_and(|t| t.thumbs.is_empty()), "{url}");
        }
        assert!(youtube_image("https://lh3.googleusercontent.com/abc=w120"));
        assert!(youtube_image("https://yt3.ggpht.com/abc"));
        // One bad song drops the whole state, whose index counts its queue.
        let state = |q: Vec<Track>| RoomState { queue: q, vid: "dQw4w9WgXcQ".into(), ..Default::default() };
        assert!(state(vec![song("dQw4w9WgXcQ", ok)]).checked().is_some());
        assert!(state(vec![song("dQw4w9WgXcQ", ok), song("../x", ok)]).checked().is_none());
        assert!(RoomState { vid: "../x".into(), ..Default::default() }.checked().is_none());
        let req = |track| In::Req { from: "a".into(), name: "Sam".into(), cmd: Cmd::Add { track } };
        assert!(req(song("../../x", ok)).checked().is_none());
        assert!(req(song("dQw4w9WgXcQ", ok)).checked().is_some());
    }

    #[test]
    fn parses_server_messages() {
        let m: In = serde_json::from_str(r#"{"t":"tick","vid":"x","pos":1200,"playing":true,"ts":5}"#).unwrap();
        assert!(matches!(m, In::Tick(Stamped { ts: 5, .. })));
        let m: In = serde_json::from_str(r#"{"t":"req","from":"a","name":"Sam","cmd":{"k":"seek","pos":3000}}"#).unwrap();
        assert!(matches!(m, In::Req { cmd: Cmd::Seek { pos: 3000 }, .. }));
        let m: In = serde_json::from_str(r#"{"t":"welcome","you":"a","host":"a","control":false,"members":[{"id":"a","name":"Sam"}],"state":null,"tick":null,"now":1}"#).unwrap();
        assert!(matches!(m, In::Welcome { .. }));
    }

    #[test]
    fn chat_is_cleaned_cut_and_sent() {
        assert_eq!(clean_chat("  hi\u{7} there  ").as_deref(), Some("hi there"));
        assert_eq!(clean_chat(" \u{1}\t "), None);
        assert_eq!(clean_chat(&"x".repeat(MAX_CHAT_CHARS + 50)).map(|s| s.chars().count()), Some(MAX_CHAT_CHARS));
        // A line from the relay is cleaned again, and an empty one dropped.
        let m: In = serde_json::from_str(r#"{"t":"chat","id":"i1","from":"a","name":"Sam","text":" hi\u0007 ","ts":5}"#).unwrap();
        let Some(In::Chat(m)) = m.checked() else { panic!("not a chat") };
        assert_eq!((m.text.as_str(), m.ts), ("hi", 5));
        let m: In = serde_json::from_str(r#"{"t":"chat","id":"i1","from":"a","name":"Sam","text":"  "}"#).unwrap();
        assert!(m.checked().is_none());
        // The welcome history rides along, and is optional for older relays.
        let m: In = serde_json::from_str(r#"{"t":"welcome","you":"a","host":"a","control":false,"members":[],"chat":[{"id":"i1","from":"a","name":"Sam","text":"hi"}],"state":null,"tick":null,"now":1}"#).unwrap();
        let Some(In::Welcome { chat, .. }) = m.checked() else { panic!("not a welcome") };
        assert_eq!(chat.len(), 1);
        assert_eq!(chat[0].text, "hi");
    }

    #[test]
    fn sending_chat_puts_one_cleaned_line_on_the_wire() {
        let (conn, mut commands) = Jam::test_connection();
        assert!(conn.send_chat("  hello\u{7} room  "));
        let sent = commands();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["t"], "chat");
        assert_eq!(sent[0]["text"], "hello room");
        assert_eq!(sent[0]["id"].as_str().map(str::len), Some(36));
        assert!(!conn.send_chat(" \u{1} "));
        assert!(commands().is_empty());
        // A state goes out in one piece, tagged, and reports its size.
        let state = RoomState { vid: "dQw4w9WgXcQ".into(), pos: 1200, playing: true, ..Default::default() };
        let len = conn.send_state(&state);
        let sent = commands();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["t"], "state");
        assert_eq!(sent[0]["vid"], "dQw4w9WgXcQ");
        assert!(len > 0 && len == serde_json::to_string(&sent[0]).unwrap().len());
    }

    #[test]
    fn a_states_cap_survives_the_relays_stamp() {
        let cap = |extra: &str| {
            let m: In = serde_json::from_str(&format!(r#"{{"t":"state","queue":[],"index":0,"by":{{}},"vid":"","pos":0,"playing":false,"ts":5{extra}}}"#)).unwrap();
            let Some(In::State(s)) = m.checked() else { panic!("not a state") };
            s.v.guest_waiting
        };
        assert_eq!(cap(""), GuestCap::songs(5));
        assert_eq!(cap(r#","guest_waiting":null"#), GuestCap::UNLIMITED);
        assert_eq!(cap(r#","guest_waiting":20"#), GuestCap::songs(20));
    }
}
