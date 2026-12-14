//! ytm-rs Jam relay as a standalone Rust binary: the same protocol as the
//! Cloudflare Worker in `../server/` (see its README), no Node, no Wrangler,
//! no account. One process, rooms in memory: build the binary, run it
//! anywhere, point the app at it with `YTM_JAM_SERVER=ws://host:port`
//! (put a TLS terminator in front for `wss://`, as with any plain-ws server).
//!
//! Audio never passes through here. Each room is up to 16 sockets relaying
//! small JSON control messages and chat; the host's last state, tick and the
//! last 50 chat lines are kept in memory for late joiners. An emptied room
//! is forgotten after the same 5-minute grace as the Worker; a restart
//! forgets every room at once (the Worker would too, on a fresh deploy).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message};
use tokio_tungstenite::WebSocketStream;

const ALPHABET: &[u8] = b"ABCDEFGHJKMNPQRSTUVWXYZ23456789";
const MAX_MEMBERS: usize = 16;
const MAX_FRAME: usize = 256 * 1024;
const GRACE_MS: i64 = 5 * 60 * 1000;
/// How long a dropped host stays host-in-waiting before the earliest member
/// takes over (a quick reconnect with its resume token keeps the crown).
const HOST_GRACE_MS: i64 = 60 * 1000;
/// How long a dropped member's identity (id, role, flair) waits for a
/// resume-token rejoin.
const TOMB_MS: i64 = 120 * 1000;
const BURST: f64 = 20.0;
const RATE_PER_SEC: f64 = 5.0;
/// Longest chat line, in characters. Clients and the Worker enforce the same.
const MAX_CHAT_CHARS: usize = 500;
/// Chat lines kept for late joiners.
const CHAT_HISTORY: usize = 50;

type OutTx = mpsc::UnboundedSender<String>;
/// A kick's result: who to tell, the kicked member's channel, the frames.
type KickOutcome = Result<(Vec<OutTx>, Option<OutTx>, Vec<String>), &'static str>;
/// An admit's result: the welcome channel, who to tell, the frames, the
/// rejected channel, the welcome frame itself.
type AdmitOutcome = Result<(Option<OutTx>, Vec<OutTx>, Vec<String>, Option<OutTx>, String), &'static str>;
type WsStream = WebSocketStream<TcpStream>;
type WsSink = futures_util::stream::SplitSink<WsStream, Message>;

// ---------------------------------------------------------------------------
// Small shared helpers (the same rules as the Worker and the client)

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

fn random_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    // SplitMix64 of the time and a counter: plenty for an 8-character room id.
    let mut n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
        ^ COUNTER.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    n ^= n >> 30;
    n = n.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    n ^= n >> 27;
    n = n.wrapping_mul(0x94d0_49bb_1331_11eb);
    n ^= n >> 31;
    (0..8)
        .map(|_| {
            let c = ALPHABET[(n % ALPHABET.len() as u64) as usize] as char;
            n /= ALPHABET.len() as u64;
            c
        })
        .collect()
}

/// Trimmed, control characters stripped, at most 32 chars, "Guest" if empty.
fn clean_name(raw: &str) -> String {
    let name: String = raw.chars().filter(|c| !c.is_control()).collect();
    let name: String = name.trim().chars().take(32).collect();
    match name.trim_end() {
        "" => "Guest".into(),
        n => n.to_owned(),
    }
}

/// A chat line as it may be shown: control characters out, trimmed, at most
/// `MAX_CHAT_CHARS` chars. `None` when nothing is left.
fn clean_chat(raw: &str) -> Option<String> {
    let plain: String = raw.chars().filter(|c| !c.is_control()).collect();
    let plain = plain.trim();
    (!plain.is_empty()).then(|| plain.chars().take(MAX_CHAT_CHARS).collect())
}

/// A special role the host can give a member. `partner` is deliberately not
/// here: it is a self-set flair (see `valid_flair`), never a host gift, and
/// `king` is implicit in being the host.
fn valid_role(role: &str) -> bool {
    matches!(role, "queen" | "dj" | "mod" | "vip")
}

/// The one flair a member can give themselves.
fn valid_flair(flair: &str) -> bool {
    flair == "partner"
}

/// A fresh resume token: the member's way back to its own id after a drop.
fn token_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
        ^ COUNTER.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let mut out = String::with_capacity(24);
    for _ in 0..24 {
        n ^= n >> 30;
        n = n.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        n ^= n >> 27;
        n = n.wrapping_mul(0x94d0_49bb_1331_11eb);
        n ^= n >> 31;
        out.push(ALPHABET[(n % ALPHABET.len() as u64) as usize] as char);
    }
    out
}

fn is_token(s: &str) -> bool {
    s.len() == 24 && s.bytes().all(|b| ALPHABET.contains(&b))
}

fn valid_vibe(vibe: &str) -> bool {
    matches!(vibe, "" | "chill" | "hype" | "karaoke" | "study" | "workout")
}

fn valid_reaction(e: &str) -> bool {
    matches!(e, "❤️" | "🔥" | "👏" | "🎉" | "😂")
}

fn clean_line(raw: &str, max: usize) -> String {
    raw.chars().filter(|c| !c.is_control()).collect::<String>().trim().chars().take(max).collect()
}

fn default_party() -> Value {
    json!({ "name": "", "topic": "", "vibe": "", "locked": false, "max_members": 16, "slowmode": 0, "approval": false })
}

/// A party-settings object as it may be stored: lists cleaned, vibe from the
/// allowlist, numbers clamped. Returns the cleaned object.
fn clean_party(raw: &Value) -> Value {
    let get = |k: &str| raw.get(k);
    let name = get("name").and_then(Value::as_str).map(|s| clean_line(s, 32)).unwrap_or_default();
    let topic = get("topic").and_then(Value::as_str).map(|s| clean_line(s, 80)).unwrap_or_default();
    let vibe = get("vibe").and_then(Value::as_str).filter(|v| valid_vibe(v)).unwrap_or_default();
    let locked = get("locked").and_then(Value::as_bool).unwrap_or(false);
    let max_members = get("max_members").and_then(Value::as_u64).unwrap_or(16).clamp(2, 16);
    let slow = get("slowmode").and_then(Value::as_u64).unwrap_or(0);
    let slowmode = if [0, 5, 10, 30].contains(&slow) { slow } else { 0 };
    let approval = get("approval").and_then(Value::as_bool).unwrap_or(false);
    json!({ "name": name, "topic": topic, "vibe": vibe, "locked": locked, "max_members": max_members, "slowmode": slowmode, "approval": approval })
}

/// Non-empty, at most 64 chars of letters, digits, `-` or `_`.
fn plain_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The sender's message id if it's a plain one, so its echo is recognized (and
/// a rejoin's history deduped); a fresh one from the room's alphabet otherwise.
fn chat_id(v: Option<&Value>) -> String {
    v.and_then(Value::as_str).filter(|s| plain_id(s)).map(String::from).unwrap_or_else(random_id)
}

/// 11 letters, digits, `-` or `_`.
fn is_video_id(id: &str) -> bool {
    id.len() == 11 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// An https link to one of the hosts YouTube's pictures come from.
fn youtube_image(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://") else { return false };
    let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let ours = |domain: &str| host == domain || host.strip_suffix(domain).is_some_and(|sub| sub.ends_with('.'));
    host.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-') && (ours("ytimg.com") || ours("googleusercontent.com") || ours("ggpht.com"))
}

fn is_num(v: Option<&Value>) -> bool {
    v.is_some_and(Value::is_number)
}

fn valid_tick(m: &Map<String, Value>) -> bool {
    m.get("vid").and_then(Value::as_str).is_some_and(|v| v.is_empty() || is_video_id(v))
        && m.get("pos").and_then(Value::as_f64).is_some_and(|p| p.abs() <= 9_007_199_254_740_991.0)
        && m.get("playing").is_some_and(Value::is_boolean)
}

/// A song as members may pass it on: its ID (and the one it stands for, if any)
/// a YouTube video ID, since clients put it in file names. Pictures from
/// anywhere but YouTube's own image hosts over https are taken out.
fn clean_track(t: &mut Value) -> bool {
    let Some(t) = t.as_object_mut() else { return false };
    let id_ok = |v: &Value| v.as_str().is_some_and(is_video_id);
    if !t.get("id").is_some_and(id_ok) || t.get("stands_for").is_some_and(|v| !v.is_null() && !id_ok(v)) {
        return false;
    }
    if let Some(Value::Array(thumbs)) = t.get_mut("thumbs") {
        thumbs.retain(|th| th.get("url").and_then(Value::as_str).is_some_and(youtube_image));
    }
    true
}

/// Every song in the queue is checked (see `clean_track`).
fn valid_state(m: &mut Map<String, Value>) -> bool {
    valid_tick(m)
        && m.get_mut("queue").and_then(Value::as_array_mut).is_some_and(|q| q.iter_mut().all(clean_track))
        && is_num(m.get("index"))
        && m.get("by").is_some_and(Value::is_object)
}

/// A queue slice as members may pass it on: every song checked like a
/// state's, attribution maps objects when present.
fn clean_slice(s: &mut Value) -> bool {
    let Some(s) = s.as_object_mut() else { return false };
    s.get_mut("queue")
        .and_then(Value::as_array_mut)
        .is_some_and(|q| q.iter_mut().all(clean_track))
        && s.get("entries").is_none_or(|e| e.as_array().is_some_and(|a| a.iter().all(|x| x.is_null() || x.is_object())))
        && s.get("by").is_none_or(Value::is_object)
        && s.get("owner").is_none_or(Value::is_object)
}

/// Returns the command kind if the command is well formed.
fn valid_cmd(cmd: &mut Value) -> Option<String> {
    let ok = match cmd.get("k")?.as_str()? {
        "add" | "next" => cmd.get_mut("track").is_some_and(clean_track),
        "seek" => is_num(cmd.get("pos")),
        "jump" => is_num(cmd.get("index")),
        // Queue-party commands carry a queue-entry id (a uuid); the host
        // checks who may remove/move/love/vote before applying any of them.
        "remove" | "love" => cmd.get("entry").and_then(Value::as_str).is_some_and(plain_id),
        "move" => {
            cmd.get("entry").and_then(Value::as_str).is_some_and(plain_id)
                && cmd.get("after").is_some_and(|v| v.is_null() || v.as_str().is_some_and(plain_id))
        }
        "voteskip" => true,
        "window" => cmd.get("from").and_then(Value::as_u64).is_some(),
        "toggle" | "skip" | "prev" => true,
        _ => false,
    };
    if ok { Some(cmd.get("k")?.as_str()?.to_owned()) } else { None }
}

/// "YYYY-MM-DD" in UTC (civil-from-days, after Howard Hinnant).
fn day_of(ms: i64) -> String {
    let z = ms.div_euclid(86_400_000) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        y += 1;
    }
    format!("{y:04}-{m:02}-{d:02}")
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
                match (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push(hi * 16 + lo);
                        i += 3;
                    }
                    _ => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ---------------------------------------------------------------------------
// Rooms and stats (one lock for both; never held across an await)

struct Member {
    id: String,
    name: String,
    tx: OutTx,
    /// Join counter, so "earliest joined" survives a resume-token rejoin.
    joined: u32,
    /// This connection's resume token (rotated on every join).
    token: String,
    /// When its last chat line was accepted (slowmode).
    last_chat: i64,
}

/// A would-be member waiting for the host's admit (approval parties).
struct Pending {
    id: String,
    name: String,
    tx: OutTx,
    token: String,
}

/// Who a dropped member was, kept briefly so a resume-token rejoin lands
/// back on the same id (roles/flairs/queue ownership included).
struct Tomb {
    id: String,
    name: String,
    joined: u32,
    role: Option<String>,
    flair: Option<String>,
    expires: i64,
}

struct Room {
    members: Vec<Member>,
    host: String,
    control: bool,
    no_queue: bool,
    state: Option<Value>,
    tick: Option<Value>,
    chat: Vec<Value>,
    /// Special roles the host handed out, by member id.
    roles: Map<String, Value>,
    /// Self-set flairs (`partner`), by member id.
    flairs: Map<String, Value>,
    /// Party name/topic/vibe/lock/limits; see `default_party`.
    party: Value,
    /// member id -> playing|paused|buffering.
    presence: Map<String, Value>,
    /// member id -> muted-until (relay clock ms).
    muted: Map<String, Value>,
    /// The pinned chat line, if a host/mod pinned one.
    pinned: Option<Value>,
    /// Resume tokens of recently dropped members.
    tombs: HashMap<String, Tomb>,
    /// Would-be members waiting for the host's admit (approval parties).
    pending: Vec<Pending>,
    /// Bumped on every host change, stamped onto state/tick frames.
    epoch: u64,
    /// When the host's socket vanished (migration grace running).
    host_away_since: Option<i64>,
    seq: u32,
    empty_since: Option<i64>,
}

impl Room {
    fn new() -> Self {
        Self {
            members: Vec::new(),
            host: String::new(),
            control: false,
            no_queue: false,
            state: None,
            tick: None,
            chat: Vec::new(),
            roles: Map::new(),
            flairs: Map::new(),
            party: default_party(),
            presence: Map::new(),
            muted: Map::new(),
            pinned: None,
            tombs: HashMap::new(),
            pending: Vec::new(),
            epoch: 0,
            host_away_since: None,
            seq: 0,
            empty_since: None,
        }
    }

    fn role_of(&self, id: &str) -> Option<&str> {
        self.roles.get(id).and_then(Value::as_str)
    }

    fn pending_frame(&self) -> String {
        let pending: Vec<Value> = self.pending.iter().map(|p| json!({ "id": p.id, "name": p.name })).collect();
        json!({ "t": "pending", "pending": pending }).to_string()
    }

    fn welcome_frame(&self, member: &Member, now: i64) -> String {
        json!({
            "t": "welcome", "you": member.id, "host": self.host, "control": self.control,
            "queue": !self.no_queue, "members": self.member_list(),
            "roles": Value::Object(self.roles.clone()), "flairs": Value::Object(self.flairs.clone()),
            "party": self.party, "presence": Value::Object(self.presence.clone()), "pinned": self.pinned,
            "epoch": self.epoch, "host_away": self.host_away_since.is_some(), "resume": member.token,
            "chat": self.chat, "state": self.state, "tick": self.tick, "now": now,
        })
        .to_string()
    }

    fn members_frame(&self) -> String {
        json!({
            "t": "members", "host": self.host, "members": self.member_list(),
            "epoch": self.epoch, "host_away": self.host_away_since.is_some(),
        })
        .to_string()
    }

    fn member_list(&self) -> Vec<Value> {
        self.members.iter().map(|m| json!({ "id": m.id, "name": m.name })).collect()
    }

    /// Outbound channels, optionally leaving one member (by id) out.
    fn txs(&self, skip: Option<&str>) -> Vec<OutTx> {
        self.members.iter().filter(|m| Some(m.id.as_str()) != skip).map(|m| m.tx.clone()).collect()
    }
}

#[derive(Default)]
struct Daily {
    rooms: i64,
    joins: i64,
    peak_listeners: i64,
}

#[derive(Default)]
struct Stats {
    rooms_created: i64,
    joins: i64,
    guest_joins: i64,
    rooms_ended: i64,
    sessions: i64,
    session_ms: i64,
    peak_rooms: i64,
    peak_listeners: i64,
    since: Option<i64>,
    daily: BTreeMap<String, Daily>,
    /// Room code -> when its current stretch with people started (for `session_ms`).
    /// Codes only, never names; `/stats` never includes them.
    session_start: HashMap<String, i64>,
}

struct Server {
    rooms: HashMap<String, Room>,
    stats: Stats,
}

impl Server {
    fn new() -> Self {
        Self { rooms: HashMap::new(), stats: Stats::default() }
    }

    /// Live figures from the rooms there are now (this relay's truth; the
    /// Worker derives the same from its reports).
    fn live(&self) -> (i64, i64, i64) {
        let mut rooms = 0;
        let mut listeners = 0;
        let mut largest = 0;
        for room in self.rooms.values() {
            if !room.members.is_empty() {
                let n = room.members.len() as i64;
                rooms += 1;
                listeners += n;
                largest = largest.max(n);
            }
        }
        (rooms, listeners, largest)
    }

    /// One room event (`create`, `join`, `leave`, `end`) with the room's member
    /// count afterwards. The caller holds the lock and has applied the change.
    fn record(&mut self, ev: &str, code: &str, members: usize, now: i64) {
        let stats = &mut self.stats;
        stats.since.get_or_insert(now);
        let _ = code;
        match ev {
            "create" => {
                stats.rooms_created += 1;
                stats.joins += 1;
            }
            "join" => {
                stats.joins += 1;
                stats.guest_joins += 1;
            }
            "end" => stats.rooms_ended += 1,
            _ => {}
        }
        if members == 0 {
            if let Some(started) = stats.session_start.remove(code) {
                stats.sessions += 1;
                stats.session_ms += now - started;
            }
        } else {
            stats.session_start.entry(code.to_owned()).or_insert(now);
        }
        if ev == "create" || ev == "join" {
            let day = stats.daily.entry(day_of(now)).or_default();
            if ev == "create" {
                day.rooms += 1;
            }
            day.joins += 1;
        }
        let day = stats.daily.entry(day_of(now)).or_default();
        day.peak_listeners = day.peak_listeners.max(members as i64);
        let (rooms, listeners, _) = self.live();
        self.stats.peak_rooms = self.stats.peak_rooms.max(rooms);
        self.stats.peak_listeners = self.stats.peak_listeners.max(listeners);
    }

    fn snapshot(&self, now: i64) -> Value {
        let (rooms, listeners, largest) = self.live();
        let s = &self.stats;
        let avg_min = if s.sessions > 0 { (s.session_ms as f64 / s.sessions as f64 / 60_000.0 * 10.0).round() / 10.0 } else { 0.0 };
        json!({
            "live": { "rooms": rooms, "listeners": listeners, "largest_room": largest },
            "totals": {
                "rooms_created": s.rooms_created,
                "joins": s.joins,
                "guest_joins": s.guest_joins,
                "rooms_ended": s.rooms_ended,
                "sessions": s.sessions,
                "avg_session_min": avg_min,
            },
            "peaks": { "rooms": s.peak_rooms, "listeners": s.peak_listeners },
            "daily": s.daily.iter().rev().take(30).map(|(day, d)| json!({
                "day": day, "rooms": d.rooms, "joins": d.joins, "peak_listeners": d.peak_listeners,
            })).collect::<Vec<_>>(),
            "since": s.since,
            "now": now,
        })
    }
}

type Shared = Arc<Mutex<Server>>;

fn send_to(txs: &[OutTx], text: &str) {
    for tx in txs {
        let _ = tx.send(text.to_owned());
    }
}

/// Whether a joiner waits for the host's admit: a guest (not the creator,
/// not a resume-token returnee) into a non-empty approval party.
fn needs_approval(room: &Room, create: &str, has_tomb: bool) -> bool {
    create == "0"
        && !has_tomb
        && !room.members.is_empty()
        && room.party.get("approval").and_then(Value::as_bool).unwrap_or(false)
}

/// Whether a host/mod may mute or kick `target`: never the host, and a Mod
/// leaves the host's other appointees (Queen/DJ/Mod) to the host.
fn can_moderate(room: &Room, by_mod: bool, target: &str) -> bool {
    target != room.host
        && room.members.iter().any(|x| x.id == target)
        && (!by_mod || !matches!(room.role_of(target), Some("queen" | "dj" | "mod")))
}

/// The frames a host change owes the room: the member list at the new epoch
/// plus the roles map with the new host's own assigned role stripped (the
/// crown replaces it; it must not resurrect if the host is handed back).
fn host_change_frames(room: &mut Room) -> Vec<String> {
    let stripped = room.roles.remove(&room.host).is_some();
    let mut frames = vec![room.members_frame()];
    if stripped {
        frames.push(json!({ "t": "roles", "roles": Value::Object(room.roles.clone()) }).to_string());
    }
    if !room.pending.is_empty() {
        frames.push(room.pending_frame());
    }
    frames
}

/// Remove one member (the room's lock is taken inside). A deliberate `bye`
/// promotes the earliest-joined remaining member at once when the host goes;
/// a dropped socket first leaves the host crown pinned for the migration
/// grace, then promotes. Either way a drop leaves a resume tombstone behind.
/// Starts the empty-room timer when the room empties.
fn leave(server: &Shared, code: &str, id: &str, intentional: bool) {
    let now = now_ms();
    let (others, frames, emptied_at, away_at) = {
        let mut srv = server.lock().unwrap();
        let Some(room) = srv.rooms.get_mut(code) else { return };
        let Some(pos) = room.members.iter().position(|m| m.id == id) else {
            // A pending joiner who went away: just tell the room.
            if let Some(ppos) = room.pending.iter().position(|p| p.id == id) {
                room.pending.remove(ppos);
                let frames = vec![room.pending_frame()];
                let others = room.txs(None);
                for f in &frames {
                    send_to(&others, f);
                }
            }
            return;
        };
        let gone = room.members.remove(pos);
        let role = room.roles.remove(id).and_then(|v| v.as_str().map(String::from));
        let flair = room.flairs.remove(id).and_then(|v| v.as_str().map(String::from));
        room.presence.remove(id);
        room.muted.remove(id);
        if !intentional && is_token(&gone.token) {
            room.tombs.insert(
                gone.token.clone(),
                Tomb { id: gone.id.clone(), name: gone.name.clone(), joined: gone.joined, role, flair, expires: now + TOMB_MS },
            );
        }
        if room.members.is_empty() {
            room.empty_since = Some(now);
            srv.record("leave", code, 0, now);
            (Vec::new(), Vec::new(), Some(now), None)
        } else {
            let mut away_at = None;
            if room.host == id {
                if intentional {
                    room.host = room.members[0].id.clone();
                    room.epoch += 1;
                    room.host_away_since = None;
                } else {
                    // Migration grace: the crown stays with the absent host
                    // until the timer (or their token rejoin) settles it.
                    room.host_away_since = Some(now);
                    away_at = Some(now);
                }
            }
            let frames = host_change_frames(room);
            let others = room.txs(None);
            let count = room.members.len();
            srv.record("leave", code, count, now);
            (others, frames, None, away_at)
        }
    };
    for f in &frames {
        send_to(&others, f);
    }
    if let Some(at) = away_at {
        let server = server.clone();
        let code = code.to_owned();
        let away_host = id.to_owned();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(HOST_GRACE_MS as u64)).await;
            let (others, frames) = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(&code) else { return };
                // Settled already: the host came back (or the room emptied).
                if room.host != away_host || room.host_away_since != Some(at) || room.members.is_empty() {
                    return;
                }
                room.host = room.members[0].id.clone();
                room.epoch += 1;
                room.host_away_since = None;
                let frames = host_change_frames(&mut *room);
                (room.txs(None), frames)
            };
            for f in &frames {
                send_to(&others, f);
            }
        });
    }
    if let Some(at) = emptied_at {
        let server = server.clone();
        let code = code.to_owned();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(GRACE_MS as u64)).await;
            let mut srv = server.lock().unwrap();
            if srv.rooms.get(&code).is_some_and(|r| r.members.is_empty() && r.empty_since == Some(at)) {
                srv.rooms.remove(&code);
                println!("[jam] room {code} forgotten after the grace period");
            }
        });
    }
}

// ---------------------------------------------------------------------------
// Connection handling

struct Request {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    upgrade: bool,
}

impl Request {
    fn param(&self, key: &str) -> Option<String> {
        self.query.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone())
    }
}

fn parse_request(head: &str) -> Option<Request> {
    let mut lines = head.lines();
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?;
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => {
            let query = q
                .split('&')
                .filter_map(|pair| {
                    let (k, v) = pair.split_once('=')?;
                    Some((percent_decode(k), percent_decode(v)))
                })
                .collect();
            (p.to_owned(), query)
        }
        None => (target.to_owned(), Vec::new()),
    };
    let mut upgrade = false;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("upgrade") && value.trim().eq_ignore_ascii_case("websocket") {
                upgrade = true;
            }
        }
    }
    Some(Request { method, path, query, upgrade })
}

/// The request head without consuming it: a peek leaves the bytes for the
/// WebSocket handshake to read. Plain-HTTP callers (`/`, `/stats`) and small
/// upgrade requests fit comfortably in one peek buffer.
async fn peek_request(tcp: &TcpStream) -> Option<String> {
    let mut buf = [0u8; 8192];
    for _ in 0..100 {
        match tokio::time::timeout(Duration::from_secs(5), tcp.peek(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return None,
            Ok(Ok(n)) => {
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                if head.contains("\r\n\r\n") {
                    return Some(head);
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    None
}

async fn write_http(tcp: &mut TcpStream, status: &str, content_type: &str, extra: &str, body: &str) {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n",
        body.len()
    );
    let mut bytes = head.into_bytes();
    bytes.extend_from_slice(body.as_bytes());
    let _ = tcp.write_all(&bytes).await;
    let _ = tcp.flush().await;
    // Graceful close: the peeked request was never read off the socket, and
    // closing with unread data sends a reset that can eat this response
    // before the client reads it. FIN first, then drain what was sent.
    let _ = tcp.shutdown().await;
    let mut drained = Vec::new();
    let _ = tokio::time::timeout(Duration::from_millis(250), tcp.read_to_end(&mut drained)).await;
}

fn close_frame(code: u16, reason: &str) -> Message {
    Message::Close(Some(CloseFrame { code: code.into(), reason: reason.into() }))
}

async fn send_error(sink: &mut WsSink, code: &str, msg: &str) {
    let _ = sink.send(Message::text(json!({ "t": "error", "code": code, "msg": msg }).to_string())).await;
}

enum Flow {
    /// Keep reading.
    Continue,
    /// A `bye` or an `end` was handled (and the leaving already done): stop.
    Done,
}

/// One inbound line from a member. Replies that are only for the sender go
/// straight to its socket; broadcasts go through the room's channels.
#[allow(clippy::too_many_arguments)]
async fn on_text(
    server: &Shared,
    code: &str,
    me: &str,
    my_name: &str,
    tokens: &mut f64,
    last: &mut Instant,
    text: String,
    sink: &mut WsSink,
) -> Flow {
    // The literal keepalive: answered here, before any rate limiting, like
    // the Worker's auto-response (which never wakes the object either).
    if text == "ping" {
        let _ = sink.send(Message::text("pong")).await;
        return Flow::Continue;
    }
    let now = Instant::now();
    *tokens = (*tokens + now.duration_since(*last).as_secs_f64() * RATE_PER_SEC).min(BURST);
    *last = now;
    if *tokens < 1.0 {
        send_error(sink, "rate", "slow down").await;
        return Flow::Continue;
    }
    *tokens -= 1.0;
    if text.len() > MAX_FRAME {
        send_error(sink, "bad", "frame too large").await;
        return Flow::Continue;
    }
    let Ok(Value::Object(mut m)) = serde_json::from_str::<Value>(&text) else {
        send_error(sink, "bad", "expected a JSON object").await;
        return Flow::Continue;
    };
    let t = m.remove("t").and_then(|v| v.as_str().map(String::from)).unwrap_or_default();
    let now = now_ms();

    let (is_host, control, no_queue, my_role, epoch, muted_until, slowmode, last_chat) = {
        let srv = server.lock().unwrap();
        let Some(room) = srv.rooms.get(code) else { return Flow::Done };
        let muted_until = room.muted.get(me).and_then(Value::as_i64).unwrap_or(0);
        let slowmode = room.party.get("slowmode").and_then(Value::as_u64).unwrap_or(0);
        let last_chat = room.members.iter().find(|x| x.id == me).map(|x| x.last_chat).unwrap_or(0);
        (
            room.host == me,
            room.control,
            room.no_queue,
            room.role_of(me).map(String::from),
            room.epoch,
            muted_until,
            slowmode,
            last_chat,
        )
    };
    let is_mod = my_role.as_deref() == Some("mod");
    let is_dj = my_role.as_deref() == Some("dj");
    if matches!(t.as_str(), "state" | "tick" | "control" | "end" | "role" | "transfer" | "admit" | "slice") && !is_host {
        send_error(sink, "denied", "only the host can do that").await;
        return Flow::Continue;
    }
    // A muted member can ping and leave, nothing else reaches the room.
    if !matches!(t.as_str(), "ping" | "bye") && muted_until > now {
        send_error(sink, "denied", "You're muted").await;
        return Flow::Continue;
    }
    // A pending joiner can ping and leave; everything else waits for admit.
    if t != "bye" {
        let is_pending = {
            let srv = server.lock().unwrap();
            srv.rooms.get(code).is_some_and(|room| room.pending.iter().any(|p| p.id == me))
        };
        if is_pending {
            send_error(sink, "denied", "waiting for the host's approval").await;
            return Flow::Continue;
        }
    }

    match t.as_str() {
        "ping" => {
            let c = m.get("c").cloned().unwrap_or(Value::Null);
            let _ = sink.send(Message::text(json!({ "t": "pong", "c": c, "s": now }).to_string())).await;
        }
        "state" => {
            if !valid_state(&mut m) {
                send_error(sink, "bad", "malformed state").await;
                return Flow::Continue;
            }
            m.insert("ts".into(), now.into());
            m.insert("epoch".into(), epoch.into());
            let tick = json!({ "vid": m["vid"], "pos": m["pos"], "playing": m["playing"], "ts": now, "epoch": epoch });
            let txs = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                room.state = Some(Value::Object(m.clone()));
                room.tick = Some(tick);
                room.txs(Some(me))
            };
            m.insert("t".into(), "state".into());
            send_to(&txs, &Value::Object(m).to_string());
        }
        "tick" => {
            if !valid_tick(&m) {
                send_error(sink, "bad", "malformed tick").await;
                return Flow::Continue;
            }
            m.insert("ts".into(), now.into());
            m.insert("epoch".into(), epoch.into());
            let txs = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                room.tick = Some(json!({ "vid": m["vid"], "pos": m["pos"], "playing": m["playing"], "ts": now, "epoch": epoch }));
                room.txs(Some(me))
            };
            m.insert("t".into(), "tick".into());
            send_to(&txs, &Value::Object(m).to_string());
        }
        "control" => {
            let Some(on) = m.get("on").and_then(Value::as_bool) else {
                send_error(sink, "bad", "control needs on: bool").await;
                return Flow::Continue;
            };
            let txs = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                room.control = on;
                if let Some(queue) = m.get("queue").and_then(Value::as_bool) {
                    room.no_queue = !queue;
                }
                room.txs(None)
            };
            send_to(&txs, &json!({ "t": "control", "on": on, "queue": !no_queue_from(server, code) }).to_string());
        }
        "end" => {
            let members: Vec<(String, OutTx)> = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.remove(code) else { return Flow::Done };
                srv.record("end", code, 0, now);
                room.members.into_iter().map(|member| (member.id, member.tx)).collect()
            };
            let ended = json!({ "t": "ended" }).to_string();
            for (id, tx) in &members {
                if id != me {
                    let _ = tx.send(ended.clone());
                }
            }
            println!("[jam] room {code} ended by the host");
            let _ = sink.send(Message::text(ended)).await;
            let _ = sink.send(close_frame(1000, "ended")).await;
            return Flow::Done;
        }
        "req" => {
            let mut cmd = m.remove("cmd").unwrap_or(Value::Null);
            let Some(kind) = valid_cmd(&mut cmd) else {
                send_error(sink, "bad", "malformed req").await;
                return Flow::Continue;
            };
            let gated = matches!(kind.as_str(), "toggle" | "skip" | "prev" | "seek" | "jump");
            // DJ and Mod always steer playback; the host re-checks before applying.
            if gated && !control && !is_host && !is_dj && !is_mod {
                send_error(sink, "denied", "Only the host can control playback").await;
                return Flow::Continue;
            }
            // Queue-party commands (remove/move/love/voteskip) pass through to
            // the host, who authorizes them; only adds obey the queue switch.
            let adding = matches!(kind.as_str(), "add" | "next");
            if adding && no_queue && !is_host {
                send_error(sink, "denied", "The host turned off adding songs").await;
                return Flow::Continue;
            }
            let host_tx = {
                let srv = server.lock().unwrap();
                srv.rooms.get(code).and_then(|room| room.members.iter().find(|member| member.id == room.host)).map(|member| member.tx.clone())
            };
            if let Some(tx) = host_tx {
                let _ = tx.send(json!({ "t": "req", "from": me, "name": my_name, "cmd": cmd }).to_string());
            }
        }
        "role" => {
            let Some(target) = m.get("id").and_then(Value::as_str).map(String::from) else {
                send_error(sink, "bad", "role needs a member id").await;
                return Flow::Continue;
            };
            let outcome: Result<(Vec<OutTx>, String), &'static str> = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                if room.host == target {
                    // The host's crown is not an assignable role.
                    Err("the host needs no role")
                } else if !room.members.iter().any(|member| member.id == target) {
                    Err("no such member")
                } else {
                    let applied: Result<(), &'static str> = match m.get("role") {
                        Some(Value::Null) | None => {
                            room.roles.remove(&target);
                            Ok(())
                        }
                        Some(Value::String(role)) if valid_role(role) => {
                            room.roles.insert(target.clone(), Value::String(role.clone()));
                            Ok(())
                        }
                        _ => Err("unknown role"),
                    };
                    match applied {
                        Ok(()) => Ok((room.txs(None), json!({ "t": "roles", "roles": Value::Object(room.roles.clone()) }).to_string())),
                        Err(msg) => Err(msg),
                    }
                }
            };
            match outcome {
                Ok((txs, frame)) => send_to(&txs, &frame),
                Err(msg) => send_error(sink, "bad", msg).await,
            }
        }
        "chat" => {
            if slowmode > 0 && !is_host && !is_mod && now - last_chat < slowmode as i64 * 1000 {
                send_error(sink, "denied", "Slowmode is on").await;
                return Flow::Continue;
            }
            let Some(text) = m.get("text").and_then(Value::as_str).and_then(clean_chat) else {
                send_error(sink, "bad", "empty chat").await;
                return Flow::Continue;
            };
            // From and name are ours, never the sender's claim, and everyone
            // gets the line, the sender included: its echo is its confirmation.
            let line = json!({
                "t": "chat", "id": chat_id(m.get("id")), "from": me, "name": my_name,
                "text": text, "ts": now,
            });
            let txs = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                room.chat.push(line.clone());
                if let Some(member) = room.members.iter_mut().find(|x| x.id == me) {
                    member.last_chat = now;
                }
                let excess = room.chat.len().saturating_sub(CHAT_HISTORY);
                if excess > 0 {
                    room.chat.drain(..excess);
                }
                room.txs(None)
            };
            send_to(&txs, &line.to_string());
        }
        "admit" => {
            let Some(target) = m.get("id").and_then(Value::as_str).map(String::from) else {
                send_error(sink, "bad", "admit needs a member id").await;
                return Flow::Continue;
            };
            let allow = m.get("allow").and_then(Value::as_bool).unwrap_or(true);
            // (welcome for the admitted member, channels to tell, frames, rejected error target)
            let outcome: AdmitOutcome = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                let pos = room.pending.iter().position(|p| p.id == target);
                match pos {
                    None => Err("no such pending member"),
                    Some(pos) => if !allow {
                    let p = room.pending.remove(pos);
                    let frames = vec![room.pending_frame()];
                    Ok((None, room.txs(None), frames, Some(p.tx), String::new()))
                } else {
                    let eff_max = room
                        .party
                        .get("max_members")
                        .and_then(Value::as_u64)
                        .map(|n| (n as usize).min(MAX_MEMBERS))
                        .unwrap_or(MAX_MEMBERS);
                    if room.members.len() >= eff_max {
                        Err("the party is full")
                    } else {
                        let p = room.pending.remove(pos);
                        room.seq += 1;
                        let was_empty = room.members.is_empty();
                        let member = Member { id: p.id.clone(), name: p.name.clone(), tx: p.tx.clone(), joined: room.seq, token: p.token.clone(), last_chat: 0 };
                        if was_empty {
                            room.host = p.id.clone();
                            room.host_away_since = None;
                        }
                        room.empty_since = None;
                        room.members.push(member);
                        room.members.sort_by_key(|x| x.joined);
                        let welcome = room.welcome_frame(room.members.iter().find(|x| x.id == p.id).unwrap(), now);
                        let frames = vec![room.members_frame(), room.pending_frame()];
                        let txs = room.txs(None);
                        let count = room.members.len();
                        srv.record("join", code, count, now);
                        Ok((Some(p.tx), txs, frames, None, welcome))
                    }
                    }
                }
            };
            match outcome {
                Ok((welcome_tx, txs, frames, rejected_tx, welcome)) => {
                    if let Some(tx) = welcome_tx {
                        let _ = tx.send(welcome);
                    }
                    if let Some(tx) = rejected_tx {
                        let _ = tx.send(json!({ "t": "error", "code": "rejected", "msg": "The host didn't let you in" }).to_string());
                    }
                    for f in &frames {
                        send_to(&txs, f);
                    }
                }
                Err(msg) => send_error(sink, "bad", msg).await,
            }
        }
        "slice" => {
            let Some(to) = m.get("to").and_then(Value::as_str).map(String::from) else {
                send_error(sink, "bad", "slice needs a member id").await;
                return Flow::Continue;
            };
            let Some(off) = m.get("off").and_then(Value::as_u64) else {
                send_error(sink, "bad", "slice needs an offset").await;
                return Flow::Continue;
            };
            let mut slice = m.get("slice").cloned().unwrap_or(Value::Null);
            if !clean_slice(&mut slice) {
                send_error(sink, "bad", "malformed slice").await;
                return Flow::Continue;
            }
            let target_tx = {
                let srv = server.lock().unwrap();
                srv.rooms.get(code).and_then(|room| room.members.iter().find(|x| x.id == to)).map(|x| x.tx.clone())
            };
            match target_tx {
                Some(tx) => {
                    let _ = tx.send(json!({ "t": "slice", "off": off, "slice": slice }).to_string());
                }
                None => send_error(sink, "bad", "no such member").await,
            }
        }
        "transfer" => {
            let Some(target) = m.get("id").and_then(Value::as_str).map(String::from) else {
                send_error(sink, "bad", "transfer needs a member id").await;
                return Flow::Continue;
            };
            let outcome: Result<(Vec<OutTx>, Vec<String>), &'static str> = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                if target == me {
                    Err("you are already the host")
                } else if !room.members.iter().any(|x| x.id == target) {
                    Err("no such member")
                } else {
                    room.roles.remove(me);
                    room.muted.remove(me);
                    room.host = target;
                    room.epoch += 1;
                    room.host_away_since = None;
                    let frames = host_change_frames(&mut *room);
                    Ok((room.txs(None), frames))
                }
            };
            match outcome {
                Ok((txs, frames)) => {
                    for f in &frames {
                        send_to(&txs, f);
                    }
                }
                Err(msg) => send_error(sink, "bad", msg).await,
            }
        }
        "party" => {
            if !is_host && !is_mod {
                send_error(sink, "denied", "only the host or a mod can do that").await;
                return Flow::Continue;
            }
            let Some(raw) = m.get("party") else {
                send_error(sink, "bad", "party needs settings").await;
                return Flow::Continue;
            };
            let party = clean_party(raw);
            let txs = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                room.party = party.clone();
                room.txs(None)
            };
            send_to(&txs, &json!({ "t": "party", "party": party, "epoch": epoch }).to_string());
        }
        "flair" => {
            // Self-set only: the id a flair lands on is always the sender's.
            let applied = match m.get("flair") {
                Some(Value::Null) | None => {
                    let mut srv = server.lock().unwrap();
                    match srv.rooms.get_mut(code) {
                        Some(room) => {
                            room.flairs.remove(me);
                            Some(room.flairs.clone())
                        }
                        None => None,
                    }
                }
                Some(Value::String(f)) if valid_flair(f) => {
                    let mut srv = server.lock().unwrap();
                    match srv.rooms.get_mut(code) {
                        Some(room) => {
                            room.flairs.insert(me.to_owned(), Value::String(f.clone()));
                            Some(room.flairs.clone())
                        }
                        None => None,
                    }
                }
                _ => {
                    send_error(sink, "bad", "unknown flair").await;
                    return Flow::Continue;
                }
            };
            let Some(flairs) = applied else { return Flow::Done };
            let txs = {
                let srv = server.lock().unwrap();
                srv.rooms.get(code).map(|room| room.txs(None)).unwrap_or_default()
            };
            send_to(&txs, &json!({ "t": "flairs", "flairs": Value::Object(flairs) }).to_string());
        }
        "react" => {
            let Some(e) = m.get("e").and_then(Value::as_str).filter(|e| valid_reaction(e)).map(String::from) else {
                send_error(sink, "bad", "unknown reaction").await;
                return Flow::Continue;
            };
            let txs = {
                let srv = server.lock().unwrap();
                match srv.rooms.get(code) {
                    Some(room) => room.txs(None),
                    None => return Flow::Done,
                }
            };
            send_to(&txs, &json!({ "t": "react", "from": me, "name": my_name, "e": e, "ts": now }).to_string());
        }
        "presence" => {
            let Some(s) = m.get("s").and_then(Value::as_str).filter(|s| matches!(*s, "playing" | "paused" | "buffering")).map(String::from) else {
                send_error(sink, "bad", "unknown presence").await;
                return Flow::Continue;
            };
            let txs = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                room.presence.insert(me.to_owned(), Value::String(s.clone()));
                room.txs(Some(me))
            };
            send_to(&txs, &json!({ "t": "presence", "id": me, "s": s }).to_string());
        }
        "mute" => {
            if !is_host && !is_mod {
                send_error(sink, "denied", "only the host or a mod can do that").await;
                return Flow::Continue;
            }
            let Some(target) = m.get("id").and_then(Value::as_str).map(String::from) else {
                send_error(sink, "bad", "mute needs a member id").await;
                return Flow::Continue;
            };
            let secs = m.get("secs").and_then(Value::as_i64).unwrap_or(60).clamp(1, 3600);
            let until = now + secs * 1000;
            let outcome: Result<(Vec<OutTx>, Option<OutTx>, String), &'static str> = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                if !can_moderate(room, is_mod, &target) {
                    Err("can't mute them")
                } else {
                    room.muted.insert(target.clone(), until.into());
                    let ttx = room.members.iter().find(|x| x.id == target).map(|x| x.tx.clone());
                    Ok((room.txs(None), ttx, json!({ "t": "muted", "id": target, "until": until }).to_string()))
                }
            };
            match outcome {
                Ok((txs, ttx, frame)) => {
                    if let Some(tx) = ttx {
                        let _ = tx.send(json!({ "t": "error", "code": "denied", "msg": "You're muted" }).to_string());
                    }
                    send_to(&txs, &frame);
                }
                Err(msg) => send_error(sink, "bad", msg).await,
            }
        }
        "kick" => {
            if !is_host && !is_mod {
                send_error(sink, "denied", "only the host or a mod can do that").await;
                return Flow::Continue;
            }
            let Some(target) = m.get("id").and_then(Value::as_str).map(String::from) else {
                send_error(sink, "bad", "kick needs a member id").await;
                return Flow::Continue;
            };
            let outcome: KickOutcome = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                if !can_moderate(room, is_mod, &target) {
                    Err("can't kick them")
                } else {
                    let pos = room.members.iter().position(|x| x.id == target).unwrap();
                    let gone = room.members.remove(pos);
                    room.tombs.remove(&gone.token);
                    room.roles.remove(&target);
                    room.flairs.remove(&target);
                    room.presence.remove(&target);
                    room.muted.remove(&target);
                    let ttx = Some(gone.tx.clone());
                    let frames = vec![
                        room.members_frame(),
                        json!({ "t": "roles", "roles": Value::Object(room.roles.clone()) }).to_string(),
                        json!({ "t": "flairs", "flairs": Value::Object(room.flairs.clone()) }).to_string(),
                    ];
                    let txs = room.txs(None);
                    let count = room.members.len();
                    srv.record("leave", code, count, now);
                    Ok((txs, ttx, frames))
                }
            };
            match outcome {
                Ok((txs, ttx, frames)) => {
                    if let Some(tx) = ttx {
                        let _ = tx.send(json!({ "t": "error", "code": "kicked", "msg": "You were removed from the party" }).to_string());
                    }
                    for f in &frames {
                        send_to(&txs, f);
                    }
                }
                Err(msg) => send_error(sink, "bad", msg).await,
            }
        }
        "chatclear" => {
            if !is_host && !is_mod {
                send_error(sink, "denied", "only the host or a mod can do that").await;
                return Flow::Continue;
            }
            let txs = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                room.chat.clear();
                room.pinned = None;
                room.txs(None)
            };
            send_to(&txs, r#"{"t":"chatclear"}"#);
        }
        "pin" => {
            if !is_host && !is_mod {
                send_error(sink, "denied", "only the host or a mod can do that").await;
                return Flow::Continue;
            }
            let want = m.get("id").and_then(Value::as_str).map(String::from);
            let outcome: Result<(Vec<OutTx>, Value), &'static str> = {
                let mut srv = server.lock().unwrap();
                let Some(room) = srv.rooms.get_mut(code) else { return Flow::Done };
                match want {
                    None => {
                        room.pinned = None;
                        Ok((room.txs(None), Value::Null))
                    }
                    Some(id) => match room.chat.iter().find(|c| c.get("id").and_then(Value::as_str) == Some(id.as_str())).cloned() {
                        Some(line) => {
                            room.pinned = Some(line.clone());
                            Ok((room.txs(None), line))
                        }
                        None => Err("no such message"),
                    },
                }
            };
            match outcome {
                Ok((txs, msg)) => send_to(&txs, &json!({ "t": "pin", "msg": msg }).to_string()),
                Err(msg) => send_error(sink, "bad", msg).await,
            }
        }
        "bye" => {
            leave(server, code, me, true);
            let _ = sink.send(close_frame(1000, "bye")).await;
            return Flow::Done;
        }
        _ => {
            send_error(sink, "bad", "unknown message type").await;
        }
    }
    Flow::Continue
}

/// The room's current `queue` permission, for the control broadcast.
fn no_queue_from(server: &Shared, code: &str) -> bool {
    server.lock().unwrap().rooms.get(code).is_some_and(|room| room.no_queue)
}

async fn handle_conn(mut tcp: TcpStream, server: Shared) {
    let _ = tcp.set_nodelay(true);
    let Some(head) = peek_request(&tcp).await else { return };
    let Some(req) = parse_request(&head) else {
        write_http(&mut tcp, "400 Bad Request", "text/plain", "", "bad request").await;
        return;
    };
    if !req.upgrade {
        match (req.method.as_str(), req.path.as_str()) {
            ("GET", "/") => write_http(&mut tcp, "200 OK", "text/plain", "", "KD Music jam server").await,
            ("GET", "/stats") => {
                let body = {
                    let srv = server.lock().unwrap();
                    srv.snapshot(now_ms()).to_string()
                };
                write_http(&mut tcp, "200 OK", "application/json", "Access-Control-Allow-Origin: *\r\nCache-Control: no-store\r\n", &body).await;
            }
            _ => write_http(&mut tcp, "404 Not Found", "text/plain", "", "not found").await,
        }
        return;
    }
    let Some(raw) = req.path.strip_prefix("/jam/") else {
        write_http(&mut tcp, "404 Not Found", "text/plain", "", "not found").await;
        return;
    };
    let code = raw.to_ascii_uppercase();
    if code.len() != 6 || !code.bytes().all(|b| ALPHABET.contains(&b)) {
        write_http(&mut tcp, "400 Bad Request", "text/plain", "", "bad room code").await;
        return;
    }
    let Ok(ws) = tokio_tungstenite::accept_async(tcp).await else { return };
    let (mut sink, mut stream) = ws.split();

    let create = req.param("create");
    if !matches!(create.as_deref(), Some("0" | "1")) || req.param("v").is_some_and(|v| v != "1") {
        send_error(&mut sink, "bad", "expected create=0|1 and v=1").await;
        let _ = sink.send(close_frame(4000, "bad")).await;
        return;
    }
    let create = create.unwrap();
    let name = clean_name(&req.param("name").unwrap_or_default());
    let resume = req.param("resume").filter(|t| is_token(t));
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

    // Join (or refuse), under one lock, so the welcome is a consistent snapshot
    // and no broadcast can slip between registering and the welcome.
    enum Join {
        Reject { code: &'static str, msg: &'static str, close: u16 },
        Joined { welcome: String, others: Vec<OutTx>, updates: Vec<String>, me: String, name: String, pending: bool },
    }
    let now = now_ms();
    let join = {
        let mut srv = server.lock().unwrap();
        let expired = |room: &Room| room.members.is_empty() && room.empty_since.is_some_and(|t| now - t >= GRACE_MS);
        let eff_max = |room: &Room| {
            room.party
                .get("max_members")
                .and_then(Value::as_u64)
                .map(|n| (n as usize).min(MAX_MEMBERS))
                .unwrap_or(MAX_MEMBERS)
        };
        let has_tomb = resume
            .as_ref()
            .and_then(|tok| srv.rooms.get(&code).and_then(|r| r.tombs.get(tok)))
            .is_some_and(|t| t.expires > now);
        let mut reject: Option<Join> = None;
        if create == "1" && srv.rooms.get(&code).is_some_and(|r| !r.members.is_empty()) {
            reject = Some(Join::Reject { code: "taken", msg: "that room code is in use", close: 4009 });
        } else if create == "0" {
            match srv.rooms.get(&code) {
                None => reject = Some(Join::Reject { code: "not_found", msg: "no such room", close: 4004 }),
                Some(room) if expired(room) => {
                    reject = Some(Join::Reject { code: "not_found", msg: "no such room", close: 4004 });
                }
                Some(room)
                    if room.party.get("locked").and_then(Value::as_bool).unwrap_or(false) && !has_tomb =>
                {
                    reject = Some(Join::Reject { code: "locked", msg: "that party is locked", close: 4003 });
                }
                Some(room) if room.members.len() >= eff_max(room) => {
                    reject = Some(Join::Reject { code: "full", msg: "that room is full", close: 4029 });
                }
                _ => {}
            }
        }
        match reject {
            Some(r) => r,
            None => {
                if create == "1" {
                    // Nobody is here, so whatever an abandoned room left can go.
                    srv.rooms.insert(code.clone(), Room::new());
                }
                let room = srv.rooms.get_mut(&code).unwrap();
                if needs_approval(room, &create, has_tomb) {
                    // Approval party: park the connection as pending until
                    // the host admits it (the timeout below rejects it).
                    let me = random_id();
                    let token = token_id();
                    room.pending.push(Pending { id: me.clone(), name: name.clone(), tx: out_tx.clone(), token });
                    let host_txs: Vec<OutTx> = room.members.iter().find(|x| x.id == room.host).map(|x| vec![x.tx.clone()]).unwrap_or_default();
                    let updates = vec![room.pending_frame()];
                    Join::Joined { welcome: r#"{"t":"pending_approval"}"#.to_string(), others: host_txs, updates, me, name: name.clone(), pending: true }
                } else {
                // A live tombstone means a dropped member coming back: same
                // id, same join place, role and flair restored.
                let tomb = resume.as_ref().and_then(|t| room.tombs.remove(t)).filter(|t| t.expires > now);
                let (me, my_name, joined_seq, restored) = if let Some(t) = tomb {
                    if room.host == t.id {
                        room.host_away_since = None;
                    }
                    if let Some(role) = &t.role {
                        room.roles.insert(t.id.clone(), Value::String(role.clone()));
                    }
                    if let Some(flair) = &t.flair {
                        room.flairs.insert(t.id.clone(), Value::String(flair.clone()));
                    }
                    let restored = t.role.is_some() || t.flair.is_some();
                    (t.id, t.name, t.joined, restored)
                } else {
                    room.seq += 1;
                    (random_id(), name.clone(), room.seq, false)
                };
                if room.members.is_empty() {
                    room.host = me.clone();
                    room.host_away_since = None;
                }
                room.empty_since = None;
                let token = token_id();
                room.members.push(Member { id: me.clone(), name: my_name.clone(), tx: out_tx.clone(), joined: joined_seq, token: token.clone(), last_chat: 0 });
                room.members.sort_by_key(|m| m.joined);
                let welcome = room.welcome_frame(room.members.iter().find(|x| x.id == me).unwrap(), now);
                let mut updates = vec![room.members_frame()];
                if restored {
                    updates.push(json!({ "t": "roles", "roles": Value::Object(room.roles.clone()) }).to_string());
                    updates.push(json!({ "t": "flairs", "flairs": Value::Object(room.flairs.clone()) }).to_string());
                }
                let joined = Join::Joined {
                    others: room.txs(Some(&me)),
                    updates,
                    welcome,
                    me,
                    name: my_name,
                    pending: false,
                };
                let count = room.members.len();
                srv.record(if create == "1" { "create" } else { "join" }, &code, count, now);
                joined
                }
            }
        }
    };

    match join {
        Join::Reject { code: reject_code, msg, close } => {
            send_error(&mut sink, reject_code, msg).await;
            let _ = sink.send(close_frame(close, reject_code)).await;
        }
        Join::Joined { welcome, others, updates, me, name, pending } => {
            let _ = out_tx.send(welcome);
            // The room holds this member's other clone now. Dropping ours is
            // what lets the channel close (after a queued `ended`) when the
            // room goes away, which the loop below turns into close 1000.
            drop(out_tx);
            for u in &updates {
                send_to(&others, u);
            }
            // Ours is the last use of these clones: holding them open for
            // the whole session would keep kicked members' channels alive.
            drop(others);
            if pending {
                // Unanswered join requests expire: tell the waiter, drop
                // the pending slot, and refresh the host's list.
                let server = server.clone();
                let code = code.clone();
                let me = me.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    let (tx, others, frame) = {
                        let mut srv = server.lock().unwrap();
                        let Some(room) = srv.rooms.get_mut(&code) else { return };
                        let Some(pos) = room.pending.iter().position(|p| p.id == me) else { return };
                        let p = room.pending.remove(pos);
                        (p.tx, room.txs(None), room.pending_frame())
                    };
                    let _ = tx.send(json!({ "t": "error", "code": "rejected", "msg": "The host didn't let you in" }).to_string());
                    send_to(&others, &frame);
                });
            }
            println!("[jam] {me} ({name}) joined room {code}");
            let mut tokens = BURST;
            let mut last = Instant::now();
            let mut done = false;
            loop {
                tokio::select! {
                    msg = out_rx.recv() => match msg {
                        Some(text) => {
                            if sink.send(Message::text(text)).await.is_err() {
                                break;
                            }
                        }
                        // Our channel was dropped because the room ended: the
                        // `ended` line was already queued ahead of this close.
                        None => {
                            let _ = sink.send(close_frame(1000, "bye")).await;
                            break;
                        }
                    },
                    msg = stream.next() => match msg {
                        Some(Ok(Message::Text(text))) => {
                            match on_text(&server, &code, &me, &name, &mut tokens, &mut last, text.to_string(), &mut sink).await {
                                Flow::Continue => {}
                                Flow::Done => {
                                    done = true;
                                    break;
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            let _ = sink.send(Message::Pong(payload)).await;
                        }
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                        Some(Ok(_)) => {}
                    },
                }
            }
            if !done {
                leave(&server, &code, &me, false);
            }
        }
    }
}

const USAGE: &str = "ytm-rs jam relay — a standalone Rust server for ytm-rs Listen together rooms\n\nUSAGE:\n    ytm-jam-server [--addr <IP:PORT> | --port <PORT>]\n\nOPTIONS:\n    --addr <IP:PORT>   Listen address (default: 127.0.0.1:8787, or $ADDR, or 0.0.0.0:$PORT)\n    --port <PORT>      Listen on 0.0.0.0:<PORT>\n    -h, --help         Show this help\n\nThe app connects with YTM_JAM_SERVER=ws://<this host>:<port> (front with a TLS\nterminator for wss://). GET / answers a banner, GET /stats the same counters\nthe Cloudflare Worker reports — no room codes, ever.";

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let mut addr: Option<String> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--addr" => addr = args.next(),
            "--port" => addr = args.next().map(|p| format!("0.0.0.0:{p}")),
            "-h" | "--help" => {
                println!("{USAGE}");
                return;
            }
            other => {
                eprintln!("unknown argument {other}\n\n{USAGE}");
                std::process::exit(2);
            }
        }
    }
    let addr = addr
        .or_else(|| std::env::var("ADDR").ok())
        .or_else(|| std::env::var("PORT").ok().map(|p| format!("0.0.0.0:{p}")))
        .unwrap_or_else(|| "127.0.0.1:8787".to_owned());
    let listener = TcpListener::bind(&addr).await.unwrap_or_else(|e| {
        eprintln!("[jam] cannot bind {addr}: {e}");
        std::process::exit(1);
    });
    println!("[jam] ytm-rs jam relay on ws://{addr}/jam/<CODE> (plain ws; front it with TLS for wss://)");
    let server: Shared = Arc::new(Mutex::new(Server::new()));
    loop {
        match listener.accept().await {
            Ok((tcp, _)) => {
                let server = server.clone();
                tokio::spawn(handle_conn(tcp, server));
            }
            Err(e) => eprintln!("[jam] accept: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_of_known_dates() {
        assert_eq!(day_of(0), "1970-01-01");
        assert_eq!(day_of(86_400_000), "1970-01-02");
        assert_eq!(day_of(1_700_000_000_000), "2023-11-14");
        assert_eq!(day_of(1_709_164_800_000), "2024-02-29"); // leap day
    }

    #[test]
    fn names_and_chats_are_cleaned() {
        assert_eq!(clean_name("  Al\u{7}ice  "), "Alice");
        assert_eq!(clean_name(""), "Guest");
        assert_eq!(clean_name(&"x".repeat(40)).chars().count(), 32);
        assert_eq!(clean_chat("  hi\u{7} there ").as_deref(), Some("hi there"));
        assert_eq!(clean_chat("   "), None);
        assert_eq!(clean_chat(&"x".repeat(600)).unwrap().chars().count(), MAX_CHAT_CHARS);
    }

    #[test]
    fn ids_and_room_codes() {
        assert!(plain_id("abc-123_X"));
        assert!(!plain_id(""));
        assert!(!plain_id("has space"));
        assert!(!plain_id(&"x".repeat(65)));
        assert!(valid_role("queen") && valid_role("dj") && valid_role("mod") && valid_role("vip"));
        assert!(!valid_role("king") && !valid_role("partner") && !valid_role(""));
        assert!(valid_flair("partner") && !valid_flair("dj"));
        assert_eq!(token_id().len(), 24);
        assert!(is_token(&token_id()) && !is_token("short"));
        assert!(valid_reaction("🔥") && !valid_reaction("💀"));
        let party = clean_party(&json!({ "name": "  hi\u{7}  ", "vibe": "bogus", "max_members": 99, "slowmode": 7 }));
        assert_eq!(party["name"], "hi");
        assert_eq!(party["vibe"], "");
        assert_eq!(party["max_members"], 16);
        assert_eq!(party["slowmode"], 0);
        let cmd = |v: Value| valid_cmd(&mut v.clone()).is_some();
        assert!(cmd(json!({ "k": "remove", "entry": "abc-123" })));
        assert!(cmd(json!({ "k": "love", "entry": "abc-123" })));
        assert!(cmd(json!({ "k": "move", "entry": "a1", "after": null })));
        assert!(cmd(json!({ "k": "voteskip" })));
        assert!(!cmd(json!({ "k": "remove", "entry": "../x" })));
        assert_eq!(chat_id(Some(&json!("mine-1"))), "mine-1");
        for bad in [json!(1), json!(""), json!("a b")] {
            let fresh = chat_id(Some(&bad));
            assert_eq!(fresh.len(), 8);
            assert!(fresh.bytes().all(|b| ALPHABET.contains(&b)));
        }
        let code = random_id();
        assert_eq!(code.len(), 8);
        assert!(code.bytes().all(|b| ALPHABET.contains(&b)));
        assert!(youtube_image("https://i.ytimg.com/vi/x/hqdefault.jpg"));
        assert!(!youtube_image("http://i.ytimg.com/x.jpg"));
        assert!(!youtube_image("https://ytimg.com.evil.example/x.jpg"));
    }

    #[test]
    fn approval_waits_only_for_new_guests_in_approval_parties() {
        let mut room = Room::new();
        // Empty party: the first joiner hosts, nobody waits.
        room.party = json!({ "approval": true });
        assert!(!needs_approval(&room, "0", false));
        room.members.push(Member { id: "h".into(), name: "H".into(), tx: mpsc::unbounded_channel().0, joined: 1, token: String::new(), last_chat: 0 });
        assert!(needs_approval(&room, "0", false));
        assert!(!needs_approval(&room, "1", false));
        assert!(!needs_approval(&room, "0", true));
        room.party = json!({ "approval": false });
        assert!(!needs_approval(&room, "0", false));
    }

    #[test]
    fn state_validation_cleans_thumbs() {
        let mut m = json!({
            "vid": "dQw4w9WgXcQ", "pos": 1.5, "playing": true, "index": 0, "by": {},
            "queue": [{ "id": "dQw4w9WgXcQ", "thumbs": [
                { "url": "https://i.ytimg.com/a.jpg" }, { "url": "https://evil.example/b.jpg" }
            ] }],
        })
        .as_object()
        .unwrap()
        .clone();
        assert!(valid_state(&mut m));
        assert_eq!(m["queue"][0]["thumbs"].as_array().unwrap().len(), 1);

        let mut bad = json!({
            "vid": "dQw4w9WgXcQ", "pos": 1.5, "playing": true, "index": 0, "by": {},
            "queue": [{ "id": "not a video" }],
        })
        .as_object()
        .unwrap()
        .clone();
        assert!(!valid_state(&mut bad));
    }

    #[test]
    fn query_decoding() {
        assert_eq!(percent_decode("%20%20Al%07ice+") , "  Al\u{7}ice ");
        assert_eq!(percent_decode("100%25"), "100%");
        assert_eq!(percent_decode("%zz"), "%zz");
    }

    #[test]
    fn stats_mirror_the_worker_shape() {
        let mut srv = Server::new();
        let t0 = 1_700_000_000_000;
        let member = |id: &str| {
            let (tx, _rx) = mpsc::unbounded_channel::<String>();
            Member { id: id.to_owned(), name: id.to_owned(), tx, joined: 0, token: String::new(), last_chat: 0 }
        };
        let mut room = Room::new();
        room.host = "AAAABBBB".into();
        room.members.push(member("AAAABBBB"));
        srv.rooms.insert("ABC234".into(), room);
        srv.record("create", "ABC234", 1, t0);
        srv.rooms.get_mut("ABC234").unwrap().members.push(member("CCCCDDDD"));
        srv.record("join", "ABC234", 2, t0 + 1_000);
        let snap = srv.snapshot(t0 + 2_000);
        assert_eq!(snap["live"], json!({ "rooms": 1, "listeners": 2, "largest_room": 2 }));
        assert_eq!(snap["totals"]["rooms_created"], 1);
        assert_eq!(snap["totals"]["guest_joins"], 1);
        assert_eq!(snap["peaks"]["listeners"], 2);
        assert_eq!(snap["daily"][0]["day"], "2023-11-14");
        assert_eq!(snap["daily"][0]["rooms"], 1);
        assert!(!snap.to_string().contains("ABC234"));
        srv.rooms.remove("ABC234");
        srv.record("end", "ABC234", 0, t0 + 120_000);
        let snap = srv.snapshot(t0 + 121_000);
        assert_eq!(snap["totals"]["rooms_ended"], 1);
        assert_eq!(snap["totals"]["sessions"], 1);
        assert_eq!(snap["live"]["listeners"], 0);
    }
}
