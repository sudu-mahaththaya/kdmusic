//! ytm-rs Jam relay. One Durable Object per room relays small JSON control
//! messages between a host and its guests; audio never passes through here.
//! See README.md for the protocol.

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::cell::{Cell, RefCell};
use worker::*;

const ALPHABET: &[u8] = b"ABCDEFGHJKMNPQRSTUVWXYZ23456789";
const MAX_MEMBERS: usize = 16;
const MAX_FRAME: usize = 256 * 1024;
const GRACE_MS: i64 = 5 * 60 * 1000;
/// How long a dropped host stays host-in-waiting before the earliest member
/// takes over (mirrors the standalone relay).
const HOST_GRACE_MS: i64 = 60 * 1000;
/// How long a dropped member's identity waits for a resume-token rejoin.
const TOMB_MS: f64 = 120_000.0;
const BURST: f64 = 20.0;
const RATE_PER_SEC: f64 = 5.0;
/// Longest chat line, in characters. Clients enforce the same.
const MAX_CHAT_CHARS: usize = 500;
/// Chat lines kept for late joiners, in storage under "chat".
const CHAT_HISTORY: usize = 50;
/// How often a room with people in it reports to Stats, so a room whose
/// object died without saying so drops out of the live counts.
const BEAT_MS: i64 = 10 * 60 * 1000;

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let url = req.url()?;
    if url.path() == "/" {
        return Response::ok("KD Music jam server");
    }
    if url.path() == "/stats" {
        return stats_stub(&env)?.fetch_with_str("https://stats/stats").await;
    }
    let Some(raw) = url.path().strip_prefix("/jam/") else {
        return Response::error("not found", 404);
    };
    let code = raw.to_ascii_uppercase();
    if code.len() != 6 || !code.bytes().all(|b| ALPHABET.contains(&b)) {
        return Response::error("bad room code", 400);
    }
    let upgrade = req.headers().get("Upgrade")?.unwrap_or_default();
    if !upgrade.eq_ignore_ascii_case("websocket") {
        return Response::error("expected a websocket upgrade", 426);
    }
    let stub = env.durable_object("ROOMS")?.id_from_name(&code)?.get_stub()?;
    stub.fetch_with_request(req).await
}

/// Room-wide settings, kept in storage under "meta".
#[derive(Serialize, Deserialize, Default)]
struct Meta {
    host: String,
    control: bool,
    /// Guests may not add songs (they may by default).
    #[serde(default)]
    no_queue: bool,
    /// Join counter, so "earliest joined" is unambiguous.
    seq: u32,
    #[serde(default)]
    empty_since: Option<f64>,
    /// Bumped on every host change, stamped onto state/tick frames.
    #[serde(default)]
    epoch: u64,
    /// When the host's socket vanished (migration grace running).
    #[serde(default)]
    host_away_since: Option<f64>,
}

/// Per-socket data, kept in the socket attachment so it survives hibernation.
#[derive(Serialize, Deserialize)]
struct Member {
    id: String,
    name: String,
    joined: u32,
    // token bucket for rate limiting
    tokens: f64,
    last: f64,
    /// Set once we've processed this socket's departure.
    #[serde(default)]
    gone: bool,
    /// The host's latest playhead. Ticks arrive every few seconds, so they live
    /// here (attachments survive hibernation) instead of costing a storage write each.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tick: Option<Value>,
    /// This connection's resume token (rotated on every join).
    #[serde(default)]
    token: String,
    /// playing|paused|buffering, as last reported.
    #[serde(default)]
    presence: String,
    /// When its last chat line was accepted (slowmode), in ms.
    #[serde(default)]
    last_chat: f64,
    /// Waiting for the host's admit (approval parties): accepted socket,
    /// but not a member yet — no welcome, no broadcasts, no lists.
    #[serde(default)]
    pending: bool,
    /// When the join request arrived (60s expiry), in ms.
    #[serde(default)]
    pending_since: f64,
}

#[durable_object]
pub struct Room {
    state: State,
    env: Env,
}

impl DurableObject for Room {
    fn new(state: State, env: Env) -> Self {
        // Keepalives are answered by the runtime without waking us up.
        if let Ok(pair) = WebSocketRequestResponsePair::new("ping", "pong") {
            state.set_websocket_auto_response(&pair);
        }
        Self { state, env }
    }

    async fn fetch(&self, req: Request) -> Result<Response> {
        let url = req.url()?;
        let param = |k: &str| url.query_pairs().find(|(n, _)| n == k).map(|(_, v)| v.into_owned());
        let create = param("create");
        let pair = WebSocketPair::new()?;
        if !matches!(create.as_deref(), Some("0" | "1")) || param("v").is_some_and(|v| v != "1") {
            return self.reject(pair, "bad", "expected create=0|1 and v=1");
        }

        let storage = self.state.storage();
        let now = now();
        let members = self.members(None);
        let resume = param("resume").filter(|t| is_token(t));
        let party: Value = storage
            .get::<String>("party")
            .await?
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_else(default_party);
        let mut tombs: Map<String, Value> = storage
            .get::<String>("tombs")
            .await?
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        let tomb = resume
            .as_deref()
            .and_then(|t| tombs.get(t))
            .filter(|v| v.get("expires").and_then(Value::as_f64).is_some_and(|e| e > now))
            .cloned();
        let eff_max = party
            .get("max_members")
            .and_then(Value::as_u64)
            .map(|n| (n as usize).min(MAX_MEMBERS))
            .unwrap_or(MAX_MEMBERS);
        let mut meta = match storage.get::<Meta>("meta").await? {
            _ if create.as_deref() == Some("1") => {
                if !members.is_empty() {
                    return self.reject(pair, "taken", "that room code is in use");
                }
                // Nobody is here, so whatever an abandoned room left behind can go.
                storage.delete_all().await?;
                Meta::default()
            }
            Some(m) => {
                let expired = members.is_empty()
                    && m.empty_since.is_some_and(|t| now - t >= GRACE_MS as f64);
                if expired {
                    return self.reject(pair, "not_found", "no such room");
                }
                if party.get("locked").and_then(Value::as_bool).unwrap_or(false) && tomb.is_none() {
                    return self.reject(pair, "locked", "that party is locked");
                }
                if members.len() >= eff_max {
                    return self.reject(pair, "full", "the room is full");
                }
                m
            }
            None => return self.reject(pair, "not_found", "no such room"),
        };

        if needs_approval(&party, create.as_deref(), tomb.is_some(), members.is_empty()) {
            let me = Member {
                id: random_id(),
                name: clean_name(&param("name").unwrap_or_default()),
                joined: 0,
                tokens: BURST,
                last: now,
                gone: false,
                tick: None,
                token: token_id(),
                presence: String::new(),
                last_chat: 0.0,
                pending: true,
                pending_since: now,
            };
            let ws = pair.server;
            self.state.accept_web_socket(&ws);
            ws.serialize_attachment(&me)?;
            send(&ws, &json!({ "t": "pending_approval" }));
            self.broadcast(&self.pending_frame(), None);
            storage.set_alarm(60_000).await?;
            return Response::from_websocket(pair.client);
        }

        // A live tombstone is a dropped member coming back: same id and join
        // place, role and flair restored below; a kick deletes the tombstone,
        // so the kicked never resurrect.
        let restored = tomb.is_some();
        let (my_id, my_name, my_joined) = match &tomb {
            Some(t) => (
                t.get("id").and_then(Value::as_str).unwrap_or_default().to_owned(),
                t.get("name").and_then(Value::as_str).unwrap_or_default().to_owned(),
                t.get("joined").and_then(Value::as_u64).unwrap_or(0) as u32,
            ),
            None => {
                meta.seq += 1;
                (random_id(), clean_name(&param("name").unwrap_or_default()), meta.seq)
            }
        };
        if let Some(t) = &tomb {
            if let Some(role) = t.get("role").and_then(Value::as_str) {
                let mut roles_map = load_map(&storage, "roles").await?;
                roles_map.insert(my_id.clone(), role.into());
                storage.put("roles", serde_json::to_string(&Value::Object(roles_map))?).await?;
            }
            if let Some(flair) = t.get("flair").and_then(Value::as_str) {
                let mut flairs_map = load_map(&storage, "flairs").await?;
                flairs_map.insert(my_id.clone(), flair.into());
                storage.put("flairs", serde_json::to_string(&Value::Object(flairs_map))?).await?;
            }
            if let Some(tok) = &resume {
                tombs.remove(tok);
            }
            storage.put("tombs", serde_json::to_string(&Value::Object(tombs.clone()))?).await?;
        }
        let my_token = token_id();
        let me = Member {
            id: my_id,
            name: my_name,
            joined: my_joined,
            tokens: BURST,
            last: now,
            gone: false,
            tick: None,
            token: my_token.clone(),
            presence: String::new(),
            last_chat: 0.0,
            pending: false,
            pending_since: 0.0,
        };
        if restored && meta.host == me.id {
            meta.host_away_since = None;
        }
        // First one in (or back into an emptied room) hosts.
        if members.is_empty() {
            meta.host = me.id.clone();
            meta.host_away_since = None;
        }
        meta.empty_since = None;
        storage.put("meta", &meta).await?;
        storage.set_alarm(BEAT_MS).await?;

        let ws = pair.server;
        self.state.accept_web_socket(&ws);
        ws.serialize_attachment(&me)?;

        let mut everyone: Vec<(u32, String, String)> = members.iter().map(|(_, m)| (m.joined, m.id.clone(), m.name.clone())).collect();
        everyone.push((me.joined, me.id.clone(), me.name.clone()));
        everyone.sort_by_key(|(joined, _, _)| *joined);
        let list: Vec<Value> = everyone.iter().map(|(_, id, name)| json!({ "id": id, "name": name })).collect();
        let mut presence_map = Map::new();
        for (_, m) in &members {
            if !m.presence.is_empty() {
                presence_map.insert(m.id.clone(), m.presence.clone().into());
            }
        }
        let stored = |s: Option<String>| s.and_then(|s| serde_json::from_str::<Value>(&s).ok());
        // The newest tick any member holds; the one saved with the last state if none does.
        let latest = |m: &&(WebSocket, Member)| m.1.tick.as_ref().and_then(|t| t["ts"].as_u64());
        let tick = members.iter().max_by_key(latest).and_then(|(_, m)| m.tick.clone());
        // Chat history for late joiners, oldest first (older relays send none).
        let chat: Vec<Value> = stored(storage.get("chat").await?).and_then(|v| v.as_array().cloned()).unwrap_or_default();
        // Special roles the host handed out, for late joiners.
        let roles: Value = stored(storage.get("roles").await?).unwrap_or_else(|| json!({}));
        let flairs: Value = stored(storage.get("flairs").await?).unwrap_or_else(|| json!({}));
        let pinned: Value = stored(storage.get("pinned").await?).unwrap_or(Value::Null);
        send(&ws, &json!({
            "t": "welcome", "you": me.id, "host": meta.host, "control": meta.control, "queue": !meta.no_queue,
            "members": list, "roles": roles.clone(), "flairs": flairs.clone(), "party": party,
            "presence": Value::Object(presence_map), "pinned": pinned, "epoch": meta.epoch,
            "host_away": meta.host_away_since.is_some(), "resume": my_token,
            "chat": chat, "now": now as u64,
            "state": stored(storage.get("state").await?),
            "tick": match tick {
                Some(t) => Some(t),
                None => stored(storage.get("tick").await?),
            },
        }));
        // The newcomer already has the list in its welcome.
        let update = self.members_update(&meta, &list);
        for (other, _) in &members {
            send_text(other, &update);
            if restored {
                send_text(other, &json!({ "t": "roles", "roles": roles }).to_string());
                send_text(other, &json!({ "t": "flairs", "flairs": flairs }).to_string());
            }
        }
        let ev = if create.as_deref() == Some("1") { "create" } else { "join" };
        self.report(ev, list.len()).await;
        Response::from_websocket(pair.client)
    }

    async fn websocket_message(&self, ws: WebSocket, msg: WebSocketIncomingMessage) -> Result<()> {
        let Some(mut me) = ws.deserialize_attachment::<Member>()? else { return Ok(()) };
        if me.gone {
            return Ok(());
        }
        let now = now();
        me.tokens = (me.tokens + (now - me.last) / 1000.0 * RATE_PER_SEC).min(BURST);
        me.last = now;
        let limited = me.tokens < 1.0;
        if !limited {
            me.tokens -= 1.0;
        }
        ws.serialize_attachment(&me)?;
        if limited {
            return error(&ws, "rate", "slow down");
        }

        let WebSocketIncomingMessage::String(text) = msg else {
            return error(&ws, "bad", "binary frames are not supported");
        };
        if text.len() > MAX_FRAME {
            return error(&ws, "bad", "frame too large");
        }
        let Ok(Value::Object(mut m)) = serde_json::from_str::<Value>(&text) else {
            return error(&ws, "bad", "expected a JSON object");
        };
        let t = m.remove("t").and_then(|t| t.as_str().map(String::from)).unwrap_or_default();

        let storage = self.state.storage();
        let Some(mut meta) = storage.get::<Meta>("meta").await? else { return Ok(()) };
        let is_host = meta.host == me.id;
        let roles_map = load_map(&storage, "roles").await?;
        let my_role = roles_map.get(&me.id).and_then(Value::as_str).map(String::from);
        let is_mod = my_role.as_deref() == Some("mod");
        let is_dj = my_role.as_deref() == Some("dj");
        let muted_map = load_map(&storage, "muted").await?;
        let muted_until = muted_map.get(&me.id).and_then(Value::as_f64).unwrap_or(0.0);
        let party: Value = storage
            .get::<String>("party")
            .await?
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_else(default_party);
        if matches!(t.as_str(), "state" | "tick" | "control" | "end" | "role" | "transfer" | "admit" | "slice") && !is_host {
            return error(&ws, "denied", "only the host can do that");
        }
        if !matches!(t.as_str(), "ping" | "bye") && muted_until > now {
            return error(&ws, "denied", "You're muted");
        }
        if me.pending && t != "bye" {
            return error(&ws, "denied", "waiting for the host's approval");
        }

        match t.as_str() {
            "ping" => send(&ws, &json!({ "t": "pong", "c": m.get("c"), "s": now as u64 })),
            "state" => {
                if !valid_state(&mut m) {
                    return error(&ws, "bad", "malformed state");
                }
                m.insert("ts".into(), (now as u64).into());
                m.insert("epoch".into(), meta.epoch.into());
                // A full state also resets the playhead late joiners see.
                let tick = json!({ "vid": m["vid"], "pos": m["pos"], "playing": m["playing"], "ts": now as u64, "epoch": meta.epoch });
                storage.put("state", serde_json::to_string(&m)?).await?;
                storage.put("tick", tick.to_string()).await?;
                me.tick = Some(tick);
                ws.serialize_attachment(&me)?;
                m.insert("t".into(), "state".into());
                self.broadcast(&Value::Object(m), Some(&ws));
            }
            "tick" => {
                if !valid_tick(&m) {
                    return error(&ws, "bad", "malformed tick");
                }
                m.insert("ts".into(), (now as u64).into());
                m.insert("epoch".into(), meta.epoch.into());
                me.tick = Some(json!({ "vid": m["vid"], "pos": m["pos"], "playing": m["playing"], "ts": now as u64, "epoch": meta.epoch }));
                ws.serialize_attachment(&me)?;
                m.insert("t".into(), "tick".into());
                self.broadcast(&Value::Object(m), Some(&ws));
            }
            "control" => {
                let Some(on) = m.get("on").and_then(Value::as_bool) else {
                    return error(&ws, "bad", "control needs on: bool");
                };
                meta.control = on;
                // Optional: older clients only send `on`.
                if let Some(queue) = m.get("queue").and_then(Value::as_bool) {
                    meta.no_queue = !queue;
                }
                storage.put("meta", &meta).await?;
                self.broadcast(&json!({ "t": "control", "on": on, "queue": !meta.no_queue }), None);
            }
            "end" => {
                storage.delete_alarm().await?;
                storage.delete_all().await?;
                for (other, mut member) in self.members(None) {
                    member.gone = true;
                    let _ = other.serialize_attachment(&member);
                    send(&other, &json!({ "t": "ended" }));
                    let _ = other.close(Some(1000), Some("ended"));
                }
                self.report("end", 0).await;
            }
            "req" => {
                let mut cmd = m.remove("cmd").unwrap_or(Value::Null);
                let Some(kind) = valid_cmd(&mut cmd) else {
                    return error(&ws, "bad", "malformed req");
                };
                let gated = matches!(kind, "toggle" | "skip" | "prev" | "seek" | "jump");
                if gated && !meta.control && !is_host && !is_dj && !is_mod {
                    return error(&ws, "denied", "Only the host can control playback");
                }
                let adding = matches!(kind, "add" | "next");
                if adding && meta.no_queue && !is_host {
                    return error(&ws, "denied", "The host turned off adding songs");
                }
                let fwd = json!({ "t": "req", "from": me.id, "name": me.name, "cmd": cmd });
                if let Some((host, _)) = self.members(None).iter().find(|(_, x)| x.id == meta.host) {
                    send(host, &fwd);
                }
            }
            "role" => {
                let Some(target) = m.get("id").and_then(Value::as_str) else {
                    return error(&ws, "bad", "role needs a member id");
                };
                if target == meta.host {
                    return error(&ws, "bad", "the host needs no role");
                }
                if self.members(None).iter().all(|(_, x)| x.id != target) {
                    return error(&ws, "bad", "no such member");
                }
                let mut roles = roles_map.clone();
                match m.get("role") {
                    Some(Value::Null) | None => {
                        roles.remove(target);
                    }
                    Some(Value::String(role)) if valid_role(role) => {
                        roles.insert(target.to_owned(), role.clone().into());
                    }
                    _ => return error(&ws, "bad", "unknown role"),
                }
                storage.put("roles", serde_json::to_string(&Value::Object(roles.clone()))?).await?;
                self.broadcast(&json!({ "t": "roles", "roles": roles }), None);
            }
            "chat" => {
                let slowmode = party.get("slowmode").and_then(Value::as_u64).unwrap_or(0);
                if slowmode > 0 && !is_host && !is_mod && now - me.last_chat < slowmode as f64 * 1000.0 {
                    return error(&ws, "denied", "Slowmode is on");
                }
                let Some(text) = m.get("text").and_then(Value::as_str).and_then(clean_chat) else {
                    return error(&ws, "bad", "empty chat");
                };
                // From and name are ours, never the sender's claim, and everyone
                // gets the line, the sender included: its echo is its confirmation.
                let line = json!({
                    "t": "chat", "id": chat_id(m.get("id")), "from": me.id, "name": me.name,
                    "text": text, "ts": now as u64,
                });
                let mut history: Vec<Value> = storage
                    .get::<String>("chat")
                    .await?
                    .and_then(|s| serde_json::from_str(&s).ok())
                    .unwrap_or_default();
                history.push(line.clone());
                let excess = history.len().saturating_sub(CHAT_HISTORY);
                if excess > 0 {
                    history.drain(..excess);
                }
                storage.put("chat", serde_json::to_string(&history)?).await?;
                me.last_chat = now;
                ws.serialize_attachment(&me)?;
                self.broadcast(&line, None);
            }
            "admit" => {
                let Some(target) = m.get("id").and_then(Value::as_str).map(String::from) else {
                    return error(&ws, "bad", "admit needs a member id");
                };
                let allow = m.get("allow").and_then(Value::as_bool).unwrap_or(true);
                let mut pendings = self.pending_now();
                let Some(pos) = pendings.iter().position(|(_, x)| x.id == target) else {
                    return error(&ws, "bad", "no such pending member");
                };
                if !allow {
                    let (tws, mut pm) = pendings.remove(pos);
                    pm.gone = true;
                    let _ = tws.serialize_attachment(&pm);
                    send(&tws, &json!({ "t": "error", "code": "rejected", "msg": "The host didn't let you in" }));
                    let _ = tws.close(Some(1000), Some("rejected"));
                    self.broadcast(&self.pending_frame(), None);
                } else {
                    let eff_max = party
                        .get("max_members")
                        .and_then(Value::as_u64)
                        .map(|n| (n as usize).min(MAX_MEMBERS))
                        .unwrap_or(MAX_MEMBERS);
                    if self.members(None).len() >= eff_max {
                        return error(&ws, "bad", "the party is full");
                    }
                    let (tws, mut pm) = pendings.remove(pos);
                    meta.seq += 1;
                    pm.joined = meta.seq;
                    pm.pending = false;
                    pm.pending_since = 0.0;
                    if self.members(None).is_empty() {
                        meta.host = pm.id.clone();
                        meta.host_away_since = None;
                    }
                    meta.empty_since = None;
                    storage.put("meta", &meta).await?;
                    tws.serialize_attachment(&pm)?;
                    let members = self.members(None);
                    let list = member_list(&members);
                    let mut presence_map = Map::new();
                    for (_, mm) in &members {
                        if !mm.presence.is_empty() {
                            presence_map.insert(mm.id.clone(), mm.presence.clone().into());
                        }
                    }
                    let stored = |s: Option<String>| s.and_then(|s| serde_json::from_str::<Value>(&s).ok());
                    let chat: Vec<Value> = stored(storage.get("chat").await?).and_then(|v| v.as_array().cloned()).unwrap_or_default();
                    let roles: Value = stored(storage.get("roles").await?).unwrap_or_else(|| json!({}));
                    let flairs: Value = stored(storage.get("flairs").await?).unwrap_or_else(|| json!({}));
                    let pinned: Value = stored(storage.get("pinned").await?).unwrap_or(Value::Null);
                    let member_tick = members
                        .iter()
                        .max_by_key(|(_, mm)| mm.tick.as_ref().and_then(|t| t["ts"].as_u64()))
                        .and_then(|(_, mm)| mm.tick.clone());
                    let tick = match member_tick {
                        Some(t) => Some(t),
                        None => stored(storage.get("tick").await?),
                    };
                    send(&tws, &json!({
                        "t": "welcome", "you": pm.id, "host": meta.host, "control": meta.control, "queue": !meta.no_queue,
                        "members": list.clone(), "roles": roles, "flairs": flairs, "party": party,
                        "presence": Value::Object(presence_map), "pinned": pinned, "epoch": meta.epoch,
                        "host_away": meta.host_away_since.is_some(), "resume": pm.token,
                        "chat": chat, "now": now as u64,
                        "state": stored(storage.get("state").await?),
                        "tick": tick,
                    }));
                    let update: Value = serde_json::from_str(&self.members_update(&meta, &list)).unwrap_or(Value::Null);
                    self.broadcast(&update, None);
                    self.broadcast(&self.pending_frame(), None);
                    self.report("join", members.len()).await;
                }
            }
            "slice" => {
                let Some(to) = m.get("to").and_then(Value::as_str) else {
                    return error(&ws, "bad", "slice needs a member id");
                };
                let Some(off) = m.get("off").and_then(Value::as_u64) else {
                    return error(&ws, "bad", "slice needs an offset");
                };
                let mut slice = m.get("slice").cloned().unwrap_or(Value::Null);
                if !clean_slice(&mut slice) {
                    return error(&ws, "bad", "malformed slice");
                }
                match self.members(None).into_iter().find(|(_, x)| x.id == to) {
                    Some((tws, _)) => send(&tws, &json!({ "t": "slice", "off": off, "slice": slice })),
                    None => return error(&ws, "bad", "no such member"),
                }
            }
            "transfer" => {
                let Some(target) = m.get("id").and_then(Value::as_str) else {
                    return error(&ws, "bad", "transfer needs a member id");
                };
                let all = self.members(None);
                if target == me.id {
                    return error(&ws, "bad", "you are already the host");
                }
                if all.iter().all(|(_, x)| x.id != target) {
                    return error(&ws, "bad", "no such member");
                }
                let mut roles = roles_map.clone();
                roles.remove(&me.id);
                roles.remove(target);
                storage.put("roles", serde_json::to_string(&Value::Object(roles.clone()))?).await?;
                meta.host = target.to_owned();
                meta.epoch += 1;
                meta.host_away_since = None;
                storage.put("meta", &meta).await?;
                let update = self.members_update(&meta, &member_list(&all));
                self.broadcast(&json!({ "t": "roles", "roles": Value::Object(roles) }), None);
                self.broadcast(&serde_json::from_str::<Value>(&update).unwrap_or(Value::Null), None);
            }
            "party" => {
                if !is_host && !is_mod {
                    return error(&ws, "denied", "only the host or a mod can do that");
                }
                let Some(raw) = m.get("party") else {
                    return error(&ws, "bad", "party needs settings");
                };
                let party = clean_party(raw);
                storage.put("party", serde_json::to_string(&party)?).await?;
                self.broadcast(&json!({ "t": "party", "party": party, "epoch": meta.epoch }), None);
            }
            "flair" => {
                let mut flairs = load_map(&storage, "flairs").await?;
                match m.get("flair") {
                    Some(Value::Null) | None => {
                        flairs.remove(&me.id);
                    }
                    Some(Value::String(f)) if valid_flair(f) => {
                        flairs.insert(me.id.clone(), f.clone().into());
                    }
                    _ => return error(&ws, "bad", "unknown flair"),
                }
                storage.put("flairs", serde_json::to_string(&Value::Object(flairs.clone()))?).await?;
                self.broadcast(&json!({ "t": "flairs", "flairs": Value::Object(flairs) }), None);
            }
            "react" => {
                let Some(e) = m.get("e").and_then(Value::as_str).filter(|e| valid_reaction(e)) else {
                    return error(&ws, "bad", "unknown reaction");
                };
                self.broadcast(&json!({ "t": "react", "from": me.id, "name": me.name, "e": e, "ts": now as u64 }), None);
            }
            "presence" => {
                let Some(s) = m.get("s").and_then(Value::as_str).filter(|s| matches!(*s, "playing" | "paused" | "buffering")) else {
                    return error(&ws, "bad", "unknown presence");
                };
                me.presence = s.to_owned();
                ws.serialize_attachment(&me)?;
                self.broadcast(&json!({ "t": "presence", "id": me.id, "s": s }), Some(&ws));
            }
            "mute" => {
                if !is_host && !is_mod {
                    return error(&ws, "denied", "only the host or a mod can do that");
                }
                let Some(target) = m.get("id").and_then(Value::as_str) else {
                    return error(&ws, "bad", "mute needs a member id");
                };
                let target_role = roles_map.get(target).and_then(Value::as_str);
                if target == meta.host
                    || self.members(None).iter().all(|(_, x)| x.id != target)
                    || (is_mod && matches!(target_role, Some("queen" | "dj" | "mod")))
                {
                    return error(&ws, "bad", "can't mute them");
                }
                let secs = m.get("secs").and_then(Value::as_i64).unwrap_or(60).clamp(1, 3600);
                let until = now + secs as f64 * 1000.0;
                let mut muted = muted_map.clone();
                muted.insert(target.to_owned(), json!(until));
                storage.put("muted", serde_json::to_string(&Value::Object(muted))?).await?;
                if let Some((tws, _)) = self.members(None).into_iter().find(|(_, x)| x.id == target) {
                    send(&tws, &json!({ "t": "error", "code": "denied", "msg": "You're muted" }));
                }
                self.broadcast(&json!({ "t": "muted", "id": target, "until": until as u64 }), None);
            }
            "kick" => {
                if !is_host && !is_mod {
                    return error(&ws, "denied", "only the host or a mod can do that");
                }
                let Some(target) = m.get("id").and_then(Value::as_str).map(String::from) else {
                    return error(&ws, "bad", "kick needs a member id");
                };
                let target_role = roles_map.get(&target).and_then(Value::as_str).map(String::from);
                if target == meta.host
                    || (is_mod && matches!(target_role.as_deref(), Some("queen" | "dj" | "mod")))
                {
                    return error(&ws, "bad", "can't kick them");
                }
                let mut all = self.members(None);
                let Some(pos) = all.iter().position(|(_, x)| x.id == target) else {
                    return error(&ws, "bad", "no such member");
                };
                let (tws, mut tmember) = all.remove(pos);
                // Their tombstone goes too: a kicked member never resurrects.
                let mut tombs = load_map(&storage, "tombs").await?;
                tombs.remove(&tmember.token);
                storage.put("tombs", serde_json::to_string(&Value::Object(tombs))?).await?;
                let mut roles = roles_map.clone();
                roles.remove(&target);
                storage.put("roles", serde_json::to_string(&Value::Object(roles.clone()))?).await?;
                let mut flairs = load_map(&storage, "flairs").await?;
                flairs.remove(&target);
                storage.put("flairs", serde_json::to_string(&Value::Object(flairs.clone()))?).await?;
                let mut muted = muted_map.clone();
                muted.remove(&target);
                storage.put("muted", serde_json::to_string(&Value::Object(muted))?).await?;
                send(&tws, &json!({ "t": "error", "code": "kicked", "msg": "You were removed from the party" }));
                tmember.gone = true;
                let _ = tws.serialize_attachment(&tmember);
                let _ = tws.close(Some(1000), Some("kicked"));
                let update: Value = serde_json::from_str(&self.members_update(&meta, &member_list(&all))).unwrap_or(Value::Null);
                self.broadcast(&update, None);
                self.broadcast(&json!({ "t": "roles", "roles": Value::Object(roles) }), None);
                self.broadcast(&json!({ "t": "flairs", "flairs": Value::Object(flairs) }), None);
                self.report("leave", all.len()).await;
            }
            "chatclear" => {
                if !is_host && !is_mod {
                    return error(&ws, "denied", "only the host or a mod can do that");
                }
                storage.put("chat", "[]").await?;
                storage.put("pinned", "null").await?;
                self.broadcast(&json!({ "t": "chatclear" }), None);
            }
            "pin" => {
                if !is_host && !is_mod {
                    return error(&ws, "denied", "only the host or a mod can do that");
                }
                match m.get("id").and_then(Value::as_str) {
                    None => {
                        storage.put("pinned", "null").await?;
                        self.broadcast(&json!({ "t": "pin", "msg": Value::Null }), None);
                    }
                    Some(id) => {
                        let history: Vec<Value> = storage
                            .get::<String>("chat")
                            .await?
                            .and_then(|s| serde_json::from_str(&s).ok())
                            .unwrap_or_default();
                        let Some(line) = history.iter().find(|c| c.get("id").and_then(Value::as_str) == Some(id)).cloned() else {
                            return error(&ws, "bad", "no such message");
                        };
                        storage.put("pinned", serde_json::to_string(&line)?).await?;
                        self.broadcast(&json!({ "t": "pin", "msg": line }), None);
                    }
                }
            }
            "bye" => {
                self.leave(&ws, true).await?;
                let _ = ws.close(Some(1000), Some("bye"));
            }
            _ => return error(&ws, "bad", "unknown message type"),
        }
        Ok(())
    }

    async fn websocket_close(&self, ws: WebSocket, _code: usize, _reason: String, _clean: bool) -> Result<()> {
        self.leave(&ws, false).await?;
        // Complete the close handshake; harmless if the runtime already did.
        let _ = ws.close(Some(1000), Some("bye"));
        Ok(())
    }

    async fn websocket_error(&self, ws: WebSocket, _error: Error) -> Result<()> {
        self.leave(&ws, false).await
    }

    async fn alarm(&self) -> Result<Response> {
        let storage = self.state.storage();
        // Pending joins older than a minute expire: tell the waiter and
        // refresh the host's list.
        let expired: Vec<(WebSocket, Member)> = self
            .pending_now()
            .into_iter()
            .filter(|(_, m)| now() - m.pending_since >= 60_000.0)
            .collect();
        if !expired.is_empty() {
            for (ws, mut m) in expired {
                m.gone = true;
                let _ = ws.serialize_attachment(&m);
                send(&ws, &json!({ "t": "error", "code": "rejected", "msg": "The host didn't let you in" }));
                let _ = ws.close(Some(1000), Some("rejected"));
            }
            self.broadcast(&self.pending_frame(), None);
        }
        // Migration grace expired with the host still away: crown the
        // earliest-joined member who is actually here.
        if let Some(mut meta) = storage.get::<Meta>("meta").await? {
            if let Some(since) = meta.host_away_since {
                if now() - since >= HOST_GRACE_MS as f64 {
                    let members = self.members(None);
                    if members.is_empty() {
                        meta.host_away_since = None;
                        storage.put("meta", &meta).await?;
                    } else {
                        meta.host = members[0].1.id.clone();
                        meta.epoch += 1;
                        meta.host_away_since = None;
                        storage.put("meta", &meta).await?;
                        let mut roles = load_map(&storage, "roles").await?;
                        let stripped = roles.remove(&meta.host).is_some();
                        if stripped {
                            storage.put("roles", serde_json::to_string(&Value::Object(roles.clone()))?).await?;
                        }
                        let update = self.members_update(&meta, &member_list(&members));
                        self.broadcast(&serde_json::from_str::<Value>(&update).unwrap_or(Value::Null), None);
                        if stripped {
                            self.broadcast(&json!({ "t": "roles", "roles": Value::Object(roles) }), None);
                        }
                        if !self.pending_now().is_empty() {
                            self.broadcast(&self.pending_frame(), None);
                        }
                    }
                }
            }
        }
        let n_members = self.members(None).len();
        let pendings = self.pending_now();
        if n_members > 0 || !pendings.is_empty() {
            if n_members > 0 {
                self.report("beat", n_members).await;
            }
            // Wake at the nearest deadline: a pending expiry, the host
            // grace, or the next heartbeat.
            let mut delay = BEAT_MS;
            if let Some((_, oldest)) = pendings.first() {
                delay = delay.min(((oldest.pending_since + 60_000.0 - now()) as i64).max(1_000));
            }
            if let Some(meta) = storage.get::<Meta>("meta").await? {
                if let Some(since) = meta.host_away_since {
                    delay = delay.min(((since + HOST_GRACE_MS as f64 - now()) as i64).max(1_000));
                }
            }
            storage.set_alarm(delay).await?;
        } else {
            // Nobody here: forget the room once its empty grace has run.
            match storage.get::<Meta>("meta").await?.and_then(|m| m.empty_since) {
                Some(t) if now() - t < GRACE_MS as f64 => {
                    storage.set_alarm(((t + GRACE_MS as f64 - now()) as i64).max(1_000)).await?;
                }
                _ => {
                    storage.delete_all().await?;
                }
            }
        }
        Response::ok("ok")
    }
}
impl Room {
    /// Refuse a connection: accept it just long enough to say why, then close.
    /// Hibernation-accepted with no attachment, so it never counts as a member
    /// and the runtime cleans up quietly if the client drops mid-close.
    fn reject(&self, pair: WebSocketPair, code: &str, msg: &str) -> Result<Response> {
        let close_code = match code {
            "not_found" => 4004,
            "taken" => 4009,
            "full" => 4029,
            "locked" => 4003,
            _ => 4000,
        };
        self.state.accept_web_socket(&pair.server);
        send(&pair.server, &json!({ "t": "error", "code": code, "msg": msg }));
        pair.server.close(Some(close_code), Some(code))?;
        Response::from_websocket(pair.client)
    }

    /// Live members in join order, optionally leaving one socket out.
    fn members(&self, skip: Option<&WebSocket>) -> Vec<(WebSocket, Member)> {
        let mut out: Vec<_> = self
            .state
            .get_websockets()
            .into_iter()
            .filter(|w| Some(w) != skip)
            .filter_map(|w| {
                let m = w.deserialize_attachment::<Member>().ok().flatten()?;
                (!m.gone && !m.pending).then_some((w, m))
            })
            .collect();
        out.sort_by_key(|(_, m)| m.joined);
        out
    }

    /// Tells Stats how many people this room has now, and logs the event for
    /// Workers Logs. Metrics are best effort: a failure never breaks the room.
    async fn report(&self, ev: &str, members: usize) {
        let Some(code) = self.state.id().name() else { return };
        console_log!("{}", json!({ "jam": ev, "room": code, "members": members }));
        let body = json!({ "code": code, "ev": ev, "members": members }).to_string();
        let mut init = RequestInit::new();
        init.with_method(Method::Post).with_body(Some(body.into()));
        let sent = async {
            let req = Request::new_with_init("https://stats/report", &init)?;
            stats_stub(&self.env)?.fetch_with_request(req).await
        };
        if let Err(e) = sent.await {
            console_error!("stats report failed: {e}");
        }
    }

    /// Sockets waiting for the host's admit, oldest first.
    fn pending_now(&self) -> Vec<(WebSocket, Member)> {
        let mut out: Vec<(WebSocket, Member)> = self
            .state
            .get_websockets()
            .into_iter()
            .filter_map(|w| {
                let m = w.deserialize_attachment::<Member>().ok().flatten()?;
                (m.pending && !m.gone).then_some((w, m))
            })
            .collect();
        out.sort_by_key(|(_, m)| m.pending_since as i64);
        out
    }

    fn pending_frame(&self) -> Value {
        let pending: Vec<Value> = self.pending_now().iter().map(|(_, m)| json!({ "id": m.id, "name": m.name })).collect();
        json!({ "t": "pending", "pending": pending })
    }

    fn members_update(&self, meta: &Meta, list: &[Value]) -> String {
        json!({
            "t": "members", "host": meta.host, "members": list,
            "epoch": meta.epoch, "host_away": meta.host_away_since.is_some(),
        })
        .to_string()
    }

    fn broadcast(&self, msg: &Value, skip: Option<&WebSocket>) {
        // Serialized once for the whole room, not once per socket: a state goes
        // to up to 16 people.
        let text = msg.to_string();
        for (ws, _) in self.members(skip) {
            send_text(&ws, &text);
        }
    }

    /// Runs once per socket, whether it said bye, closed, or errored. A bye
    /// is deliberate: a dropped host keeps the crown for the migration grace
    /// (the alarm promotes), and any drop leaves a resume tombstone behind.
    async fn leave(&self, ws: &WebSocket, intentional: bool) -> Result<()> {
        let Some(mut me) = ws.deserialize_attachment::<Member>()? else { return Ok(()) };
        if me.gone {
            return Ok(());
        }
        me.gone = true;
        let _ = ws.serialize_attachment(&me);

        let storage = self.state.storage();
        let Some(mut meta) = storage.get::<Meta>("meta").await? else { return Ok(()) };
        if let Some(tick) = &me.tick {
            // The playhead lives on the socket, so save it for whoever joins next.
            storage.put("tick", tick.to_string()).await?;
        }
        let rest = self.members(Some(ws));
        // Their special role and flair leave with them (saved to the tombstone).
        let mut roles = load_map(&storage, "roles").await?;
        let mut flairs = load_map(&storage, "flairs").await?;
        let role_taken = roles.remove(&me.id);
        let flair_taken = flairs.remove(&me.id);
        if role_taken.is_some() {
            storage.put("roles", serde_json::to_string(&Value::Object(roles.clone()))?).await?;
        }
        if flair_taken.is_some() {
            storage.put("flairs", serde_json::to_string(&Value::Object(flairs.clone()))?).await?;
        }
        let mut muted = load_map(&storage, "muted").await?;
        if muted.remove(&me.id).is_some() {
            storage.put("muted", serde_json::to_string(&Value::Object(muted))?).await?;
        }
        if !intentional && !me.pending && is_token(&me.token) {
            let mut tombs = load_map(&storage, "tombs").await?;
            tombs.insert(
                me.token.clone(),
                json!({
                    "id": me.id, "name": me.name, "joined": me.joined,
                    "role": role_taken, "flair": flair_taken, "expires": now() + TOMB_MS,
                }),
            );
            storage.put("tombs", serde_json::to_string(&Value::Object(tombs))?).await?;
        }
        self.report("leave", rest.len()).await;
        if rest.is_empty() {
            meta.empty_since = Some(now());
            if meta.host == me.id {
                meta.host_away_since = Some(now());
            }
            storage.put("meta", &meta).await?;
            storage.set_alarm(GRACE_MS).await?;
            return Ok(());
        }
        let mut stripped = false;
        if meta.host == me.id {
            if intentional {
                meta.host = rest[0].1.id.clone();
                meta.epoch += 1;
                meta.host_away_since = None;
                stripped = roles.remove(&meta.host).is_some();
                if stripped {
                    storage.put("roles", serde_json::to_string(&Value::Object(roles.clone()))?).await?;
                }
            } else {
                meta.host_away_since = Some(now());
                storage.set_alarm(HOST_GRACE_MS).await?;
            }
            storage.put("meta", &meta).await?;
        }
        let update = self.members_update(&meta, &member_list(&rest));
        for (other, _) in &rest {
            send_text(other, &update);
        }
        if role_taken.is_some() || stripped {
            let frame = json!({ "t": "roles", "roles": roles }).to_string();
            for (other, _) in &rest {
                send_text(other, &frame);
            }
        }
        if flair_taken.is_some() {
            let frame = json!({ "t": "flairs", "flairs": Value::Object(flairs) }).to_string();
            for (other, _) in &rest {
                send_text(other, &frame);
            }
        }
        if me.pending {
            let frame = self.pending_frame().to_string();
            for (other, _) in &rest {
                send_text(other, &frame);
            }
        }
        Ok(())
    }
}

/// A stored JSON object map (roles, flairs, tombs, …), empty when absent.
async fn load_map(storage: &Storage, key: &str) -> Result<Map<String, Value>> {
    Ok(storage
        .get::<String>(key)
        .await?
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default())
}

fn now() -> f64 {
    Date::now().as_millis() as f64
}

fn send(ws: &WebSocket, msg: &Value) {
    send_text(ws, &msg.to_string());
}

fn send_text(ws: &WebSocket, text: &str) {
    // A socket that's mid-close can refuse sends; that's fine.
    let _ = ws.send_with_str(text);
}

fn error(ws: &WebSocket, code: &str, msg: &str) -> Result<()> {
    send(ws, &json!({ "t": "error", "code": code, "msg": msg }));
    Ok(())
}

fn member_list(members: &[(WebSocket, Member)]) -> Vec<Value> {
    members.iter().map(|(_, m)| json!({ "id": m.id, "name": m.name })).collect()
}

fn random_id() -> String {
    (0..8)
        .map(|_| ALPHABET[(js_sys::Math::random() * ALPHABET.len() as f64) as usize] as char)
        .collect()
}

/// A special role the host can give a member: `dj` or `vip`.
/// Whether a joiner waits for the host's admit: a new guest (not the
/// creator, not a resume-token returnee) into a non-empty approval party.
fn needs_approval(party: &Value, create: Option<&str>, has_tomb: bool, members_empty: bool) -> bool {
    create == Some("0")
        && !has_tomb
        && !members_empty
        && party.get("approval").and_then(Value::as_bool).unwrap_or(false)
}

fn valid_role(role: &str) -> bool {
    matches!(role, "queen" | "dj" | "mod" | "vip")
}

/// The one flair a member can give themselves (`partner` is never host-given).
fn valid_flair(flair: &str) -> bool {
    flair == "partner"
}

fn token_id() -> String {
    (0..24)
        .map(|_| ALPHABET[(js_sys::Math::random() * ALPHABET.len() as f64) as usize % ALPHABET.len()] as char)
        .collect()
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

/// A party-settings object as it may be stored (mirrors the standalone relay).
fn clean_party(raw: &Value) -> Value {
    let name = raw.get("name").and_then(Value::as_str).map(|s| clean_line(s, 32)).unwrap_or_default();
    let topic = raw.get("topic").and_then(Value::as_str).map(|s| clean_line(s, 80)).unwrap_or_default();
    let vibe = raw.get("vibe").and_then(Value::as_str).filter(|v| valid_vibe(v)).unwrap_or_default();
    let locked = raw.get("locked").and_then(Value::as_bool).unwrap_or(false);
    let max_members = raw.get("max_members").and_then(Value::as_u64).unwrap_or(16).clamp(2, 16);
    let slow = raw.get("slowmode").and_then(Value::as_u64).unwrap_or(0);
    let slowmode = if [0, 5, 10, 30].contains(&slow) { slow } else { 0 };
    let approval = raw.get("approval").and_then(Value::as_bool).unwrap_or(false);
    json!({ "name": name, "topic": topic, "vibe": vibe, "locked": locked, "max_members": max_members, "slowmode": slowmode, "approval": approval })
}

/// A chat line as it may be shown: control characters out, trimmed, at most
/// `MAX_CHAT_CHARS` chars. `None` when nothing is left. Clients do the same.
fn clean_chat(raw: &str) -> Option<String> {
    let plain: String = raw.chars().filter(|c| !c.is_control()).collect();
    let plain = plain.trim();
    (!plain.is_empty()).then(|| plain.chars().take(MAX_CHAT_CHARS).collect())
}

/// The sender's message id if it's a plain one, so its echo is recognized (and a
/// rejoin's history deduped); a fresh one from the room's alphabet otherwise.
fn chat_id(v: Option<&Value>) -> String {
    v.and_then(Value::as_str)
        .filter(|s| plain_id(s))
        .map(String::from)
        .unwrap_or_else(random_id)
}

/// Non-empty, at most 64 chars of letters, digits, `-` or `_`.
fn plain_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Trimmed, control characters stripped, at most 32 chars, "Guest" if empty.
fn clean_name(raw: &str) -> String {
    let name: String = raw.chars().filter(|c| !c.is_control()).collect();
    let name: String = name.trim().chars().take(32).collect();
    match name.trim_end() {
        "" => "Guest".into(),
        n => n.into(),
    }
}

fn is_num(v: Option<&Value>) -> bool {
    v.is_some_and(Value::is_number)
}

fn valid_tick(m: &Map<String, Value>) -> bool {
    m.get("vid").and_then(Value::as_str).is_some_and(|v| v.is_empty() || is_video_id(v))
        // Within what a WebSocket attachment can hold (JS safe integers).
        && m.get("pos").and_then(Value::as_f64).is_some_and(|p| p.abs() <= 9_007_199_254_740_991.0)
        && m.get("playing").is_some_and(Value::is_boolean)
}

/// Every song in the queue is checked (see `clean_track`).
fn valid_state(m: &mut Map<String, Value>) -> bool {
    valid_tick(m)
        && m.get_mut("queue").and_then(Value::as_array_mut).is_some_and(|q| q.iter_mut().all(clean_track))
        && is_num(m.get("index"))
        && m.get("by").is_some_and(Value::is_object)
}

/// A queue slice as members may pass it on (mirrors the standalone relay).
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
fn valid_cmd(cmd: &mut Value) -> Option<&str> {
    let ok = match cmd.get("k")?.as_str()? {
        "add" | "next" => cmd.get_mut("track").is_some_and(clean_track),
        "seek" => is_num(cmd.get("pos")),
        "jump" => is_num(cmd.get("index")),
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
    if ok { cmd.get("k")?.as_str() } else { None }
}

/// A song as members may pass it on: its ID (and the one it stands for, if any) a YouTube
/// video ID, since clients put it in file names. Pictures from anywhere but YouTube's own
/// image hosts over https are taken out, as clients fetch them.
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

fn stats_stub(env: &Env) -> Result<Stub> {
    env.durable_object("STATS")?.id_from_name("global")?.get_stub()
}

/// A room that hasn't reported in this long is presumed gone (rooms with
/// people in them report every BEAT_MS).
const STALE_MS: i64 = 25 * 60 * 1000;
/// How often Stats looks for stale rooms. A room can therefore linger in the
/// live counts for up to STALE_MS + SWEEP_MS (30 minutes) after it vanished.
const SWEEP_MS: i64 = 5 * 60 * 1000;
/// How long a `/stats` answer is reused, so polling dashboards cost nothing.
const STATS_CACHE_MS: i64 = 20 * 1000;

/// The live-room figures, kept as running values so no request has to scan
/// the `live` table. `largest` is `None` when it must be re-read from the table
/// (the biggest room just shrank or left).
#[derive(Clone, Copy, Debug, PartialEq)]
struct Live {
    rooms: i64,
    listeners: i64,
    largest: Option<i64>,
}

impl Live {
    /// One room's row went from `prev` members (None: no row) to `new`.
    fn change(&mut self, prev: Option<i64>, new: Option<i64>) {
        self.rooms += new.is_some() as i64 - prev.is_some() as i64;
        self.listeners += new.unwrap_or(0) - prev.unwrap_or(0);
        if let Some(l) = self.largest {
            let shrank = prev == Some(l) && new.unwrap_or(0) < l;
            self.largest = if shrank { None } else { Some(l.max(new.unwrap_or(0))) };
        }
    }

    /// `rooms` stale rows holding `listeners` people in all were deleted.
    fn swept(&mut self, rooms: i64, listeners: i64) {
        if rooms > 0 {
            self.rooms -= rooms;
            self.listeners -= listeners;
            self.largest = None;
        }
    }
}

/// One object for the whole service: rooms report joins and leaves here, and
/// `GET /stats` reads it. Holds counts only, never room codes or names.
#[durable_object]
pub struct Stats {
    sql: SqlStorage,
    /// Rebuilt from the table with one scan when the object wakes up.
    live: RefCell<Option<Live>>,
    last_sweep: Cell<i64>,
    /// The last `/stats` answer and when it was made.
    cache: RefCell<Option<(i64, Value)>>,
}

#[derive(Deserialize)]
struct Report {
    code: String,
    ev: String,
    members: u32,
}

#[derive(Deserialize)]
struct Num {
    v: Option<f64>,
}

#[derive(Deserialize)]
struct Counts {
    rooms: f64,
    listeners: f64,
    largest: f64,
}

#[derive(Deserialize)]
struct Prev {
    started: f64,
    members: f64,
}

#[derive(Deserialize)]
struct Day {
    day: String,
    rooms: f64,
    joins: f64,
    peak_listeners: f64,
}

impl DurableObject for Stats {
    fn new(state: State, _env: Env) -> Self {
        let sql = state.storage().sql();
        for q in [
            "CREATE TABLE IF NOT EXISTS live (code TEXT PRIMARY KEY, members INTEGER NOT NULL, started INTEGER NOT NULL, seen INTEGER NOT NULL)",
            // Lets the stale sweep read only the stale rows. Safe to run on the existing table.
            "CREATE INDEX IF NOT EXISTS live_seen ON live (seen)",
            "CREATE TABLE IF NOT EXISTS counters (k TEXT PRIMARY KEY, v INTEGER NOT NULL)",
            "CREATE TABLE IF NOT EXISTS daily (day TEXT PRIMARY KEY, rooms INTEGER NOT NULL DEFAULT 0, joins INTEGER NOT NULL DEFAULT 0, peak_listeners INTEGER NOT NULL DEFAULT 0)",
        ] {
            if let Err(e) = sql.exec(q, None) {
                console_error!("stats schema: {e}");
            }
        }
        Self { sql, live: RefCell::new(None), last_sweep: Cell::new(0), cache: RefCell::new(None) }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let now = now() as i64;
        self.sweep(now)?;
        match req.path().as_str() {
            "/report" => {
                let r: Report = req.json().await?;
                self.record(&r, now)?;
                Response::ok("ok")
            }
            "/stats" => {
                let cached = self.cache.borrow().as_ref().filter(|(at, _)| now - at < STATS_CACHE_MS).map(|(_, v)| v.clone());
                let body = match cached {
                    Some(v) => v,
                    None => {
                        let v = self.snapshot(now)?;
                        *self.cache.borrow_mut() = Some((now, v.clone()));
                        v
                    }
                };
                let mut res = Response::from_json(&body)?;
                res.headers_mut().set("Cache-Control", "no-store")?;
                res.headers_mut().set("Access-Control-Allow-Origin", "*")?;
                Ok(res)
            }
            _ => Response::error("not found", 404),
        }
    }
}

impl Stats {
    fn record(&self, r: &Report, now: i64) -> Result<()> {
        let day = day_of(now);
        let code = r.code.as_str();
        let mut live = self.load()?;
        let prev: Option<Prev> = self.sql.exec("SELECT started, members FROM live WHERE code = ?", vec![code.into()])?.to_array()?.into_iter().next();
        let prev_members = prev.as_ref().map(|p| p.members as i64);
        let new_members = (r.members > 0).then_some(r.members as i64);
        live.change(prev_members, new_members);
        if r.members == 0 {
            // A stretch with people in it just ended.
            if let Some(prev) = prev {
                self.sql.exec("DELETE FROM live WHERE code = ?", vec![code.into()])?;
                self.bump("sessions", 1)?;
                self.bump("session_ms", now - prev.started as i64)?;
            }
        } else {
            self.sql.exec(
                "INSERT INTO live (code, members, started, seen) VALUES (?, ?, ?, ?)
                 ON CONFLICT(code) DO UPDATE SET members = excluded.members, seen = excluded.seen",
                vec![code.into(), (r.members as i64).into(), now.into(), now.into()],
            )?;
        }
        self.sql.exec("INSERT OR IGNORE INTO daily (day) VALUES (?)", vec![day.as_str().into()])?;
        self.sql.exec("INSERT OR IGNORE INTO counters (k, v) VALUES ('since', ?)", vec![now.into()])?;
        match r.ev.as_str() {
            "create" => {
                self.bump("rooms_created", 1)?;
                self.bump("joins", 1)?;
                self.sql.exec("UPDATE daily SET rooms = rooms + 1, joins = joins + 1 WHERE day = ?", vec![day.as_str().into()])?;
            }
            "join" => {
                self.bump("joins", 1)?;
                self.bump("guest_joins", 1)?;
                self.sql.exec("UPDATE daily SET joins = joins + 1 WHERE day = ?", vec![day.as_str().into()])?;
            }
            "end" => self.bump("rooms_ended", 1)?,
            _ => {}
        }
        self.store(live);
        self.peak("peak_rooms", live.rooms)?;
        self.peak("peak_listeners", live.listeners)?;
        self.sql.exec(
            "UPDATE daily SET peak_listeners = max(peak_listeners, ?) WHERE day = ?",
            vec![live.listeners.into(), day.as_str().into()],
        )?;
        Ok(())
    }

    /// The running live figures, counted from the table if this object just woke up.
    fn load(&self) -> Result<Live> {
        if let Some(l) = *self.live.borrow() {
            return Ok(l);
        }
        let c: Counts = self
            .sql
            .exec("SELECT count(*) AS rooms, coalesce(sum(members), 0) AS listeners, coalesce(max(members), 0) AS largest FROM live", None)?
            .to_array()?
            .into_iter()
            .next()
            .ok_or_else(|| Error::RustError("live count".into()))?;
        let l = Live { rooms: c.rooms as i64, listeners: c.listeners as i64, largest: Some(c.largest as i64) };
        self.store(l);
        Ok(l)
    }

    fn store(&self, l: Live) {
        *self.live.borrow_mut() = Some(l);
    }

    /// Drops rooms that stopped reporting, at most once per SWEEP_MS. Reads only the
    /// stale rows (through the `seen` index) and takes exactly those out of the totals.
    fn sweep(&self, now: i64) -> Result<()> {
        if self.last_sweep.get() != 0 && now - self.last_sweep.get() < SWEEP_MS {
            return Ok(());
        }
        let mut live = self.load()?;
        let cutoff = now - STALE_MS;
        let c: Counts = self
            .sql
            .exec("SELECT count(*) AS rooms, coalesce(sum(members), 0) AS listeners, 0 AS largest FROM live WHERE seen < ?", vec![cutoff.into()])?
            .to_array()?
            .into_iter()
            .next()
            .ok_or_else(|| Error::RustError("stale count".into()))?;
        if c.rooms > 0.0 {
            self.sql.exec("DELETE FROM live WHERE seen < ?", vec![cutoff.into()])?;
            live.swept(c.rooms as i64, c.listeners as i64);
            self.store(live);
            *self.cache.borrow_mut() = None;
        }
        self.last_sweep.set(now);
        Ok(())
    }

    fn snapshot(&self, now: i64) -> Result<Value> {
        let c = |k: &str| self.num("SELECT v FROM counters WHERE k = ?", vec![k.into()]).map(|v| v.unwrap_or(0.0) as i64);
        let mut live = self.load()?;
        let (rooms, listeners) = (live.rooms, live.listeners);
        // Only re-read when the biggest room shrank or left since the last look.
        let largest = match live.largest {
            Some(l) => l,
            None => {
                let l = self.num("SELECT max(members) AS v FROM live", None)?.unwrap_or(0.0) as i64;
                live.largest = Some(l);
                self.store(live);
                l
            }
        };
        let (sessions, session_ms) = (c("sessions")?, c("session_ms")?);
        let avg_min = if sessions > 0 { (session_ms as f64 / sessions as f64 / 60_000.0 * 10.0).round() / 10.0 } else { 0.0 };
        let daily: Vec<Day> = self
            .sql
            .exec("SELECT day, rooms, joins, peak_listeners FROM daily ORDER BY day DESC LIMIT 30", None)?
            .to_array()?;
        let since = c("since")?;
        Ok(json!({
            "live": { "rooms": rooms, "listeners": listeners, "largest_room": largest },
            "totals": {
                "rooms_created": c("rooms_created")?,
                "joins": c("joins")?,
                "guest_joins": c("guest_joins")?,
                "rooms_ended": c("rooms_ended")?,
                "sessions": sessions,
                "avg_session_min": avg_min,
            },
            "peaks": { "rooms": c("peak_rooms")?, "listeners": c("peak_listeners")? },
            "daily": daily.iter().map(|d| json!({
                "day": d.day, "rooms": d.rooms as i64, "joins": d.joins as i64, "peak_listeners": d.peak_listeners as i64,
            })).collect::<Vec<_>>(),
            "since": (since > 0).then_some(since),
            "now": now,
        }))
    }

    fn num(&self, q: &str, binds: impl Into<Option<Vec<SqlStorageValue>>>) -> Result<Option<f64>> {
        Ok(self.sql.exec(q, binds)?.to_array::<Num>()?.into_iter().next().and_then(|n| n.v))
    }

    fn bump(&self, k: &str, by: i64) -> Result<()> {
        self.sql.exec(
            "INSERT INTO counters (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
            vec![k.into(), by.into()],
        )?;
        Ok(())
    }

    fn peak(&self, k: &str, val: i64) -> Result<()> {
        self.sql.exec(
            "INSERT INTO counters (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = max(v, excluded.v)",
            vec![k.into(), val.into()],
        )?;
        Ok(())
    }
}

/// "YYYY-MM-DD" in UTC.
fn day_of(ms: i64) -> String {
    let iso: String = js_sys::Date::new(&(ms as f64).into()).to_iso_string().into();
    iso[..10].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty() -> Live {
        Live { rooms: 0, listeners: 0, largest: Some(0) }
    }

    #[test]
    fn join_update_and_leave() {
        let mut l = empty();
        l.change(None, Some(1)); // create
        assert_eq!(l, Live { rooms: 1, listeners: 1, largest: Some(1) });
        l.change(Some(1), Some(2)); // join
        assert_eq!(l, Live { rooms: 1, listeners: 2, largest: Some(2) });
        l.change(Some(2), Some(2)); // beat, same count
        assert_eq!(l, Live { rooms: 1, listeners: 2, largest: Some(2) });
        l.change(Some(2), None); // 2 -> 0
        assert_eq!(l.rooms, 0);
        assert_eq!(l.listeners, 0);
        assert_eq!(l.largest, None);
    }

    #[test]
    fn report_for_unknown_room_with_zero_members_changes_nothing() {
        let mut l = Live { rooms: 2, listeners: 5, largest: Some(3) };
        l.change(None, None);
        assert_eq!(l, Live { rooms: 2, listeners: 5, largest: Some(3) });
    }

    #[test]
    fn largest_only_goes_dirty_when_the_biggest_shrinks() {
        let mut l = Live { rooms: 2, listeners: 7, largest: Some(4) };
        l.change(Some(3), Some(2)); // not the biggest
        assert_eq!(l.largest, Some(4));
        l.change(Some(3), Some(5)); // grows past it (the 3 was the other room's)
        assert_eq!(l.largest, Some(5));
        l.change(Some(5), Some(5));
        assert_eq!(l.largest, Some(5));
        l.change(Some(5), Some(4));
        assert_eq!(l.largest, None);
        l.change(Some(4), Some(9)); // unknown stays unknown
        assert_eq!(l.largest, None);
    }

    #[test]
    fn sweep_removes_exactly_the_stale_rows() {
        let mut l = Live { rooms: 3, listeners: 9, largest: Some(5) };
        l.swept(0, 0); // nothing stale: nothing changes, largest stays known
        assert_eq!(l, Live { rooms: 3, listeners: 9, largest: Some(5) });
        l.swept(2, 7);
        assert_eq!(l, Live { rooms: 1, listeners: 2, largest: None });
    }

    #[test]
    fn chat_is_cleaned_cut_and_id_checked() {
        assert_eq!(clean_chat("  hi\u{7} there  ").as_deref(), Some("hi there"));
        assert_eq!(clean_chat(" \u{1}\t "), None);
        assert_eq!(clean_chat(""), None);
        assert_eq!(clean_chat(&"x".repeat(MAX_CHAT_CHARS + 10)).map(|s| s.chars().count()), Some(MAX_CHAT_CHARS));
        // A plain client id is kept (a uuid, say); anything else gets a fresh one
        // (random_id needs the wasm runtime, so only the keeping is checked here).
        assert_eq!(chat_id(Some(&json!("abc-123_X"))).as_str(), "abc-123_X");
        assert!(plain_id("abc-123_X"));
        assert!(!plain_id(""));
        assert!(!plain_id("has space"));
        assert!(!plain_id("../x"));
        assert!(!plain_id(&"x".repeat(65)));
        assert!(valid_role("queen") && valid_role("dj") && valid_role("mod") && valid_role("vip"));
        assert!(!valid_role("king") && !valid_role("partner") && !valid_role(""));
        assert!(valid_flair("partner") && !valid_flair("dj"));
        assert!(is_token(&"A".repeat(24)) && !is_token("short"));
        assert!(valid_reaction("🎉") && !valid_reaction("💀"));
        let party = clean_party(&json!({ "name": "  hi\u{7}  ", "vibe": "bogus", "max_members": 99, "slowmode": 7 }));
        assert_eq!(party["name"], "hi");
        assert_eq!(party["vibe"], "");
        assert_eq!(party["max_members"], 16);
        assert_eq!(party["slowmode"], 0);
    }

    #[test]
    fn peaks_follow_the_running_totals() {
        let mut l = empty();
        let mut peak = (0, 0);
        for (prev, new) in [(None, Some(1)), (None, Some(2)), (Some(1), Some(3)), (Some(3), None), (Some(2), None)] {
            l.change(prev, new);
            peak = (peak.0.max(l.rooms), peak.1.max(l.listeners));
        }
        assert_eq!(peak, (2, 5));
        assert_eq!((l.rooms, l.listeners), (0, 0));
    }
}
