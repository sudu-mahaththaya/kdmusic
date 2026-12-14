//! Listen together: the page (start, join, the room), the host sending its playback
//! to the room, and guests following it. The connection itself is `crate::jam`.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use egui::{Align2, RichText, Sense, Ui, pos2, vec2};

use super::pages::{divider, page_title, section_label, setting_row, setting_row_wide, settings_card, toggle};
use super::queue::{Entry, Repeat};
use super::widgets::{icon_at, pill};
use super::{Action, App, Page};
use crate::audio::AudioCmd;
use crate::jam::{CHAT_KEPT, ChatMessage, Cmd, Event, GuestCap, Jam, Member, PartyMeta, PendingMember, QueueEntry, QueueSlice, RoomState, Tick, WelcomeData, ROLE_DJ, ROLE_MOD, ROLE_QUEEN, ROLE_VIP, clean_party};
use crate::model::{Target, Track};
use crate::theme::{self, icon};

/// Guests further than this from the host jump to where the host is.
const MAX_DRIFT: Duration = Duration::from_millis(350);
/// The host re-sends its position this often while playing, so drift gets corrected.
const TICK_EVERY: Duration = Duration::from_secs(15);
/// Songs before / after the current one sent to guests (liked-songs queues are huge).
const BEFORE: usize = 20;
const AFTER: usize = 100;
/// Songs per queue slice a guest fetches beyond the shared window.
const SLICE: usize = 100;

/// How the host keeps the jam's queue in order (#510).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Order {
    /// As songs come in: people's after the current song, ahead of autoplay's.
    #[default]
    Added,
    /// People's songs take turns, and new ones join the turns as they come in.
    ByListener,
}

/// One live reaction burst.
struct Reaction {
    name: String,
    emoji: String,
    at: Instant,
}

/// A guest's song request waiting for the host's approval.
struct Pending {
    from: String,
    name: String,
    track: Track,
    next: bool,
}

/// Whether `role` may steer playback (DJ/Mod always may).
pub fn role_can_control(role: Option<&str>, guests_may: bool) -> bool {
    guests_may || matches!(role, Some(ROLE_DJ) | Some(ROLE_MOD))
}

/// Whether `role` skips the per-guest waiting cap.
pub fn cap_exempt(role: Option<&str>) -> bool {
    matches!(role, Some(ROLE_DJ) | Some(ROLE_MOD) | Some(ROLE_VIP))
}

fn order_str(order: Order) -> &'static str {
    match order {
        Order::Added => "added",
        Order::ByListener => "by_listener",
    }
}

fn order_parse(s: &str) -> Order {
    if s == "by_listener" { Order::ByListener } else { Order::Added }
}

fn repeat_str(repeat: Repeat) -> &'static str {
    match repeat {
        Repeat::Off => "off",
        Repeat::All => "all",
        Repeat::One => "one",
    }
}

fn repeat_parse(s: &str) -> Repeat {
    match s {
        "all" => Repeat::All,
        "one" => Repeat::One,
        _ => Repeat::Off,
    }
}

/// Song-love counts by entry id, from who loved what.
fn love_counts(voters: &HashMap<String, HashSet<String>>) -> HashMap<String, u32> {
    voters.iter().filter(|(_, v)| !v.is_empty()).map(|(k, v)| (k.clone(), v.len() as u32)).collect()
}

#[derive(Default)]
pub struct Session {
    conn: Option<Jam>,
    /// We started the room (until the server says who the host is).
    created: bool,
    welcomed: bool,
    reconnecting: bool,
    you: String,
    host: String,
    control: bool,
    /// Guests may add songs.
    queue: bool,
    /// Songs one guest may have waiting: the host picks it, guests get it with the state.
    guest_waiting: GuestCap,
    members: Vec<Member>,
    /// Special roles the host gave out, by member id (`dj`, `mod`, `vip`, `queen`).
    roles: HashMap<String, String>,
    /// Self-set flairs (`partner`), by member id.
    flairs: HashMap<String, String>,
    /// Party name/topic/vibe/limits, as the relay holds them.
    party: PartyMeta,
    /// Drafts for the party name/topic fields (sent on Apply).
    party_name_draft: String,
    party_topic_draft: String,
    /// member id -> playing|paused|buffering.
    presence: HashMap<String, String>,
    /// The pinned chat line, if any.
    pinned: Option<ChatMessage>,
    /// The relay's host-change counter; stale-epoch states are ignored.
    epoch: u64,
    /// The host's socket is gone and the migration grace is running.
    host_away: bool,
    /// Show my Partner badge (saved; re-sent on every welcome).
    pub partner: bool,
    /// Recent reaction bursts, oldest first (ephemeral).
    reactions: Vec<Reaction>,
    /// member id -> muted-until (relay clock ms).
    muted_until: HashMap<String, i64>,
    /// Song loves by queue-entry id, from the host's state.
    pub loves: HashMap<String, u32>,
    /// Host: who loved which entry (the counts above derive from this).
    love_voters: HashMap<String, HashSet<String>>,
    /// Host: who voted to skip the entry in `skip_entry`.
    skip_voters: HashSet<String>,
    skip_entry: String,
    /// Host: song requests waiting for approval (approval mode).
    pending: Vec<Pending>,
    /// Guest: paused here only; the party plays on without me until I rejoin.
    detached: bool,
    /// Last presence sent to the relay.
    presence_sent: String,
    /// Lobby preset chosen for the next room ("", chill, dj, karaoke, study).
    preset: String,
    /// The last state a guest saw, for adopting its host settings on promotion.
    snap_order: Order,
    snap_next: Option<String>,
    snap_repeat: Repeat,
    /// Member whose kick is awaiting confirm in the People list.
    confirm_kick: Option<String>,
    /// The last thing that changed in the party, in plain words, and when.
    activity: Option<(String, Instant)>,
    /// Join requests waiting for my admit (host only).
    pending_joins: Vec<PendingMember>,
    /// We're waiting for the host to admit us.
    awaiting_approval: bool,
    /// Host-migration cache: slices of the host's full queue by absolute
    /// index, so this guest can host the whole queue if promoted.
    window_from: usize,
    slices: HashMap<usize, Track>,
    slice_entries: HashMap<usize, Option<QueueEntry>>,
    slice_next: usize,
    slice_outstanding: Option<(usize, Instant)>,
    slice_complete: bool,
    last_window: Vec<String>,
    last_window_from: usize,
    /// Host: how the queue is kept in order.
    pub order: Order,
    /// Host: the latest Play next, which By listener leaves next.
    next: Option<String>,
    /// The room chat, oldest first, and the line being typed.
    chat: Vec<ChatMessage>,
    chat_draft: String,
    /// Lines that arrived while the Listen together page wasn't showing.
    chat_unread: u32,
    /// The code typed on the page.
    code_input: String,
    /// The name others see (saved); empty: the account's name.
    pub name: String,
    error: Option<String>,

    // host
    /// Fingerprint of the last state sent, and where playback was then.
    sent_sig: u64,
    sent: Option<(Tick, Instant)>,
    /// Index in our queue of the first song sent (guests' indexes are relative to it).
    sent_from: usize,

    // guest
    /// The host's latest position.
    last: Option<(Tick, Instant)>,
    /// The song we started for the room, and when we asked for it.
    loaded: Option<String>,
    /// The last song reported to YouTube as played, so pauses don't count it twice.
    reported: Option<String>,
    load_started: Option<Instant>,
    /// How long songs take to start here, so they're opened that far ahead.
    load_ms: u64,
    /// Steps of the YTM_JAM_SCRIPT dev hook already run.
    script_done: usize,
}

impl Session {
    pub fn active(&self) -> bool {
        self.conn.is_some()
    }

    pub fn is_host(&self) -> bool {
        self.active() && if self.welcomed { self.you == self.host } else { self.created }
    }

    /// The special role this member was given, if any.
    pub fn role_of(&self, id: &str) -> Option<&str> {
        self.roles.get(id).map(String::as_str)
    }

    /// Host: give a member a special role, or take it away.
    pub fn set_role(&self, member: &str, role: Option<&str>) {
        if let Some(conn) = &self.conn {
            conn.set_role(member, role);
        }
    }

    /// The role I was given, if any.
    pub fn my_role(&self) -> Option<&str> {
        self.role_of(&self.you)
    }

    pub fn is_mod(&self) -> bool {
        self.my_role() == Some(ROLE_MOD)
    }

    pub fn is_host_or_mod(&self) -> bool {
        self.is_host() || self.is_mod()
    }

    /// I may steer playback: host, guests allowed, or DJ/Mod.
    pub fn can_control(&self) -> bool {
        self.is_host() || role_can_control(self.my_role(), self.control)
    }

    /// The self-set flair this member shows, if any.
    pub fn flair_of(&self, id: &str) -> Option<&str> {
        self.flairs.get(id).map(String::as_str)
    }

    /// Show or hide my Partner badge (mine only, by protocol).
    pub fn set_partner(&mut self, on: bool) {
        self.partner = on;
        self.send_flair();
    }

    fn send_flair(&self) {
        if let Some(conn) = &self.conn {
            conn.set_flair(self.partner);
        }
    }

    /// Send the party settings as they stand (host/Mod; relay cleans them).
    pub fn send_party(&self) {
        if let Some(conn) = &self.conn {
            conn.set_party(&clean_party(self.party.clone()));
        }
    }

    /// Note the last change in the party, shown briefly under its name.
    fn note_activity(&mut self, text: String) {
        self.activity = Some((text, Instant::now()));
    }

    /// In a room someone else hosts: playback follows the host.
    pub fn guest(&self) -> bool {
        self.active() && !self.is_host()
    }

    /// A guest the host hasn't let control playback.
    pub fn guest_without_control(&self) -> bool {
        self.guest() && !self.control
    }

    /// The room's code, once it has let you in.
    pub fn code(&self) -> Option<&str> {
        self.conn.as_ref().filter(|_| self.welcomed).map(|c| c.code.as_str())
    }

    pub fn member_count(&self) -> usize {
        self.members.len()
    }

    pub fn chat_unread(&self) -> u32 {
        self.chat_unread
    }

    /// A chat line in, once each (a rejoin's history repeats what we already have),
    /// in the relay's time order, keeping only the newest `CHAT_KEPT`.
    fn push_chat(&mut self, m: ChatMessage) {
        if !m.id.is_empty() && self.chat.iter().any(|c| c.id == m.id) {
            return;
        }
        // Lines can arrive out of order across a rejoin (history after live ones);
        // an unstamped one (an older relay's) stays where it arrived.
        if m.ts > 0 {
            let at = self.chat.partition_point(|c| c.ts <= m.ts);
            self.chat.insert(at, m);
        } else {
            self.chat.push(m);
        }
        let excess = self.chat.len().saturating_sub(CHAT_KEPT);
        if excess > 0 {
            self.chat.drain(..excess);
        }
    }

    /// The typed line, sent. Nothing goes out before the welcome or while reconnecting:
    /// the relay would refuse it, and the line stays typed for when we're back.
    fn send_draft(&mut self) {
        if !self.welcomed || self.reconnecting {
            return;
        }
        let draft = std::mem::take(&mut self.chat_draft);
        if self.conn.as_ref().is_none_or(|c| !c.send_chat(&draft)) {
            self.chat_draft = draft;
        }
    }

    fn leave(&mut self) {
        // is_host() depends on conn still being present.
        let host = self.is_host();
        if let Some(c) = self.conn.take() {
            if host {
                c.end();
            }
            c.leave();
        }
    }
}

fn my_name(app: &App) -> String {
    [Some(app.jam.name.clone()), app.account_name.clone()]
        .into_iter()
        .flatten()
        .map(|n| n.trim().to_owned())
        .find(|n| !n.is_empty())
        .unwrap_or_else(|| crate::tr!("jam-guest").to_owned())
}

/// A new session, keeping what the page holds (the typed code, the name,
/// the Partner toggle and the lobby preset).
fn fresh(app: &mut App, created: bool) {
    let code_input = std::mem::take(&mut app.jam.code_input);
    let name = std::mem::take(&mut app.jam.name);
    let partner = app.jam.partner;
    let preset = std::mem::take(&mut app.jam.preset);
    app.jam = Session { created, code_input, name, partner, preset, queue: true, load_ms: 800, ..Default::default() };
}

/// The lobby preset's house rules, applied when a room starts. The preset is
/// only a starting point: every setting stays changeable in the room.
fn apply_preset(app: &mut App) {
    match app.jam.preset.as_str() {
        "dj" => {
            app.jam.party.vibe = "hype".into();
            app.jam.control = true;
            app.jam.guest_waiting = GuestCap::songs(10);
        }
        "karaoke" => {
            app.jam.party.vibe = "karaoke".into();
            app.jam.order = Order::ByListener;
        }
        "study" => {
            app.jam.party.vibe = "study".into();
            app.jam.guest_waiting = GuestCap::songs(3);
            app.jam.party.slowmode = 10;
        }
        "chill" => {
            app.jam.party.vibe = "chill".into();
        }
        _ => {}
    }
}

fn become_host(app: &mut App) {
    // Adopt the room as it was last sent to us: queue order, Play-next and
    // repeat travel in the state; the cap/control flags already came with it.
    app.jam.order = app.jam.snap_order;
    app.jam.next = app.jam.snap_next.clone();
    app.queue.repeat = app.jam.snap_repeat;
    assemble_slices(app);
    app.jam.sent_sig = 0;
    // Join the song where the old host had reached, then the state we send
    // is from our own player, so everyone lands here.
    if let Some((tick, at)) = app.jam.last.clone() {
        let target = tick.position_at(at);
        app.audio.send(AudioCmd::Seek(target));
    }
    app.queue.drop_explicit();
    app.jam.note_activity(crate::tr!("jam-activity-you-host").to_owned());
    app.toast(crate::tr!("jam-became-host"));
}

pub fn start(app: &mut App) {
    start_with(app, crate::jam::new_code());
}

fn start_with(app: &mut App, code: String) {
    leave(app);
    fresh(app, true);
    apply_preset(app);
    app.jam.conn = Some(Jam::start(&app.backend, code, true, my_name(app)));
    // Guests get the host's exact upload: a song version standing in for a music video
    // goes back to the video, from the same point.
    app.play_listed_upload();
}

pub fn join(app: &mut App, code: &str) {
    let Some(code) = crate::jam::normalize_code(code) else {
        app.jam.error = Some(crate::tr!("jam-code-length").into());
        return;
    };
    if app.jam.conn.as_ref().is_some_and(|c| c.code == code) {
        return;
    }
    leave(app);
    // A guest plays at the host's position: where the track playing here was left is noted now.
    app.note_where_left();
    app.left_from = None;
    fresh(app, false);
    app.jam.conn = Some(Jam::start(&app.backend, code, false, my_name(app)));
    app.play_listed_upload();
}

/// Leave the room (the host ends it for everyone). Playback carries on locally.
pub fn leave(app: &mut App) {
    let active = app.jam.active();
    app.jam.leave();
    fresh(app, false);
    if active {
        for entry in &mut app.queue.entries {
            entry.jam = None;
        }
        forget_queue_actions(app);
    }
    // A guest's queue was the host's: hidden explicit songs leave it.
    app.queue.drop_explicit();
}

/// Dev hooks: YTM_JAM_HOST=<code> starts a room with that code, YTM_JAM_JOIN=<code> joins one.
pub fn dev_hooks(app: &mut App) {
    if let Some(code) = super::dev_var("YTM_JAM_HOST").and_then(crate::jam::normalize_code) {
        app.go(Page::Jam);
        start_with(app, code);
    } else if let Some(code) = super::dev_var("YTM_JAM_JOIN") {
        app.go(Page::Jam);
        join(app, code);
    }
}

/// Dev hook: YTM_JAM_SCRIPT="<secs>:<action>,…" presses buttons at those app times, as
/// whoever this instance is (a guest's go to the host as requests). Actions: skip, prev,
/// toggle, seek=<secs>, add=<videoId> (titled with it), control=on|off, queue=on|off,
/// chat=<text> (no commas), and the host's order=added|listener, shuffle and
/// cap=<songs>|unlimited.
pub fn dev_script(app: &mut App, ctx: &egui::Context, now: f64) {
    let Some(script) = super::dev_var("YTM_JAM_SCRIPT") else { return };
    for (i, step) in script.split(',').enumerate() {
        let Some((t, act)) = step.split_once(':') else { continue };
        let Ok(t) = t.parse::<f64>() else { continue };
        if i < app.jam.script_done {
            continue;
        }
        if now < t {
            // A paused app doesn't redraw on its own.
            ctx.request_repaint_after(Duration::from_secs_f64(t - now));
            break;
        }
        app.jam.script_done = i + 1;
        log::info!("jam: script {act}");
        match act {
            "skip" => app.next(),
            "prev" => app.prev(),
            "toggle" => app.toggle(),
            "control=on" => set_control(app, true, app.jam.queue),
            "control=off" => set_control(app, false, app.jam.queue),
            "queue=on" => set_control(app, app.jam.control, true),
            "queue=off" => set_control(app, app.jam.control, false),
            "order=added" => set_order(app, Order::Added),
            "order=listener" => set_order(app, Order::ByListener),
            "shuffle" => shuffle_once(app),
            "cap=unlimited" => app.jam.guest_waiting = GuestCap::UNLIMITED,
            a if a.starts_with("cap=") => {
                if let Ok(n) = a[4..].parse() {
                    app.jam.guest_waiting = GuestCap::songs(n);
                }
            }
            a if a.starts_with("role=") => {
                let role = &a[5..];
                if let Some(id) = app.jam.members.iter().find(|m| m.id != app.jam.you).map(|m| m.id.clone()) {
                    app.jam.set_role(&id, (role != "none").then_some(role));
                }
            }
            "admit" => {
                if let Some(p) = app.jam.pending_joins.first().map(|p| p.id.clone())
                    && let Some(conn) = &app.jam.conn
                {
                    conn.admit(&p, true);
                }
            }
            "approval=on" => {
                app.jam.party.approval = true;
                app.jam.send_party();
            }
            "approval=off" => {
                app.jam.party.approval = false;
                app.jam.send_party();
            }
            "partner=on" => app.jam.set_partner(true),
            "partner=off" => app.jam.set_partner(false),
            "transfer" => {
                if let Some(id) = app.jam.members.iter().find(|m| m.id != app.jam.you).map(|m| m.id.clone())
                    && let Some(conn) = &app.jam.conn
                {
                    conn.transfer(&id);
                }
            }
            a if a.starts_with("react=") => {
                if let Some(conn) = &app.jam.conn {
                    conn.react(&a[6..]);
                }
            }
            a if a.starts_with("chat=") => {
                app.jam.chat_draft = a[5..].to_owned();
                app.jam.send_draft();
            }
            a if a.starts_with("add=") => {
                let track = crate::model::Track { id: a[4..].to_owned(), title: a[4..].to_owned(), artists: vec![], ..Default::default() };
                app.apply(Action::Enqueue(track));
            }
            a if a.starts_with("seek=") => {
                if let Ok(s) = a[5..].parse() {
                    app.apply(Action::Seek(s));
                }
            }
            _ => {}
        }
    }
}

/// A link (or a code from another launch) asked to join a room: its code is filled in on
/// the page, and joining waits for Join, so a web page can't put anyone in a room.
pub fn open_link(app: &mut App, code: String) {
    app.go(Page::Jam);
    let normalized = crate::jam::normalize_code(&code);
    if normalized.is_some() && app.jam.conn.as_ref().map(|c| Some(&c.code)) == Some(normalized.as_ref()) {
        return;
    }
    app.jam.code_input = normalized.unwrap_or(code);
    app.jam.error = None;
    if app.jam.conn.is_some() {
        app.toast(crate::tr!("jam-leave-before-joining"));
    }
}

/// Every frame: handle what arrived, then (host) send changes or (guest) catch up.
pub fn tick(app: &mut App) {
    // One at a time, straight off the channel: collecting them into a Vec first
    // allocated on every frame of a jam, including the ones with nothing in them.
    // Handling one can end the jam (Closed), which the next look for a connection sees.
    while let Some(e) = app.jam.conn.as_ref().and_then(|c| c.try_recv()) {
        on_event(app, e);
    }
    if !app.jam.welcomed || app.jam.reconnecting {
        return;
    }
    // Presence: tell the room when my playback state changes (changes only).
    let presence = if app.buffering { "buffering" } else if app.playing() { "playing" } else { "paused" };
    if presence != app.jam.presence_sent {
        app.jam.presence_sent = presence.to_owned();
        if let Some(conn) = &app.jam.conn {
            conn.presence(presence);
        }
    }
    if app.jam.is_host() {
        host_send(app);
    } else if !app.jam.detached {
        guest_follow(app);
    }
    if app.jam.guest() {
        maybe_fetch_slice(app);
    }
}

fn on_event(app: &mut App, e: Event) {
    let s = &mut app.jam;
    match e {
        Event::Welcome(welcome) => {
            let WelcomeData { you, host, control, queue, members, roles, flairs, party, presence, pinned, epoch, host_away, chat } = *welcome;
            let rejoin = s.welcomed;
            s.welcomed = true;
            s.reconnecting = false;
            s.error = None;
            s.you = you;
            s.host = host;
            s.control = control;
            s.queue = queue;
            s.members = members;
            s.roles = roles;
            s.flairs = flairs;
            s.party_name_draft = party.name.clone();
            s.party_topic_draft = party.topic.clone();
            s.party = party;
            s.presence = presence;
            s.pinned = pinned;
            s.epoch = epoch;
            s.host_away = host_away;
            s.detached = false;
            s.awaiting_approval = false;
            // The relay's history: what we already have (on a rejoin) is skipped.
            for m in chat {
                s.push_chat(m);
            }
            // Send our state straight away when hosting.
            s.sent_sig = 0;
            // My Partner badge is mine on every (re)join.
            s.send_flair();
            // A fresh host publishes the lobby preset's party settings once.
            if !rejoin && s.created && s.is_host() {
                s.send_party();
            }
            if !rejoin && s.created {
                app.toast(crate::tr!("jam-started"));
            } else if !rejoin {
                app.toast(crate::tr!("jam-joined"));
            }
        }
        Event::Members { host, members, epoch, host_away } => {
            let promoted = s.you != s.host && host == s.you;
            s.host = host;
            s.members = members;
            s.epoch = epoch.max(s.epoch);
            s.host_away = host_away;
            if promoted {
                become_host(app);
            }
        }
        Event::Roles { roles } => {
            let before = s.my_role().map(str::to_owned);
            let after = roles.get(&s.you).cloned();
            s.roles = roles;
            if before != after
                && let Some(role) = after.as_deref()
            {
                s.note_activity(crate::tr!("jam-activity-you-role", role = role_label(Some(role)).as_str()));
            }
        }
        Event::Flairs { flairs } => {
            s.flairs = flairs;
        }
        Event::Party { party } => {
            let renamed = party.name != s.party.name && !party.name.is_empty();
            let new_name = party.name.clone();
            s.party_name_draft = party.name.clone();
            s.party_topic_draft = party.topic.clone();
            s.party = party;
            if renamed {
                s.note_activity(crate::tr!("jam-activity-party-renamed", name = new_name.as_str()));
            }
        }
        Event::Presence { id, state } => {
            s.presence.insert(id, state);
        }
        Event::React { name, emoji, .. } => {
            s.reactions.push(Reaction { name, emoji, at: Instant::now() });
            let excess = s.reactions.len().saturating_sub(24);
            if excess > 0 {
                s.reactions.drain(..excess);
            }
        }
        Event::Muted { id, until } => {
            let mine = id == s.you;
            s.muted_until.insert(id, until);
            if mine {
                app.toast(crate::tr!("jam-you-muted"));
            }
        }
        Event::ChatClear => {
            s.chat.clear();
            s.chat_unread = 0;
            s.pinned = None;
        }
        Event::Pin(msg) => {
            s.pinned = msg;
        }
        Event::PendingApproval => {
            s.awaiting_approval = true;
        }
        Event::Pending(pending) => {
            s.pending_joins = pending;
        }
        Event::Slice { off, slice } => {
            {
                let s = &mut app.jam;
                if s.slice_outstanding.map(|(o, _)| o) == Some(off) {
                    s.slice_outstanding = None;
                }
                let count = slice.queue.len();
                for (i, track) in slice.queue.into_iter().enumerate() {
                    let entry = slice.entries.get(i).cloned().flatten();
                    s.slices.insert(off + i, track);
                    s.slice_entries.insert(off + i, entry);
                }
                s.slice_next = s.slice_next.max(off + count);
                if count == 0 {
                    s.slice_complete = true;
                }
            }
            maybe_fetch_slice(app);
        }
        Event::Control { on, queue } => {
            s.control = on;
            s.queue = queue;
        }
        Event::State(state, at, epoch) => {
            if epoch > 0 && epoch < s.epoch {
                return;
            }
            s.epoch = epoch.max(s.epoch);
            if s.is_host() {
                return;
            }
            // Kept if we become host, so the room stays as it was hosted.
            s.guest_waiting = state.guest_waiting;
            s.snap_order = order_parse(&state.order);
            s.snap_next = state.next_entry.clone();
            s.snap_repeat = repeat_parse(&state.repeat_mode);
            s.loves = state.loves.clone();
            // Slice cache invalidation: if this window disagrees with the
            // last one where they overlap, the host's queue was edited
            // under the cached slices.
            {
                let ids: Vec<String> = state.queue.iter().map(|t| t.id.clone()).collect();
                let from = state.window_from;
                let consistent = s.last_window.iter().enumerate().all(|(i, id)| {
                    let abs = s.last_window_from + i;
                    abs < from || state.queue.get(abs - from).is_none_or(|t| &t.id == id)
                });
                if !consistent {
                    s.slices.clear();
                    s.slice_entries.clear();
                    s.slice_next = 0;
                    s.slice_complete = false;
                    s.slice_outstanding = None;
                }
                s.last_window_from = from;
                s.last_window = ids;
                s.window_from = from;
            }
            apply_state(app, state, at);
            maybe_fetch_slice(app);
        }
        Event::Tick(t, at, epoch) => {
            if epoch > 0 && epoch < s.epoch {
                return;
            }
            s.epoch = epoch.max(s.epoch);
            if s.is_host() {
                return;
            }
            app.jam.last = Some((t, at));
            if !app.jam.detached {
                sync(app);
            }
        }
        Event::Req { from, name, cmd } => {
            log::info!("jam: {name} asks {cmd:?}");
            host_request(app, from, name, cmd);
        }
        Event::Chat(m) => {
            // Counted as new only off this page, and never for our own echo.
            let here = app.page == Page::Jam;
            let own = m.from == s.you;
            s.push_chat(m);
            if !here && !own {
                s.chat_unread = s.chat_unread.saturating_add(1);
            }
        }
        Event::Notice(m) => {
            log::info!("jam: {m}");
            app.toast(m);
        }
        Event::Reconnecting => s.reconnecting = true,
        Event::Closed(msg) => {
            let first = !s.welcomed;
            leave(app);
            if first {
                app.jam.error = Some(msg);
            } else {
                app.toast(msg);
            }
        }
    }
}

// ------------------------------------------------------------------------ host

/// The part of the queue the room sees, the playing song's position, and a signature
/// of what would be sent: it runs every frame, so the state itself is only built
/// (`host_state`) when the signature changed.
fn host_tick(app: &App) -> (std::ops::Range<usize>, Tick, u64) {
    let index = app.queue.index.unwrap_or(0);
    let from = index.saturating_sub(BEFORE);
    let to = (index + AFTER).min(app.queue.entries.len()).max(from);
    let vid = app.current().map(|t| t.id.clone()).unwrap_or_default();
    let (pos, playing) = match app.resume_at {
        Some(at) => (at, false),
        None => (app.audio.status.position(), app.playing()),
    };
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for entry in app.queue.entries.get(from..to).unwrap_or_default() {
        entry.track.id.hash(&mut h);
        entry.jam.hash(&mut h);
    }
    (index - from).hash(&mut h);
    vid.hash(&mut h);
    playing.hash(&mut h);
    app.generation.hash(&mut h);
    app.jam.guest_waiting.hash(&mut h);
    // Migration continuity and loves travel with the state, so they take
    // part in its signature too.
    order_str(app.jam.order).hash(&mut h);
    app.jam.next.hash(&mut h);
    repeat_str(app.queue.repeat).hash(&mut h);
    app.jam.love_voters.len().hash(&mut h);
    app.jam.love_voters.values().map(|v| v.len()).sum::<usize>().hash(&mut h);
    (from..to, Tick { vid, pos: pos.as_millis() as u64, playing }, h.finish() | 1)
}

fn host_state(rows: &[Entry], index: usize, tick: &Tick, guest_waiting: GuestCap) -> RoomState {
    let queue = rows.iter().map(|e| e.track.clone()).collect();
    let by = rows.iter().filter_map(|e| Some((e.track.id.clone(), e.jam.as_ref()?.by.clone()?))).collect();
    let owner = rows.iter().filter_map(|e| Some((e.track.id.clone(), e.jam.as_ref()?.owner.clone()))).collect();
    let entries = if rows.iter().any(|e| e.jam.is_some()) {
        rows.iter().map(|e| e.jam.as_deref().cloned()).collect()
    } else {
        Vec::new()
    };
    // The migration/love fields are filled by `host_send`, which owns the session.
    RoomState { queue, index, by, owner, entries, vid: tick.vid.clone(), pos: tick.pos, playing: tick.playing, guest_waiting, order: String::new(), next_entry: None, repeat_mode: String::new(), loves: HashMap::new(), window_from: 0 }
}

fn host_send(app: &mut App) {
    let (range, tick, sig) = host_tick(app);
    let now = Instant::now();
    if app.jam.conn.is_none() {
        return;
    }
    let state = (sig != app.jam.sent_sig).then(|| {
        let from = range.start;
        let index = app.queue.index.unwrap_or(0) - from;
        let mut state = host_state(app.queue.entries.get(range).unwrap_or_default(), index, &tick, app.jam.guest_waiting);
        state.window_from = from;
        state.order = order_str(app.jam.order).to_owned();
        state.next_entry = app.jam.next.clone();
        state.repeat_mode = repeat_str(app.queue.repeat).to_owned();
        state.loves = love_counts(&app.jam.love_voters);
        state
    });
    let s = &mut app.jam;
    let Some(conn) = &s.conn else { return };
    if let Some(state) = state {
        // `send_state` reports the frame it wrote, so the log's size costs no
        // second serialization of the whole state.
        let bytes = conn.send_state(&state);
        log::info!(
            "jam: sending state ({} songs, {} KB, {} at {} ms, playing {})",
            state.queue.len(),
            bytes / 1024,
            state.vid,
            state.pos,
            state.playing
        );
        s.sent_sig = sig;
        s.sent_from = app.queue.index.unwrap_or(0).saturating_sub(BEFORE);
        s.sent = Some((tick, now));
        return;
    }
    // A song still loading has no real position yet: send once it plays.
    if app.buffering {
        return;
    }
    let Some((sent, at)) = &s.sent else { return };
    // A seek: the position moved away from where it should be.
    let expected = sent.position_at(*at).as_millis() as i64;
    let jumped = (expected - tick.pos as i64).abs() > 1500;
    if jumped || (tick.playing && at.elapsed() >= TICK_EVERY) {
        log::debug!("jam: sending tick at {} ms", tick.pos);
        conn.send_tick(&tick);
        s.sent = Some((tick, now));
    }
}

/// The songs after the current one.
fn upcoming(app: &App) -> &[Entry] {
    let start = app.queue.index.map_or(0, |i| i + 1);
    app.queue.entries.get(start..).unwrap_or_default()
}

/// The cap, when `member` already has that many songs in `upcoming`: they can't add more.
fn cap_reached(upcoming: &[Entry], member: &str, cap: GuestCap) -> Option<u32> {
    cap.limit().filter(|&n| owned_count(upcoming, member) >= n as usize)
}

/// Songs in `entries` that `member` added.
fn owned_count(entries: &[Entry], member: &str) -> usize {
    entries.iter().filter(|e| e.jam.as_ref().is_some_and(|j| j.owner == member)).count()
}

/// Host: put a guest's song in the queue (also used for approved requests).
fn insert_guest_add(app: &mut App, from: String, name: String, track: Track, next: bool) {
    if next {
        app.toast(crate::tr!("jam-guest-queued-next", name = name.as_str(), title = track.title.as_str()));
        let jam = QueueEntry::new(from, Some(name));
        app.jam.next = Some(jam.id.clone());
        if app.queue.play_next(Entry::new(track, Some(jam))) {
            app.play_current();
        } else {
            app.prefetch_next();
        }
        reorder(app);
        return;
    }
    app.toast(crate::tr!("jam-guest-added", name = name.as_str(), title = track.title.as_str()));
    let entry = Entry::new(track, Some(QueueEntry::new(from, Some(name))));
    let Some(i) = app.queue.index else {
        app.queue.enqueue(entry);
        app.play_current();
        return;
    };
    // After the current song and the other songs people added, ahead of autoplay. In
    // By listener at the end, after their other songs, for the turns to place it.
    let mut at = if app.jam.order == Order::ByListener { app.queue.entries.len() } else { i + 1 };
    while app.queue.entries.get(at).is_some_and(|e| e.jam.is_some()) {
        at += 1;
    }
    app.queue.insert_at(at, entry);
    app.prefetch_next();
    reorder(app);
}

fn host_request(app: &mut App, from: String, name: String, cmd: Cmd) {
    if !app.jam.is_host() {
        return;
    }
    let sender_role = app.jam.role_of(&from).map(str::to_owned);
    // Playback steering: the relay gates this too, and the host (the queue's
    // authority) checks again — a role the relay granted is re-verified here.
    if matches!(cmd, Cmd::Toggle | Cmd::Skip | Cmd::Prev | Cmd::Seek { .. } | Cmd::Jump { .. })
        && from != app.jam.you
        && !role_can_control(sender_role.as_deref(), app.jam.control)
    {
        return;
    }
    if let Cmd::Add { track } | Cmd::Next { track } = &cmd {
        if track.id.is_empty() {
            return;
        }
        // The host's setting decides what the jam plays.
        if app.hide_explicit && track.explicit {
            app.toast(crate::tr!("jam-explicit-skipped", name = name.as_str()));
            return;
        }
        // Approval mode: regular guests' requests wait for the host's tap.
        if app.jam.party.approval
            && from != app.jam.you
            && !matches!(sender_role.as_deref(), Some(ROLE_DJ) | Some(ROLE_MOD))
        {
            app.jam.pending.push(Pending { from: from.clone(), name: name.clone(), track: track.clone(), next: matches!(cmd, Cmd::Next { .. }) });
            app.toast(crate::tr!("jam-request-waiting", name = name.as_str(), title = track.title.as_str()));
            return;
        }
        // Their app checks this too; two adds can cross the latest state, though.
        // DJ/Mod/VIP skip the cap.
        if from != app.jam.you
            && !cap_exempt(sender_role.as_deref())
            && let Some(cap) = cap_reached(upcoming(app), &from, app.jam.guest_waiting)
        {
            log::info!("jam: {name} already has {cap} songs waiting");
            return;
        }
    }
    match cmd {
        Cmd::Add { track } => insert_guest_add(app, from, name, track, false),
        Cmd::Next { track } => insert_guest_add(app, from, name, track, true),
        // The server only passes these on while guests may control playback.
        Cmd::Toggle => app.toggle(),
        Cmd::Skip => app.next(),
        Cmd::Prev => app.prev(),
        Cmd::Seek { pos } => app.apply(Action::Seek(pos as f32 / 1000.0)),
        Cmd::Jump { index } => {
            if let Some(i) = jump_target(app.jam.sent_from, index, app.queue.entries.len()) {
                app.queue.index = Some(i);
                app.queue.drop_explicit();
                app.play_current();
            }
        }
        Cmd::Window { from: off } => {
            let to = app.queue.entries.len().min(off + SLICE);
            let rows = app.queue.entries.get(off..to).unwrap_or(&[]);
            let st = host_state(rows, 0, &Tick { vid: String::new(), pos: 0, playing: false }, GuestCap::default());
            let slice = QueueSlice { queue: st.queue, entries: st.entries, by: st.by, owner: st.owner };
            if let Some(conn) = &app.jam.conn {
                conn.send_slice(&from, off, &slice);
            }
        }
        Cmd::Remove { entry } => {
            let Some(pos) = app.queue.entries.iter().position(|e| e.jam_id() == Some(entry.as_str())) else { return };
            if Some(pos) == app.queue.index {
                return;
            }
            let owner = app.queue.entries[pos].jam.as_ref().map(|j| j.owner.clone());
            if from != app.jam.you && sender_role.as_deref() != Some(ROLE_MOD) && owner.as_deref() != Some(from.as_str()) {
                return;
            }
            let title = app.queue.entries[pos].track.title.clone();
            app.queue.remove(pos);
            app.jam.love_voters.remove(&entry);
            if app.jam.next.as_deref() == Some(entry.as_str()) {
                app.jam.next = None;
            }
            app.toast(crate::tr!("jam-removed-song", name = name.as_str(), title = title.as_str()));
            app.prefetch_next();
        }
        Cmd::Move { entry, after } => {
            let Some(pos) = app.queue.entries.iter().position(|e| e.jam_id() == Some(entry.as_str())) else { return };
            let cur = app.queue.index.unwrap_or(0);
            if pos <= cur {
                return;
            }
            let owner = app.queue.entries[pos].jam.as_ref().map(|j| j.owner.clone());
            if from != app.jam.you && sender_role.as_deref() != Some(ROLE_MOD) && owner.as_deref() != Some(from.as_str()) {
                return;
            }
            let moved = app.queue.entries.remove(pos);
            app.queue.sel.clear();
            let at = match &after {
                Some(a) => app.queue.entries.iter().position(|e| e.jam_id() == Some(a.as_str())).map(|p| p + 1).unwrap_or(cur + 1),
                None => cur + 1,
            };
            let at = at.min(app.queue.entries.len());
            app.queue.entries.insert(at, moved);
            app.prefetch_next();
            reorder(app);
        }
        Cmd::Love { entry } => {
            if app.queue.entries.iter().any(|e| e.jam_id() == Some(entry.as_str())) {
                let voters = app.jam.love_voters.entry(entry).or_default();
                if !voters.remove(&from) {
                    voters.insert(from);
                }
            }
        }
        Cmd::VoteSkip => {
            let key = app
                .queue
                .current_entry()
                .and_then(|e| e.jam_id().map(str::to_owned))
                .unwrap_or_else(|| app.current().map(|t| t.id.clone()).unwrap_or_default());
            if app.jam.skip_entry != key {
                app.jam.skip_entry = key;
                app.jam.skip_voters.clear();
            }
            if from == app.jam.you {
                return;
            }
            app.jam.skip_voters.insert(from);
            let nonhost = app.jam.members.iter().filter(|m| m.id != app.jam.you).count();
            if app.jam.skip_voters.len() >= 2 && app.jam.skip_voters.len() * 2 > nonhost {
                app.jam.skip_voters.clear();
                app.next();
            }
        }
    }
}

/// Host: approve the pending request at `idx` (it joins the queue as usual).
fn approve_pending(app: &mut App, idx: usize) {
    if idx < app.jam.pending.len() {
        let p = app.jam.pending.remove(idx);
        insert_guest_add(app, p.from, p.name, p.track, p.next);
    }
}

/// Songs the host adds have their own turn even if a guest queued the same song.
pub fn host_entry(app: &mut App, track: Track, next: bool) -> Entry {
    if !app.jam.is_host() || app.jam.you.is_empty() {
        return track.into();
    }
    let jam = QueueEntry::new(app.jam.you.clone(), None);
    if next {
        app.jam.next = Some(jam.id.clone());
    }
    Entry::new(track, Some(jam))
}

/// Host: the songs people queued, the host too, that haven't played yet, for `requeue`.
pub fn to_come(app: &App) -> Vec<Entry> {
    if app.jam.is_host() { app.queue.jam_to_come() } else { Vec::new() }
}

/// Host: a list played in the queue's place goes on after the songs people had queued,
/// which stay next, as they do for a song clicked (#774).
pub fn requeue(app: &mut App, queued: Vec<Entry>) {
    if queued.is_empty() {
        return;
    }
    app.queue.add_many(queued, true);
    reorder(app);
}

/// Host: keep the queue in `order` from now on. As added keeps the order it has. By
/// listener turns the player's Shuffle off (keeping the order), which would reshuffle
/// the playlist's next pages and, turned off, put back the order from before.
pub fn set_order(app: &mut App, order: Order) {
    app.jam.order = order;
    if order == Order::ByListener {
        app.queue.clear_shuffle();
    }
    reorder(app);
}

/// Host: the songs after the current one shuffled, once, the player's Shuffle off as for
/// By listener. New songs then go in as added (By listener would only put its turns back).
pub fn shuffle_once(app: &mut App) {
    let from = app.queue.index.map_or(0, |i| i + 1).min(app.queue.entries.len());
    // The songs to come come back in another order: nothing stays picked.
    app.queue.sel.clear();
    let (done, rest) = app.queue.entries.split_at_mut(from);
    super::shuffle(rest, done, |e| &e.track);
    app.queue.clear_shuffle();
    app.jam.order = Order::Added;
    app.jam.next = None;
    app.prefetch_next();
}

/// By listener: the songs after the current one, and after the latest Play next, put in
/// turns (`by_listener`) from the one after whoever added the song playing.
pub fn reorder(app: &mut App) {
    let (s, q) = (&mut app.jam, &mut app.queue);
    if s.order != Order::ByListener || !s.is_host() {
        return;
    }
    let mut from = q.index.map_or(0, |i| i + 1);
    let after = q.current_entry().and_then(|e| e.jam.as_ref()).map(|j| j.owner.as_str());
    if s.next.is_some() && s.next.as_deref() == q.entries.get(from).and_then(Entry::jam_id) {
        from += 1;
    } else {
        s.next = None;
    }
    let Some(rest) = q.entries.get(from..) else { return };
    let owners: Vec<Option<&str>> = rest.iter().map(|e| e.jam.as_ref().map(|j| j.owner.as_str())).collect();
    let listeners: Vec<&str> = s.members.iter().map(|m| m.id.as_str()).collect();
    let order = by_listener(&owners, &listeners, after);
    if order.iter().enumerate().all(|(i, &j)| i == j) {
        return;
    }
    // The songs to come come back in turns: nothing stays picked.
    q.sel.clear();
    let mut rest: Vec<Option<_>> = q.entries.drain(from..).map(Some).collect();
    q.entries.extend(order.into_iter().filter_map(|j| rest[j].take()));
    app.prefetch_next();
}

/// Host: a new queue replaced all or part of the old one.
pub fn queue_replaced(app: &mut App) {
    if app.jam.is_host() {
        forget_queue_actions(app);
    }
}

fn forget_queue_actions(app: &mut App) {
    app.jam.next = None;
    // An undo of the queue from before would bring back songs no one added now.
    if matches!(app.undo, Some(super::undo::Undo::Queue(_))) {
        app.undo = None;
    }
}

/// Host: the queue came back shuffled or not (a playlist's Shuffle, an undo). The player's
/// Shuffle is an order of the host's own, which By listener would undo, so then the order
/// goes back to As added; otherwise By listener puts it in turns again.
pub fn queue_came_back(app: &mut App) {
    if app.queue.shuffled() {
        app.jam.order = Order::Added;
    }
    reorder(app);
}

/// By listener's order for songs added by `owners` (member IDs; None for the playlist's
/// and autoplay's): one song from each listener in turn, each one's in the order they
/// were, skipping anyone with none left, then the songs no one added, as they were. The
/// turns go in `listeners`' order, from the one after `after` (whose song plays now);
/// people who left keep a turn, after them (by ID, so in the same order each time),
/// `after` too if they left.
/// Indexes into `owners`.
fn by_listener(owners: &[Option<&str>], listeners: &[&str], after: Option<&str>) -> Vec<usize> {
    let mut left: Vec<&str> = owners.iter().flatten().copied().chain(after).filter(|o| !listeners.contains(o)).collect();
    left.sort_unstable();
    left.dedup();
    let mut turns: Vec<&str> = listeners.to_vec();
    turns.extend(left);
    if let Some(p) = after.and_then(|a| turns.iter().position(|t| *t == a)) {
        turns.rotate_left(p + 1);
    }
    let mut songs = vec![std::collections::VecDeque::new(); turns.len()];
    let mut unowned = Vec::new();
    for (i, o) in owners.iter().enumerate() {
        match o.and_then(|o| turns.iter().position(|t| *t == o)) {
            Some(t) => songs[t].push_back(i),
            None => unowned.push(i),
        }
    }
    let mut out = Vec::with_capacity(owners.len());
    while out.len() + unowned.len() < owners.len() {
        out.extend(songs.iter_mut().filter_map(|s| s.pop_front()));
    }
    out.extend(unowned);
    out
}

/// Room for the cap's four chips; a longer "Unlimited" in some language widens the row itself.
const CAP_CHIPS_W: f32 = 300.0;

/// Host: how many songs each guest may have waiting (#775). The next state sent carries it.
fn guest_waiting_row(app: &mut App, ui: &mut Ui) {
    let unlimited = crate::tr!("jam-guest-waiting-unlimited");
    setting_row_wide(ui, crate::tr!("jam-guest-waiting"), Some(crate::tr!("jam-guest-waiting-desc")), CAP_CHIPS_W, |ui| {
        // Right to left: the row reads 5, 10, 20, Unlimited.
        for cap in [GuestCap::UNLIMITED, GuestCap::songs(20), GuestCap::songs(10), GuestCap::songs(5)] {
            let label = cap.limit().map_or_else(|| unlimited.to_owned(), |n| n.to_string());
            if super::widgets::chip(ui, &label, app.jam.guest_waiting == cap).clicked() {
                app.jam.guest_waiting = cap;
            }
        }
    });
}

/// Host, above the queue: how it's kept in order, and Shuffle once.
pub fn order_row(app: &mut App, ui: &mut Ui, pad: f32) {
    ui.horizontal(|ui| {
        ui.add_space(pad);
        let modes = [
            (Order::Added, crate::tr!("jam-order-added"), crate::tr!("jam-order-added-desc")),
            (Order::ByListener, crate::tr!("jam-order-by-listener"), crate::tr!("jam-order-by-listener-desc")),
        ];
        for (order, label, desc) in modes {
            if super::widgets::chip(ui, label, app.jam.order == order).on_hover_text(desc).clicked() {
                set_order(app, order);
            }
        }
        if super::widgets::icon_button(ui, icon::SHUFFLE, 14.0, crate::tr!("jam-shuffle-once"), false).clicked() {
            shuffle_once(app);
        }
    });
}

/// Where a guest's jump goes in the host's queue: `index` counts from the first song the
/// guests were sent (`sent_from`). None past the queue's end, including for an index too
/// large to add, which a guest's app can send as it likes.
fn jump_target(sent_from: usize, index: usize, len: usize) -> Option<usize> {
    sent_from.checked_add(index).filter(|&i| i < len)
}

/// Host: what guests may do (control playback, add songs).
fn set_control(app: &mut App, on: bool, queue: bool) {
    app.jam.control = on;
    app.jam.queue = queue;
    if let Some(c) = &app.jam.conn {
        c.set_control(on, queue);
    }
}

// ----------------------------------------------------------------------- guest

fn apply_state(app: &mut App, state: RoomState, at: Instant) {
    let tick = Tick { vid: state.vid.clone(), pos: state.pos, playing: state.playing };
    app.queue_source = None;
    app.queue_list = None;
    app.queue.fill = None;
    // The host's queue, in the host's order.
    app.queue.clear_shuffle();
    // The host's rows replace the guest's: nothing of theirs stays picked.
    app.queue.sel.clear();
    app.play_pending = None;
    app.queue_pending.clear();
    if state.queue.is_empty() {
        app.queue.entries.clear();
        app.queue.index = None;
        app.jam.loaded = None;
        app.audio.send(AudioCmd::Stop);
        app.jam.last = None;
        return;
    }
    app.queue.index = Some(state.index.min(state.queue.len() - 1));
    app.queue.entries = room_entries(state);
    app.jam.last = Some((tick, at));
    if !app.jam.detached {
        sync(app);
    }
}

fn room_entries(state: RoomState) -> Vec<Entry> {
    let RoomState { queue, entries, by, owner, .. } = state;
    if entries.len() == queue.len() {
        return queue.into_iter().zip(entries).map(|(track, jam)| Entry::new(track, jam)).collect();
    }
    // Older hosts only provided one attribution per song.
    queue.into_iter().map(|track| {
        let by = by.get(&track.id).cloned();
        let owner = owner.get(&track.id).cloned();
        let jam = (by.is_some() || owner.is_some()).then(|| QueueEntry::new(owner.unwrap_or_default(), by));
        Entry::new(track, jam)
    }).collect()
}

/// Get playback to where the host is.
fn sync(app: &mut App) {
    let Some((tick, at)) = app.jam.last.clone() else { return };
    if tick.vid.is_empty() {
        return;
    }
    // A tick can name a song before its state arrives: wait for the state then.
    if app.current_id() != Some(tick.vid.as_str()) {
        match app.queue.entries.iter().position(|e| e.track.id == tick.vid) {
            Some(i) => app.queue.index = Some(i),
            None => return,
        }
    }
    let target = tick.position_at(at);
    if app.jam.loaded.as_deref() != Some(tick.vid.as_str()) || app.resume_at.is_some() {
        if tick.playing {
            // Opened a little ahead: by the time it starts, the host is there.
            let ahead = Duration::from_millis(app.jam.load_ms);
            // Joining a song counts as a play; catching up on the same one doesn't.
            let report = app.jam.reported.as_deref() != Some(tick.vid.as_str());
            app.jam.reported = Some(tick.vid.clone());
            app.jam.loaded = Some(tick.vid.clone());
            app.jam.load_started = Some(Instant::now());
            app.play_current_at(target + ahead, report);
        } else if app.jam.loaded.as_deref() != Some(tick.vid.as_str()) || app.resume_at != Some(target) {
            // Paused: show the song at the host's position without loading it.
            app.audio.send(AudioCmd::Stop);
            app.jam.loaded = None;
            app.resume_at = Some(target);
            app.audio.status.position_ms.store(target.as_millis() as u64, Ordering::Relaxed);
            app.audio.status.duration_ms.store(app.current().and_then(|t| t.duration).map_or(0, |d| d as u64 * 1000), Ordering::Relaxed);
            app.request_art();
            if let Some(t) = app.current().cloned() {
                app.show_in_media(&t);
            }
        }
        return;
    }
    if app.buffering {
        return;
    }
    if tick.playing != app.playing() {
        app.audio.send(if tick.playing { AudioCmd::Resume } else { AudioCmd::Pause });
    }
    let pos = app.audio.status.position_smooth();
    let off = pos.as_millis() as i64 - target.as_millis() as i64;
    log::debug!("jam: {off:+} ms from the host (at {} ms, host {} ms)", pos.as_millis(), target.as_millis());
    if off.unsigned_abs() > MAX_DRIFT.as_millis() as u64 {
        log::info!("jam: {off:+} ms from the host, seeking");
        app.audio.send(if tick.playing { AudioCmd::SeekLive { pos: target, at: Instant::now() } } else { AudioCmd::Seek(target) });
    }
}

/// Fetch the next slice of the host's full queue, if the shared window is
/// truncated, so a promoted guest can host the whole queue. One request
/// in flight; each reply chains the next.
fn maybe_fetch_slice(app: &mut App) {
    if !app.jam.active() || app.jam.is_host() || !app.jam.welcomed || app.jam.reconnecting {
        return;
    }
    if let Some((_, at)) = app.jam.slice_outstanding {
        if at.elapsed() < Duration::from_secs(10) {
            return;
        }
        app.jam.slice_outstanding = None;
    }
    if app.jam.slice_complete {
        let end = app.jam.window_from + app.jam.last_window.len();
        if app.jam.slice_next >= end {
            return;
        }
        app.jam.slice_complete = false;
    }
    let truncated = app.jam.window_from > 0 || app.jam.last_window.len() >= 100;
    if !truncated || app.jam.slice_next > 10_000 {
        return;
    }
    let from = app.jam.slice_next;
    app.jam.slice_outstanding = Some((from, Instant::now()));
    if let Some(conn) = &app.jam.conn {
        conn.request(Cmd::Window { from });
    }
}

/// The host's full queue as far as the slices reach contiguously from 0,
/// preferring the live window where they overlap. `None` when the slices
/// disagree with the window (stale) or extend nothing.
fn assemble_entries(
    window: &[Entry],
    window_from: usize,
    slices: &HashMap<usize, Track>,
    slice_entries: &HashMap<usize, Option<QueueEntry>>,
) -> Option<Vec<Entry>> {
    for (i, e) in window.iter().enumerate() {
        if let Some(t) = slices.get(&(window_from + i))
            && t.id != e.track.id
        {
            return None;
        }
    }
    let mut out: Vec<Entry> = Vec::new();
    let mut abs = 0usize;
    loop {
        if abs >= window_from && abs < window_from + window.len() {
            out.push(window[abs - window_from].clone());
        } else if let Some(t) = slices.get(&abs) {
            out.push(Entry::new(t.clone(), slice_entries.get(&abs).cloned().flatten()));
        } else {
            break;
        }
        abs += 1;
        if abs > 100_000 {
            break;
        }
    }
    (out.len() > window.len()).then_some(out)
}

/// Promoted host: extend the shared window with the fetched slices.
fn assemble_slices(app: &mut App) {
    if app.jam.slices.is_empty() {
        return;
    }
    let wf = app.jam.window_from;
    let cur = app.queue.index.unwrap_or(0);
    if let Some(entries) = assemble_entries(&app.queue.entries, wf, &app.jam.slices, &app.jam.slice_entries)
        && wf + cur < entries.len()
    {
        app.queue.entries = entries;
        app.queue.index = Some(wf + cur);
    }
}

fn guest_follow(app: &mut App) {
    // A song we started for the room just began: learn how long that took, and
    // line up with the host.
    if let Some(t) = app.jam.load_started
        && !app.buffering
        && app.playing()
    {
        app.jam.load_started = None;
        let took = t.elapsed().as_millis() as u64;
        app.jam.load_ms = ((app.jam.load_ms + took.min(8000)) / 2).max(200);
        if let Some((tick, at)) = &app.jam.last {
            let off = app.audio.status.position().as_millis() as i64 - tick.position_at(*at).as_millis() as i64;
            log::info!("jam: song started after {took} ms, {off:+} ms from the host");
        }
        sync(app);
    }
}

/// Ask the host to do something (as a guest).
pub fn request(app: &mut App, cmd: Cmd) {
    let role = app.jam.my_role().map(str::to_owned);
    if cmd.is_control() && !app.jam.can_control() {
        app.toast(crate::tr!("jam-host-only-playback"));
        return;
    }
    if matches!(cmd, Cmd::Add { .. } | Cmd::Next { .. }) && !app.jam.queue && !app.jam.is_host() {
        app.toast(crate::tr!("jam-adding-off"));
        return;
    }
    // Removing/moving: my own songs, or any song as Mod (host checks again).
    let queue_entry = match &cmd {
        Cmd::Remove { entry } | Cmd::Move { entry, .. } => Some(entry.clone()),
        _ => None,
    };
    if let Some(entry) = &queue_entry {
        let owner = app
            .queue
            .entries
            .iter()
            .find(|e| e.jam_id() == Some(entry.as_str()))
            .and_then(|e| e.jam.as_ref())
            .map(|j| j.owner.clone());
        if !app.jam.is_host_or_mod() && owner.as_deref() != Some(app.jam.you.as_str()) {
            app.toast(crate::tr!("jam-mod-only-queue"));
            return;
        }
    }
    if let Cmd::Add { track } | Cmd::Next { track } = &cmd
        && app.explicit_hidden(track)
    {
        return;
    }
    if matches!(cmd, Cmd::Add { .. } | Cmd::Next { .. })
        && !cap_exempt(role.as_deref())
        && let Some(cap) = cap_reached(upcoming(app), &app.jam.you, app.jam.guest_waiting)
    {
        log::info!("jam: {cap} songs already waiting");
        app.toast(crate::tr!("jam-queue-limit", count = cap));
        return;
    }
    match &cmd {
        Cmd::Add { .. } => app.toast(if app.jam.party.approval && !app.jam.is_host_or_mod() && !matches!(role.as_deref(), Some(ROLE_DJ)) {
            crate::tr!("jam-request-sent")
        } else {
            crate::tr!("jam-added")
        }),
        Cmd::Next { .. } => app.toast(crate::tr!("jam-next")),
        Cmd::VoteSkip => app.toast(crate::tr!("jam-vote-skip-sent")),
        _ => {}
    }
    if let Some(c) = &app.jam.conn {
        c.request(cmd);
    }
}

/// A guest's action: things that would change the room's playback go to the host
/// instead. Returns the action if it should run locally.
pub fn guest_action(app: &mut App, a: Action) -> Option<Action> {
    match a {
        Action::Play(tracks, i) | Action::PlayFound(tracks, i) | Action::PlayOffline(tracks, i) => {
            if let Some(t) = tracks.into_iter().nth(i) {
                if app.current_id() == Some(t.id.as_str()) {
                    request(app, Cmd::Toggle);
                } else {
                    request(app, Cmd::Add { track: t });
                }
            }
        }
        Action::Open(Target::Song(t)) | Action::Radio(t) | Action::Mix(t, _) | Action::Enqueue(t) => request(app, Cmd::Add { track: t }),
        Action::PlayNext(t) => request(app, Cmd::Next { track: t }),
        Action::PlayCollection(..) | Action::QueueCollection(..) | Action::Shuffle(_) => app.toast(crate::tr!("jam-add-one")),
        Action::QueueJump(i) => request(app, Cmd::Jump { index: i }),
        Action::QueueRemove(i) => match app.queue.entries.get(i).and_then(|e| e.jam_id().map(str::to_owned)) {
            Some(entry) => request(app, Cmd::Remove { entry }),
            None => app.toast(crate::tr!("jam-host-only-queue")),
        },
        Action::QueueNext(i) => match app.queue.entries.get(i).and_then(|e| e.jam_id().map(str::to_owned)) {
            Some(entry) => {
                let after = app.queue.current_entry().and_then(|e| e.jam_id().map(str::to_owned));
                request(app, Cmd::Move { entry, after });
            }
            None => app.toast(crate::tr!("jam-host-only-queue")),
        },
        Action::QueueClear => app.toast(crate::tr!("jam-host-only-queue")),
        Action::QueueMove { .. } => app.toast(crate::tr!("jam-host-only-queue")),
        Action::Seek(secs) => request(app, Cmd::Seek { pos: (secs.max(0.0) * 1000.0) as u64 }),
        Action::TogglePlay => request(app, Cmd::Toggle),
        a => return Some(a),
    }
    None
}

// ------------------------------------------------------------------------ page

pub fn page(app: &mut App, ui: &mut Ui) {
    let avail = ui.available_width();
    let w = avail.min(720.0);
    ui.horizontal(|ui| {
        ui.add_space(((avail - w) / 2.0).max(0.0));
        ui.vertical(|ui| {
            ui.set_width(w);
            page_title(ui, crate::tr!("nav-listen-together"));
            if app.jam.active() {
                room(app, ui);
            } else {
                lobby(app, ui);
            }
        });
    });
}

fn dim(ui: &mut Ui, text: &str) {
    ui.label(RichText::new(text).font(theme::regular(13.5)).color(theme::text_dim()));
}

fn lobby(app: &mut App, ui: &mut Ui) {
    dim(ui, crate::tr!("jam-intro"));
    section_label(ui, crate::tr!("jam-start"), None);
    settings_card(ui, |ui| {
        let hint = app.account_name.clone().unwrap_or_else(|| crate::tr!("jam-guest").to_owned());
        setting_row(ui, crate::tr!("jam-name"), Some(crate::tr!("jam-name-desc")), |ui| {
            let (rect, _) = ui.allocate_exact_size(vec2(200.0, 36.0), Sense::hover());
            ui.painter().rect_filled(rect, theme::corner(10.0), theme::glass(0.08));
            let inner = rect.shrink2(vec2(12.0, 4.0));
            ui.put(
                inner,
                egui::TextEdit::singleline(&mut app.jam.name)
                    .hint_text(RichText::new(hint).color(theme::text_faint()))
                    .font(theme::regular(14.0))
                    .char_limit(32)
                    .frame(egui::Frame::NONE)
                    .align(egui::Align2::LEFT_CENTER)
                    .desired_width(inner.width()),
            );
        });
        divider(ui);
        setting_row(ui, crate::tr!("jam-partner-badge"), Some(crate::tr!("jam-partner-desc")), |ui| {
            toggle(ui, &mut app.jam.partner, crate::tr!("jam-partner-badge"));
        });
        divider(ui);
        setting_row(ui, crate::tr!("jam-party-style"), Some(crate::tr!("jam-party-style-desc")), |ui| {
            for (id, label) in [
                ("chill", crate::tr!("jam-preset-chill")),
                ("dj", crate::tr!("jam-preset-dj")),
                ("karaoke", crate::tr!("jam-preset-karaoke")),
                ("study", crate::tr!("jam-preset-study")),
            ] {
                if super::widgets::chip(ui, label, app.jam.preset == id).clicked() {
                    app.jam.preset = if app.jam.preset == id { String::new() } else { id.to_owned() };
                }
            }
        });
        divider(ui);
        setting_row(ui, crate::tr!("jam-host-session"), Some(crate::tr!("jam-host-desc")), |ui| {
            if pill(ui, crate::tr!("jam-start-button"), Some(icon::USERS), true).clicked() {
                start(app);
            }
        });
    });
    section_label(ui, crate::tr!("jam-join-session"), None);
    settings_card(ui, |ui| {
        ui.add_space(12.0);
        dim(ui, crate::tr!("jam-join-desc"));
        ui.add_space(10.0);
        let mut join_now = false;
        // Button on the right edge, the field filling the rest, both one height.
        ui.allocate_ui_with_layout(vec2(ui.available_width(), 42.0), egui::Layout::right_to_left(egui::Align::Center), |ui| {
            join_now |= pill(ui, crate::tr!("jam-join-button"), None, true).clicked();
            ui.add_space(10.0);
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 42.0), Sense::hover());
            ui.painter().rect_filled(rect, theme::corner(10.0), theme::glass(0.08));
            let inner = rect.shrink2(vec2(14.0, 4.0));
            let edit = ui.put(
                inner,
                egui::TextEdit::singleline(&mut app.jam.code_input)
                    .hint_text(RichText::new("ABC234").color(theme::text_faint()))
                    .font(theme::semibold(16.0))
                    .frame(egui::Frame::NONE)
                    .align(egui::Align2::LEFT_CENTER)
                    .desired_width(inner.width()),
            );
            if edit.changed() {
                app.jam.error = None;
            }
            join_now |= edit.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
        });
        if join_now {
            let code = app.jam.code_input.clone();
            join(app, &code);
        }
        if let Some(e) = &app.jam.error {
            ui.add_space(8.0);
            ui.label(RichText::new(e).font(theme::regular(13.0)).color(theme::RED));
        }
        ui.add_space(14.0);
    });
}

fn room(app: &mut App, ui: &mut Ui) {
    let code = app.jam.conn.as_ref().map(|c| c.code.clone()).unwrap_or_default();
    let host = app.jam.is_host();
    let status = if !app.jam.welcomed && app.jam.awaiting_approval {
        Some(crate::tr!("jam-waiting-approval"))
    } else if !app.jam.welcomed {
        Some(crate::tr!("jam-connecting"))
    } else if app.jam.reconnecting {
        Some(crate::tr!("jam-reconnecting"))
    } else {
        None
    };
    // A guest's sync state, for the little "in sync" note under the code.
    let in_sync = !host
        && app.jam.last.as_ref().is_some_and(|(tick, at)| {
            tick.playing
                && app.current_id() == Some(tick.vid.as_str())
                && (app.audio.status.position_smooth().as_millis() as i64 - tick.position_at(*at).as_millis() as i64).unsigned_abs() <= MAX_DRIFT.as_millis() as u64
        });
    settings_card(ui, |ui| {
        ui.add_space(16.0);
        dim(ui, if host { crate::tr!("jam-share-code") } else { crate::tr!("jam-you-joined") });
        if !app.jam.party.name.is_empty() {
            ui.add_space(4.0);
            let name_color = if app.jam.party.vibe.is_empty() { theme::text() } else { vibe_color(&app.jam.party.vibe) };
            ui.label(RichText::new(&app.jam.party.name).font(theme::semibold(20.0)).color(name_color));
        }
        if !app.jam.party.topic.is_empty() {
            dim(ui, &app.jam.party.topic);
        }
        if !app.jam.party.vibe.is_empty() {
            dim(ui, &vibe_label(&app.jam.party.vibe));
        }
        if let Some((text, at)) = &app.jam.activity
            && at.elapsed() < Duration::from_secs(45)
        {
            dim(ui, text);
        }
        if app.jam.host_away {
            ui.add_space(4.0);
            ui.label(RichText::new(crate::tr!("jam-host-reconnecting")).font(theme::semibold(13.5)).color(egui::Color32::from_rgb(250, 204, 21)));
        }
        if in_sync {
            ui.add_space(4.0);
            dim(ui, crate::tr!("jam-in-sync"));
        }
        ui.add_space(6.0);
        let spaced: String = code.chars().map(|c| c.to_string()).collect::<Vec<_>>().join(" ");
        ui.label(RichText::new(spaced).font(theme::bold(40.0)).color(theme::text()));
        if let Some(s) = status {
            ui.horizontal(|ui| {
                super::widgets::loader(ui);
                dim(ui, s);
            });
        }
        ui.add_space(10.0);
        ui.horizontal(|ui| {
            if pill(ui, crate::tr!("ui-copy-link"), Some(icon::LINK), true).clicked() {
                app.share_pending = Some(crate::jam::share_link(&code));
                app.toast(crate::tr!("status-link-copied"));
            }
            ui.add_space(8.0);
            if pill(ui, crate::tr!("jam-copy-code"), Some(icon::COPY), false).clicked() {
                app.share_pending = Some(code.clone());
                app.toast(crate::tr!("jam-code-copied"));
            }
        });
        ui.add_space(16.0);
    });

    // Now playing, assembled only when something is playing.
    if let Some(cur) = app.queue.current_entry() {
        let (title, by, entry_id, loves) = (
            cur.track.title.clone(),
            cur.jam.as_ref().and_then(|j| j.by.clone()).unwrap_or_default(),
            cur.jam_id().map(str::to_owned),
            cur.jam_id().and_then(|id| app.jam.loves.get(id).copied()).unwrap_or(0),
        );
        section_label(ui, crate::tr!("jam-now-playing"), None);
        settings_card(ui, |ui| {
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                let (rect, _) = ui.allocate_exact_size(vec2(18.0, 18.0), Sense::hover());
                icon_at(ui, rect.center(), icon::MUSIC, 15.0, app.accent);
                ui.label(RichText::new(&title).font(theme::semibold(14.5)).color(theme::text()));
                if !by.is_empty() {
                    dim(ui, &crate::tr!("player-added-by", name = by.as_str()));
                }
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if !host
                        && pill(ui, crate::tr!("jam-vote-skip-button"), None, false).clicked()
                    {
                        request(app, Cmd::VoteSkip);
                    }
                    if !host {
                        ui.add_space(8.0);
                    }
                    if let Some(entry) = &entry_id
                        && pill(ui, &format!("\u{2665} {loves}"), Some(icon::HEART), loves > 0).clicked()
                    {
                        request(app, Cmd::Love { entry: entry.clone() });
                    }
                });
            });
            ui.add_space(6.0);
        });
    }

    // Chat first: it's what the room is for while a song plays. The host's
    // playback settings follow it.
    chat_section(app, ui);

    section_label(ui, crate::tr!("settings-playback"), None);
    settings_card(ui, |ui| {
        let mut partner = app.jam.partner;
        setting_row(ui, crate::tr!("jam-partner-badge"), Some(crate::tr!("jam-partner-desc")), |ui| {
            if toggle(ui, &mut partner, crate::tr!("jam-partner-badge")).changed() {
                app.jam.set_partner(partner);
            }
        });
        divider(ui);
        if host {
            let (mut queue, mut on) = (app.jam.queue, app.jam.control);
            setting_row(ui, crate::tr!("jam-allow-add"), Some(crate::tr!("jam-allow-add-desc")), |ui| {
                if toggle(ui, &mut queue, crate::tr!("jam-allow-add")).changed() {
                    set_control(app, on, queue);
                }
            });
            divider(ui);
            if app.jam.queue {
                guest_waiting_row(app, ui);
                divider(ui);
            }
            setting_row(ui, crate::tr!("jam-allow-control"), Some(crate::tr!("jam-allow-control-desc")), |ui| {
                if toggle(ui, &mut on, crate::tr!("jam-allow-control")).changed() {
                    set_control(app, on, queue);
                }
            });
            divider(ui);
            let mut locked = app.jam.party.locked;
            setting_row(ui, crate::tr!("jam-party-locked-toggle"), Some(crate::tr!("jam-party-locked-desc")), |ui| {
                if toggle(ui, &mut locked, crate::tr!("jam-party-locked-toggle")).changed() {
                    app.jam.party.locked = locked;
                    app.jam.send_party();
                }
            });
            divider(ui);
            let mut approval = app.jam.party.approval;
            setting_row(ui, crate::tr!("jam-request-approval"), Some(crate::tr!("jam-request-approval-desc")), |ui| {
                if toggle(ui, &mut approval, crate::tr!("jam-request-approval")).changed() {
                    app.jam.party.approval = approval;
                    app.jam.send_party();
                }
            });
            divider(ui);
            slowmode_row(app, ui);
        } else {
            let desc = match (app.jam.queue, app.jam.control) {
                (true, true) => crate::tr!("jam-guest-can-do-both"),
                (true, false) => crate::tr!("jam-guest-can-add"),
                (false, true) => crate::tr!("jam-guest-can-control"),
                (false, false) => crate::tr!("jam-host-controls"),
            };
            setting_row(ui, crate::tr!("jam-follow-host"), Some(desc), |_| {});
            divider(ui);
            let (title, desc, label) = if app.jam.detached {
                (crate::tr!("jam-detached-title"), crate::tr!("jam-detached-desc"), crate::tr!("jam-rejoin-party"))
            } else {
                (crate::tr!("jam-pause-for-me"), crate::tr!("jam-pause-for-me-desc"), crate::tr!("jam-pause-for-me-button"))
            };
            setting_row(ui, title, Some(desc), |ui| {
                if pill(ui, label, None, false).clicked() {
                    app.jam.detached = !app.jam.detached;
                    if app.jam.detached {
                        app.audio.send(AudioCmd::Pause);
                    } else {
                        sync(app);
                    }
                }
            });
        }
        divider(ui);
        let (title, desc, label) = if host {
            (crate::tr!("jam-end"), crate::tr!("jam-end-desc"), crate::tr!("jam-end-button"))
        } else {
            (crate::tr!("jam-leave"), crate::tr!("jam-leave-desc"), crate::tr!("jam-leave-button"))
        };
        setting_row(ui, title, Some(desc), |ui| {
            if pill(ui, label, Some(icon::LOG_OUT), false).clicked() {
                leave(app);
            }
        });
    });

    if app.jam.is_host_or_mod() {
        section_label(ui, crate::tr!("jam-party-settings"), None);
        settings_card(ui, |ui| {
            // Full-width rows: at narrow widths, a field plus a button in a
            // setting row overlap. The fields apply when they lose focus.
            ui.label(RichText::new(crate::tr!("jam-party-name")).font(theme::semibold(14.0)).color(theme::text()));
            dim(ui, crate::tr!("jam-party-name-desc"));
            ui.add_space(4.0);
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 36.0), Sense::hover());
            ui.painter().rect_filled(rect, theme::corner(10.0), theme::glass(0.08));
            let inner = rect.shrink2(vec2(12.0, 4.0));
            let edit = ui.put(
                inner,
                egui::TextEdit::singleline(&mut app.jam.party_name_draft)
                    .hint_text(RichText::new(crate::tr!("jam-party-name-hint")).color(theme::text_faint()))
                    .font(theme::regular(14.0))
                    .char_limit(32)
                    .frame(egui::Frame::NONE)
                    .align(egui::Align2::LEFT_CENTER)
                    .desired_width(inner.width()),
            );
            if edit.lost_focus() {
                let name = app.jam.party_name_draft.trim().to_owned();
                if name != app.jam.party.name {
                    app.jam.party.name = name;
                    app.jam.send_party();
                }
            }
            ui.add_space(10.0);
            divider(ui);
            ui.add_space(10.0);
            ui.label(RichText::new(crate::tr!("jam-party-topic")).font(theme::semibold(14.0)).color(theme::text()));
            dim(ui, crate::tr!("jam-party-topic-desc"));
            ui.add_space(4.0);
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 36.0), Sense::hover());
            ui.painter().rect_filled(rect, theme::corner(10.0), theme::glass(0.08));
            let inner = rect.shrink2(vec2(12.0, 4.0));
            let edit = ui.put(
                inner,
                egui::TextEdit::singleline(&mut app.jam.party_topic_draft)
                    .hint_text(RichText::new(crate::tr!("jam-party-topic-hint")).color(theme::text_faint()))
                    .font(theme::regular(14.0))
                    .char_limit(80)
                    .frame(egui::Frame::NONE)
                    .align(egui::Align2::LEFT_CENTER)
                    .desired_width(inner.width()),
            );
            if edit.lost_focus() {
                let topic = app.jam.party_topic_draft.trim().to_owned();
                if topic != app.jam.party.topic {
                    app.jam.party.topic = topic;
                    app.jam.send_party();
                }
            }
            ui.add_space(10.0);
            divider(ui);
            ui.add_space(10.0);
            ui.label(RichText::new(crate::tr!("jam-party-vibe")).font(theme::semibold(14.0)).color(theme::text()));
            ui.add_space(4.0);
            ui.horizontal_wrapped(|ui| {
                for vibe in ["", "chill", "hype", "karaoke", "study", "workout"] {
                    let label = if vibe.is_empty() { crate::tr!("jam-vibe-off").to_owned() } else { vibe_label(vibe) };
                    if super::widgets::chip(ui, &label, app.jam.party.vibe == vibe).clicked() {
                        app.jam.party.vibe = vibe.to_owned();
                        app.jam.send_party();
                    }
                }
            });
            ui.add_space(10.0);
            divider(ui);
            ui.add_space(10.0);
            ui.label(RichText::new(crate::tr!("jam-party-max")).font(theme::semibold(14.0)).color(theme::text()));
            dim(ui, crate::tr!("jam-party-max-desc"));
            ui.add_space(4.0);
            ui.horizontal_wrapped(|ui| {
                for max in [4_u32, 8, 12, 16] {
                    if super::widgets::chip(ui, &max.to_string(), app.jam.party.max_members == max).clicked() {
                        app.jam.party.max_members = max;
                        app.jam.send_party();
                    }
                }
            });
            ui.add_space(6.0);
        });
    }

    if app.jam.is_host() && !app.jam.pending.is_empty() {
        section_label(ui, crate::tr!("jam-requests"), Some(&crate::tr!("jam-requests-count", count = app.jam.pending.len())));
        settings_card(ui, |ui| {
            ui.add_space(6.0);
            let snapshot: Vec<(String, String, String)> = app
                .jam
                .pending
                .iter()
                .map(|p| (p.name.clone(), p.track.title.clone(), if p.next { crate::tr!("jam-request-next").to_owned() } else { crate::tr!("jam-request-queue").to_owned() }))
                .collect();
            let mut acted = false;
            for (idx, (name, title, kind)) in snapshot.iter().enumerate() {
                if acted {
                    break;
                }
                ui.horizontal(|ui| {
                    ui.label(RichText::new(format!("{name} — {title}")).font(theme::semibold(13.5)).color(theme::text()));
                    dim(ui, kind);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if pill(ui, crate::tr!("jam-request-deny"), None, false).clicked() {
                            app.jam.pending.remove(idx);
                            app.toast(crate::tr!("jam-request-denied", name = name.as_str()));
                            acted = true;
                        }
                        ui.add_space(8.0);
                        if pill(ui, crate::tr!("jam-request-approve"), None, true).clicked() {
                            approve_pending(app, idx);
                            acted = true;
                        }
                    });
                });
                ui.add_space(6.0);
            }
            ui.add_space(4.0);
        });
    }

    if app.jam.is_host() && !app.jam.pending_joins.is_empty() {
        section_label(ui, crate::tr!("jam-join-requests"), Some(&crate::tr!("jam-join-requests-count", count = app.jam.pending_joins.len())));
        settings_card(ui, |ui| {
            ui.add_space(6.0);
            let snapshot: Vec<(String, String)> = app.jam.pending_joins.iter().map(|p| (p.id.clone(), p.name.clone())).collect();
            let mut acted = false;
            for (id, name) in &snapshot {
                if acted {
                    break;
                }
                ui.horizontal(|ui| {
                    ui.label(RichText::new(name).font(theme::semibold(13.5)).color(theme::text()));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if pill(ui, crate::tr!("jam-request-deny"), None, false).clicked()
                            && let Some(conn) = &app.jam.conn
                        {
                            conn.admit(id, false);
                            acted = true;
                        }
                        ui.add_space(8.0);
                        if pill(ui, crate::tr!("jam-request-approve"), None, true).clicked()
                            && let Some(conn) = &app.jam.conn
                        {
                            conn.admit(id, true);
                            acted = true;
                        }
                    });
                });
                ui.add_space(6.0);
            }
            ui.add_space(4.0);
        });
    }

    let n = app.jam.members.len();
    section_label(ui, crate::tr!("jam-people"), Some(&crate::tr!("jam-listening-count", count = n)));
    if app.jam.is_host() {
        dim(ui, crate::tr!("jam-roles-desc"));
    } else if app.jam.is_mod() {
        dim(ui, crate::tr!("jam-mod-desc"));
    }
    settings_card(ui, |ui| {
        ui.add_space(6.0);
        let now_ms = crate::unix_ms() as i64;
        let viewer_host = app.jam.is_host();
        let viewer_mod = app.jam.is_mod();
        for m in &app.jam.members {
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 56.0), Sense::hover());
            let top = rect.top();
            let is_host = m.id == app.jam.host;
            let role = app.jam.role_of(&m.id);
            let is_partner = app.jam.flair_of(&m.id) == Some(crate::jam::FLAIR_PARTNER);
            let (glyph, color) = if is_host {
                (icon::CROWN, app.accent)
            } else if let Some(badge) = role_badge(role) {
                badge
            } else {
                (icon::HEADPHONES, theme::text_dim())
            };
            icon_at(ui, pos2(rect.left() + 12.0, top + 17.0), glyph, 17.0, color);
            if let Some(state) = app.jam.presence.get(&m.id) {
                ui.painter().circle_filled(pos2(rect.left() + 24.0, top + 9.0), 3.5, presence_color(state));
            }
            let you = if m.id == app.jam.you { " (you)" } else { "" };
            // The name gets whatever the role chips leave it at this width.
            let chips_w = if viewer_host && !is_host { 200.0 } else { 0.0 };
            let name_max = (rect.right() - chips_w - 12.0 - (rect.left() + 34.0)).max(48.0);
            let display_name = ellipsize(&format!("{}{you}", m.name), name_max, &|s: &str| {
                ui.painter().layout_no_wrap(s.to_owned(), theme::semibold(14.5), theme::text()).size().x
            });
            ui.painter().text(pos2(rect.left() + 34.0, top + 17.0), Align2::LEFT_CENTER, display_name, theme::semibold(14.5), theme::text());
            let mut summary: Vec<String> = Vec::new();
            if let Some(state) = app.jam.presence.get(&m.id) {
                summary.push(presence_label(state));
            }
            if is_partner {
                summary.push(crate::tr!("jam-role-partner").to_owned());
            }
            if app.jam.muted_until.get(&m.id).is_some_and(|&until| until > now_ms) {
                summary.push(crate::tr!("jam-muted-tag").to_owned());
            }
            if !summary.is_empty() {
                ui.painter().text(pos2(rect.left() + 34.0, top + 38.0), Align2::LEFT_CENTER, summary.join(" · "), theme::regular(11.5), theme::text_dim());
            }
            if is_host {
                ui.painter().text(pos2(rect.right() - 4.0, top + 17.0), Align2::RIGHT_CENTER, crate::tr!("jam-king"), theme::regular(12.5), theme::text_dim());
            } else if viewer_host {
                let mut x = rect.right() - 4.0;
                for (r, label, chip_color, w) in [
                    (ROLE_QUEEN, crate::tr!("jam-role-queen"), ROLE_QUEEN_COLOR, 56.0),
                    (ROLE_DJ, crate::tr!("jam-role-dj"), ROLE_DJ_COLOR, 34.0),
                    (ROLE_MOD, crate::tr!("jam-role-mod"), ROLE_MOD_COLOR, 42.0),
                    (ROLE_VIP, crate::tr!("jam-role-vip"), ROLE_VIP_COLOR, 36.0),
                ] {
                    x -= w + 4.0;
                    let chip = egui::Rect::from_min_size(pos2(x, top + 6.0), vec2(w, 22.0));
                    let current = role == Some(r);
                    let resp = ui.interact(chip, ui.scope_id().with((&m.id, r)), Sense::click()).on_hover_cursor(egui::CursorIcon::PointingHand);
                    resp.widget_info(|| egui::WidgetInfo::selected(egui::Role::Button, true, current, format!("{}: {}", m.name, label)));
                    if resp.clicked() {
                        app.jam.set_role(&m.id, (!current).then_some(r));
                    }
                    ui.painter().rect_filled(chip, egui::CornerRadius::same(6), if current { chip_color } else { theme::text_dim().gamma_multiply(0.15) });
                    ui.painter().text(chip.center(), Align2::CENTER_CENTER, label, theme::semibold(12.0), if current { egui::Color32::BLACK } else { theme::text_dim() });
                }
            } else if let Some(badge) = role_badge(role) {
                ui.painter().text(pos2(rect.right() - 4.0, top + 17.0), Align2::RIGHT_CENTER, role_label(role), theme::semibold(12.5), badge.1);
            }
            // Host/Mod viewers get moderation chips on this line instead; the
            // summary under the name already says Partner.
            if is_partner && !is_host && !viewer_host && !viewer_mod {
                ui.painter().text(pos2(rect.right() - 4.0, top + 38.0), Align2::RIGHT_CENTER, crate::tr!("jam-role-partner"), theme::semibold(12.0), ROLE_PARTNER_COLOR);
            }
            let can_moderate = !is_host && (viewer_host || (viewer_mod && !matches!(role, Some(ROLE_QUEEN) | Some(ROLE_DJ) | Some(ROLE_MOD))));
            if can_moderate {
                let mut x = rect.right() - 4.0;
                let chip_at = |ui: &Ui, x: &mut f32, w: f32, label: &str, what: String, id: String| {
                    *x -= w + 4.0;
                    let chip = egui::Rect::from_min_size(pos2(*x, top + 28.0), vec2(w, 20.0));
                    let resp = ui.interact(chip, ui.scope_id().with(id), Sense::click()).on_hover_cursor(egui::CursorIcon::PointingHand);
                    resp.widget_info(|| egui::WidgetInfo::labeled(egui::Role::Button, true, what.clone()));
                    ui.painter().rect_filled(chip, egui::CornerRadius::same(6), theme::text_dim().gamma_multiply(0.15));
                    ui.painter().text(chip.center(), Align2::CENTER_CENTER, label, theme::semibold(11.5), theme::text_dim());
                    resp.clicked()
                };
                if app.jam.confirm_kick.as_deref() == Some(m.id.as_str()) {
                    if chip_at(ui, &mut x, 58.0, crate::tr!("jam-kick-confirm"), crate::tr!("jam-kick-for", name = m.name.as_str()), format!("{}-kick-yes", m.id)) {
                        app.jam.confirm_kick = None;
                        if let Some(conn) = &app.jam.conn {
                            conn.kick(&m.id);
                        }
                    }
                    if chip_at(ui, &mut x, 44.0, crate::tr!("jam-kick-cancel"), crate::tr!("jam-kick-cancel-for", name = m.name.as_str()), format!("{}-kick-no", m.id)) {
                        app.jam.confirm_kick = None;
                    }
                } else {
                    if chip_at(ui, &mut x, 52.0, crate::tr!("jam-kick"), crate::tr!("jam-kick-for", name = m.name.as_str()), format!("{}-kick", m.id)) {
                        app.jam.confirm_kick = Some(m.id.clone());
                    }
                    if chip_at(ui, &mut x, 52.0, crate::tr!("jam-mute"), crate::tr!("jam-mute-for", name = m.name.as_str()), format!("{}-mute", m.id))
                        && let Some(conn) = &app.jam.conn
                    {
                        conn.mute(&m.id, 60);
                    }
                }
                if viewer_host && chip_at(ui, &mut x, 74.0, crate::tr!("jam-make-host"), crate::tr!("jam-make-host-for", name = m.name.as_str()), format!("{}-host", m.id))
                    && let Some(conn) = &app.jam.conn
                {
                    conn.transfer(&m.id);
                }
            }
            ui.add_space(2.0);
        }
        ui.add_space(6.0);
    });

    // Up next, with loves: tap a heart to love the song for the room.
    let start = app.queue.index.map_or(0, |i| i + 1);
    let upcoming: Vec<(String, Option<String>, String, u32)> = app
        .queue
        .entries
        .iter()
        .skip(start)
        .take(5)
        .map(|e| {
            let by = e.jam.as_ref().and_then(|j| j.by.clone()).unwrap_or_default();
            let loves = e.jam_id().and_then(|id| app.jam.loves.get(id).copied()).unwrap_or(0);
            (e.track.title.clone(), e.jam_id().map(str::to_owned), by, loves)
        })
        .collect();
    if !upcoming.is_empty() {
        section_label(ui, crate::tr!("jam-up-next"), None);
        settings_card(ui, |ui| {
            ui.add_space(6.0);
            for (title, entry, by, loves) in &upcoming {
                ui.horizontal(|ui| {
                    ui.label(RichText::new(title).font(theme::semibold(13.5)).color(theme::text()));
                    if !by.is_empty() {
                        dim(ui, &crate::tr!("player-added-by", name = by.as_str()));
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if let Some(entry) = entry
                            && pill(ui, &format!("♥ {loves}"), Some(icon::HEART), *loves > 0).clicked()
                        {
                            request(app, Cmd::Love { entry: entry.clone() });
                        }
                    });
                });
                ui.add_space(4.0);
            }
            ui.add_space(4.0);
        });
    }

}

const ROLE_QUEEN_COLOR: egui::Color32 = egui::Color32::from_rgb(255, 92, 138);
const ROLE_DJ_COLOR: egui::Color32 = egui::Color32::from_rgb(96, 165, 250);
const ROLE_MOD_COLOR: egui::Color32 = egui::Color32::from_rgb(45, 212, 191);
const ROLE_VIP_COLOR: egui::Color32 = egui::Color32::from_rgb(250, 204, 21);
const ROLE_PARTNER_COLOR: egui::Color32 = egui::Color32::from_rgb(232, 121, 249);

/// The icon and color a role is shown with (the King's crown is separate).
fn role_badge(role: Option<&str>) -> Option<(char, egui::Color32)> {
    match role {
        Some(ROLE_QUEEN) => Some((icon::HEART, ROLE_QUEEN_COLOR)),
        Some(ROLE_DJ) => Some((icon::DISC_3, ROLE_DJ_COLOR)),
        Some(ROLE_MOD) => Some((icon::LIST_CHECKS, ROLE_MOD_COLOR)),
        Some(ROLE_VIP) => Some((icon::SPARKLES, ROLE_VIP_COLOR)),
        _ => None,
    }
}

fn role_label(role: Option<&str>) -> String {
    match role {
        Some(ROLE_QUEEN) => crate::tr!("jam-role-queen").to_owned(),
        Some(ROLE_DJ) => crate::tr!("jam-role-dj").to_owned(),
        Some(ROLE_MOD) => crate::tr!("jam-role-mod").to_owned(),
        Some(ROLE_VIP) => crate::tr!("jam-role-vip").to_owned(),
        _ => String::new(),
    }
}

fn vibe_label(vibe: &str) -> String {
    match vibe {
        "chill" => crate::tr!("jam-vibe-chill").to_owned(),
        "hype" => crate::tr!("jam-vibe-hype").to_owned(),
        "karaoke" => crate::tr!("jam-vibe-karaoke").to_owned(),
        "study" => crate::tr!("jam-vibe-study").to_owned(),
        "workout" => crate::tr!("jam-vibe-workout").to_owned(),
        _ => vibe.to_owned(),
    }
}

fn presence_color(state: &str) -> egui::Color32 {
    match state {
        "playing" => egui::Color32::from_rgb(74, 222, 128),
        "buffering" => egui::Color32::from_rgb(250, 204, 21),
        _ => egui::Color32::from_gray(160),
    }
}

fn presence_label(state: &str) -> String {
    match state {
        "playing" => crate::tr!("jam-presence-playing").to_owned(),
        "buffering" => crate::tr!("jam-presence-buffering").to_owned(),
        _ => crate::tr!("jam-presence-paused").to_owned(),
    }
}

/// The accent a vibe tints the party name with (unset: normal text color).
fn vibe_color(vibe: &str) -> egui::Color32 {
    match vibe {
        "chill" => egui::Color32::from_rgb(110, 231, 183),
        "hype" => egui::Color32::from_rgb(251, 146, 60),
        "karaoke" => egui::Color32::from_rgb(192, 132, 252),
        "study" => egui::Color32::from_rgb(125, 211, 252),
        "workout" => egui::Color32::from_rgb(163, 230, 53),
        _ => theme::text(),
    }
}

/// `text` shortened with an ellipsis to fit `max_w` under `measure`
/// (a name next to the role chips, say, at a narrow window width).
fn ellipsize(text: &str, max_w: f32, measure: &dyn Fn(&str) -> f32) -> String {
    if measure(text) <= max_w {
        return text.to_owned();
    }
    let mut s = text.to_owned();
    while s.chars().count() > 1 && measure(&format!("{s}\u{2026}")) > max_w {
        s.pop();
    }
    format!("{s}\u{2026}")
}

/// Host: chat slowmode in seconds (0 = off), enforced by the relay.
fn slowmode_row(app: &mut App, ui: &mut Ui) {
    // Full-width, like the other party rows: at narrow widths a wide
    // right-hand column crowds the label out.
    ui.label(RichText::new(crate::tr!("jam-slowmode")).font(theme::semibold(14.0)).color(theme::text()));
    dim(ui, crate::tr!("jam-slowmode-desc"));
    ui.add_space(4.0);
    ui.horizontal_wrapped(|ui| {
        for slow in [30_u32, 10, 5, 0] {
            let label = if slow == 0 { crate::tr!("jam-slowmode-off").to_owned() } else { slow.to_string() };
            if super::widgets::chip(ui, &label, app.jam.party.slowmode == slow).clicked() {
                app.jam.party.slowmode = slow;
                app.jam.send_party();
            }
        }
    });
}

/// The room chat: the lines, newest at the bottom, and the line being typed.
fn chat_section(app: &mut App, ui: &mut Ui) {
    // Showing the chat clears its count in the sidebar.
    app.jam.chat_unread = 0;
    app.jam.reactions.retain(|r| r.at.elapsed() < Duration::from_secs(3));
    section_label(ui, crate::tr!("jam-chat"), None);
    settings_card(ui, |ui| {
        ui.add_space(6.0);
        if let Some(p) = app.jam.pinned.clone() {
            ui.horizontal_wrapped(|ui| {
                let (rect, _) = ui.allocate_exact_size(vec2(15.0, 15.0), Sense::hover());
                icon_at(ui, rect.center(), icon::PIN, 13.0, theme::text_dim());
                ui.label(RichText::new(crate::tr!("jam-pinned")).font(theme::semibold(12.5)).color(theme::text_dim()));
                ui.label(RichText::new(format!("{}: {}", p.name, p.text)).font(theme::regular(12.5)).color(theme::text_dim()));
                if app.jam.is_host_or_mod()
                    && pill(ui, crate::tr!("jam-unpin"), None, false).clicked()
                    && let Some(conn) = &app.jam.conn
                {
                    conn.pin(None);
                }
            });
            ui.add_space(6.0);
        }
        egui::ScrollArea::vertical().id_salt("jam-chat").max_height(240.0).min_scrolled_height(240.0).auto_shrink([false, true]).stick_to_bottom(true).show(ui, |ui| {
            if app.jam.chat.is_empty() {
                dim(ui, crate::tr!("jam-chat-empty"));
            }
            let you_name = app.jam.members.iter().find(|x| x.id == app.jam.you).map(|x| x.name.clone()).unwrap_or_default();
            for m in &app.jam.chat {
                let mine = m.from == app.jam.you;
                ui.horizontal_wrapped(|ui| {
                    let badge = if m.from == app.jam.host { Some((icon::CROWN, app.accent)) } else { role_badge(app.jam.role_of(&m.from)) };
                    if let Some((glyph, color)) = badge {
                        let (rect, _) = ui.allocate_exact_size(vec2(15.0, 15.0), Sense::hover());
                        icon_at(ui, rect.center(), glyph, 13.0, color);
                    }
                    let name_color = badge.map(|b| b.1).unwrap_or(if mine { app.accent } else { theme::text() });
                    ui.label(RichText::new(&m.name).font(theme::semibold(13.5)).color(name_color));
                    if app.jam.flair_of(&m.from) == Some(crate::jam::FLAIR_PARTNER) {
                        let (rect, _) = ui.allocate_exact_size(vec2(14.0, 14.0), Sense::hover());
                        icon_at(ui, rect.center(), icon::HEART, 12.0, ROLE_PARTNER_COLOR);
                    }
                    let mentioned = !mine && !you_name.is_empty() && m.text.contains(&format!("@{you_name}"));
                    ui.label(RichText::new(&m.text).font(theme::regular(13.5)).color(if mentioned { app.accent } else { theme::text() }));
                    if app.jam.is_host_or_mod()
                        && super::widgets::icon_button(ui, icon::PIN, 12.0, crate::tr!("jam-pin"), false).clicked()
                        && let Some(conn) = &app.jam.conn
                    {
                        conn.pin(Some(&m.id));
                    }
                });
                ui.add_space(4.0);
            }
        });
        ui.add_space(8.0);
        if !app.jam.reactions.is_empty() {
            // Bursts drift up and fade over their 3 seconds.
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 30.0), Sense::hover());
            let mut x = rect.left();
            for r in &app.jam.reactions {
                let age = (r.at.elapsed().as_secs_f32() / 3.0).min(1.0);
                let text = format!("{} {}", r.emoji, r.name);
                let color = ROLE_PARTNER_COLOR.gamma_multiply(1.0 - age * 0.7);
                let w = ui.painter().layout_no_wrap(text.clone(), theme::regular(12.5), color).size().x + 16.0;
                if x + w > rect.right() {
                    break;
                }
                let pill = egui::Rect::from_min_size(pos2(x, rect.center().y - 11.0 - age * 8.0), vec2(w, 22.0));
                ui.painter().rect_filled(pill, egui::CornerRadius::same(11), theme::glass(0.18));
                ui.painter().text(pill.center(), Align2::CENTER_CENTER, text, theme::regular(12.5), color);
                x += w + 6.0;
            }
            ui.ctx().request_repaint_after(Duration::from_millis(120));
            ui.add_space(2.0);
        }
        ui.horizontal(|ui| {
            for (emoji, label) in [
                ("❤️", crate::tr!("jam-react-love")),
                ("🔥", crate::tr!("jam-react-fire")),
                ("👏", crate::tr!("jam-react-clap")),
                ("🎉", crate::tr!("jam-react-party")),
                ("😂", crate::tr!("jam-react-laugh")),
            ] {
                if ui.button(emoji).on_hover_text(label).clicked()
                    && let Some(conn) = &app.jam.conn
                {
                    conn.react(emoji);
                }
            }
            if app.jam.is_host_or_mod() {
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if pill(ui, crate::tr!("jam-clear-chat"), None, false).clicked()
                        && let Some(conn) = &app.jam.conn
                    {
                        conn.clear_chat();
                    }
                });
            }
        });
        ui.add_space(8.0);
        divider(ui);
        ui.add_space(10.0);
        let mut send_now = false;
        let mut chat_edit = None;
        // Button on the right edge, the field filling the rest, both one height (as Join above).
        ui.allocate_ui_with_layout(vec2(ui.available_width(), 42.0), egui::Layout::right_to_left(egui::Align::Center), |ui| {
            send_now |= pill(ui, crate::tr!("jam-chat-send"), None, true).clicked();
            ui.add_space(10.0);
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 42.0), Sense::hover());
            ui.painter().rect_filled(rect, theme::corner(10.0), theme::glass(0.08));
            let inner = rect.shrink2(vec2(12.0, 4.0));
            let edit = ui.put(
                inner,
                egui::TextEdit::singleline(&mut app.jam.chat_draft)
                    .hint_text(RichText::new(crate::tr!("jam-chat-hint")).color(theme::text_faint()))
                    .font(theme::regular(14.0))
                    .char_limit(crate::jam::MAX_CHAT_CHARS)
                    .frame(egui::Frame::NONE)
                    .align(egui::Align2::LEFT_CENTER)
                    .desired_width(inner.width()),
            );
            send_now |= edit.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
            chat_edit = Some(edit);
        });
        if send_now {
            app.jam.send_draft();
            // Enter leaves the field; keep typing the next line in it.
            if let Some(edit) = chat_edit {
                edit.request_focus();
            }
        }
        ui.add_space(12.0);
    });
}

#[cfg(test)]
mod order_tests {
    use super::{Entry, GuestCap, QueueEntry, RoomState, Tick, Track, by_listener, host_state, owned_count, room_entries};

    #[test]
    fn moving_and_playing_a_duplicate_only_changes_its_own_listener_count() {
        let mut queue = super::super::queue::Queue::new(super::super::queue::Repeat::Off);
        let song = Track { id: "same-song".into(), ..Default::default() };
        queue.enqueue(song.clone());
        for (owner, name) in [("a", "Alice"), ("b", "Bob")] {
            queue.enqueue(Entry::new(song.clone(), Some(QueueEntry::new(owner.into(), Some(name.into())))));
        }
        queue.enqueue(song);
        assert!(queue.move_track(2, 1));
        assert_eq!(owned_count(&queue.entries[1..], "a"), 1);
        assert_eq!(owned_count(&queue.entries[1..], "b"), 1);
        assert!(queue.advance());
        assert_eq!(queue.current_entry().and_then(|e| e.jam.as_ref()).unwrap().by.as_deref(), Some("Bob"));
        assert_eq!(queue.entries[2].jam.as_ref().unwrap().by.as_deref(), Some("Alice"));
        assert_eq!(owned_count(&queue.entries[2..], "a"), 1);
        assert_eq!(owned_count(&queue.entries[2..], "b"), 0);
        assert!(queue.entries[3].jam.is_none());
    }

    #[test]
    fn room_state_keeps_each_occurrence_and_reads_legacy_hosts() {
        let song = Track { id: "dQw4w9WgXcQ".into(), ..Default::default() };
        let a = QueueEntry::new("a".into(), Some("Alice".into()));
        let b = QueueEntry::new("b".into(), Some("Bob".into()));
        let entries = [
            Entry::new(song.clone(), Some(a.clone())),
            Entry::from(song.clone()),
            Entry::new(song.clone(), Some(b.clone())),
        ];
        let tick = Tick { vid: song.id.clone(), pos: 0, playing: true };
        let state = host_state(&entries, 0, &tick, GuestCap::default());
        assert_eq!(state.queue, vec![song; 3]);
        let wire = serde_json::to_vec(&state).unwrap();
        let queue = room_entries(serde_json::from_slice(&wire).unwrap());
        assert_eq!(queue[0].jam.as_deref(), Some(&a));
        assert!(queue[1].jam.is_none());
        assert_eq!(queue[2].jam.as_deref(), Some(&b));
        assert_ne!(a.id, b.id);

        let legacy = RoomState { entries: vec![], ..state };
        let wire = serde_json::to_vec(&legacy).unwrap();
        let queue = room_entries(serde_json::from_slice(&wire).unwrap());
        assert!(queue.iter().all(|e| e.jam.as_ref().is_some_and(|j| j.owner == "b" && j.by.as_deref() == Some("Bob"))));
    }

    /// The owners in By listener's order.
    fn turns<'a>(owners: &[Option<&'a str>], listeners: &[&str], after: Option<&str>) -> Vec<Option<&'a str>> {
        by_listener(owners, listeners, after).into_iter().map(|i| owners[i]).collect()
    }

    #[test]
    fn listeners_take_turns_and_those_out_of_songs_are_skipped() {
        let (a, b, c) = (Some("a"), Some("b"), Some("c"));
        assert_eq!(turns(&[a, a, a, b, c, c], &["a", "b", "c"], None), [a, b, c, a, c, a]);
        // Each one's songs stay in their order.
        assert_eq!(by_listener(&[a, a, b, a], &["a", "b"], None), [0, 2, 1, 3]);
    }

    #[test]
    fn turns_start_after_whoever_added_the_song_playing() {
        let (a, b, c) = (Some("a"), Some("b"), Some("c"));
        assert_eq!(turns(&[a, b, c], &["a", "b", "c"], Some("a")), [b, c, a]);
        // Also when they have nothing waiting.
        assert_eq!(turns(&[a, c], &["a", "b", "c"], Some("b")), [c, a]);
        // Someone who left, with nothing waiting: from the one after them.
        assert_eq!(turns(&[b, a], &["a", "b"], Some("x")), [a, b]);
        let y = Some("y");
        assert_eq!(turns(&[y, a, b], &["a", "b"], Some("x")), [y, a, b]);
    }

    #[test]
    fn songs_no_one_added_go_after_in_their_order() {
        let (a, b) = (Some("a"), Some("b"));
        assert_eq!(by_listener(&[None, a, None, a, b, None], &["a", "b"], None), [1, 4, 3, 0, 2, 5]);
        assert_eq!(by_listener(&[None, None], &["a"], None), [0, 1]);
        assert!(by_listener(&[], &["a"], None).is_empty());
    }

    #[test]
    fn someone_who_left_keeps_a_turn_after_those_here() {
        let (a, b, gone) = (Some("a"), Some("b"), Some("gone"));
        assert_eq!(turns(&[gone, gone, a, b], &["a", "b"], None), [a, b, gone, gone]);
        // Those who left go by ID, however their songs are placed now.
        let (x, y) = (Some("x"), Some("y"));
        assert_eq!(turns(&[y, x, a], &["a", "b"], None), [a, x, y]);
        assert_eq!(turns(&[x, y, a], &["a", "b"], None), [a, x, y]);
        assert_eq!(turns(&[y, a, x], &["a", "b"], Some("x")), [y, a, x]);
    }
}

#[cfg(test)]
mod cap_tests {
    use super::{Entry, GuestCap, QueueEntry, RoomState, Tick, Track, cap_reached, host_state};

    fn read(extra: &str) -> RoomState {
        serde_json::from_str(&format!(r#"{{"queue":[],"index":0,"vid":"","pos":0,"playing":false{extra}}}"#)).unwrap()
    }

    #[test]
    fn the_cap_reads_as_five_from_older_hosts_and_null_as_unlimited() {
        assert_eq!(read("").guest_waiting, GuestCap::songs(5));
        assert_eq!(read(r#","guest_waiting":null"#).guest_waiting, GuestCap::UNLIMITED);
        assert_eq!(read(r#","guest_waiting":20"#).guest_waiting, GuestCap::songs(20));
    }

    #[test]
    fn the_hosts_cap_reaches_guests_including_unlimited() {
        let tick = Tick { vid: "dQw4w9WgXcQ".into(), pos: 0, playing: true };
        for cap in [GuestCap::songs(5), GuestCap::songs(20), GuestCap::UNLIMITED] {
            let wire = serde_json::to_string(&host_state(&[], 0, &tick, cap)).unwrap();
            assert_eq!(serde_json::from_str::<RoomState>(&wire).unwrap().guest_waiting, cap, "{wire}");
        }
    }

    /// Upcoming songs: `n` that `guest` added, one someone else added, one nobody added.
    fn queued(n: usize) -> Vec<Entry> {
        let song = Track { id: "dQw4w9WgXcQ".into(), ..Default::default() };
        let added = |owner: &str| Entry::new(song.clone(), Some(QueueEntry::new(owner.into(), None)));
        std::iter::repeat_with(|| added("guest")).take(n).chain([added("other"), Entry::from(song.clone())]).collect()
    }

    #[test]
    fn a_guest_adds_until_their_waiting_songs_reach_the_hosts_cap() {
        let five = GuestCap::songs(5);
        let ten = GuestCap::songs(10);
        assert_eq!(cap_reached(&queued(4), "guest", five), None);
        assert_eq!(cap_reached(&queued(5), "guest", five), Some(5));
        assert_eq!(cap_reached(&queued(5), "guest", ten), None);
        assert_eq!(cap_reached(&queued(9), "guest", ten), None);
        assert_eq!(cap_reached(&queued(10), "guest", ten), Some(10));
        // Only their own songs count.
        assert_eq!(cap_reached(&queued(5), "other", five), None);
    }

    #[test]
    fn unlimited_never_refuses_and_a_lower_cap_waits_for_songs_to_play() {
        assert_eq!(cap_reached(&queued(100), "guest", GuestCap::UNLIMITED), None);
        // The cap went from 20 to 5 with 12 waiting: no more until they're under 5.
        assert_eq!(cap_reached(&queued(12), "guest", GuestCap::songs(5)), Some(5));
    }
}

#[cfg(test)]
mod jump_tests {
    #[test]
    fn a_jump_lands_in_the_queue_or_nowhere() {
        assert_eq!(super::jump_target(3, 2, 10), Some(5));
        assert_eq!(super::jump_target(3, 7, 10), None);
        assert_eq!(super::jump_target(3, usize::MAX, 10), None);
    }
}

#[cfg(test)]
mod leave_tests {
    use super::*;
    use serde_json::{Value, json};

    fn connected(created: bool, welcomed: bool, host: &str) -> (Session, impl FnMut() -> Vec<Value>) {
        let (conn, commands) = Jam::test_connection();
        (Session { conn: Some(conn), created, welcomed, you: "me".into(), host: host.into(), ..Default::default() }, commands)
    }

    #[test]
    fn a_host_ends_the_room_before_leaving_including_after_promotion() {
        for created in [false, true] {
            let (mut session, mut commands) = connected(created, true, "me");
            session.leave();
            let commands = commands();
            assert!(!session.active());
            assert_eq!(commands.first(), Some(&json!({ "t": "end" })));
            assert!(commands.len() > 1);
            assert!(commands[1..].iter().all(|m| m == &json!({ "t": "bye" })));
        }
    }

    #[test]
    fn a_guest_only_leaves_even_if_they_originally_created_the_room() {
        for created in [false, true] {
            let (mut session, mut commands) = connected(created, true, "other");
            session.leave();
            let commands = commands();
            assert!(!session.active());
            assert!(!commands.is_empty());
            assert!(commands.iter().all(|m| m == &json!({ "t": "bye" })));
        }
    }

    #[test]
    fn leaving_before_welcome_uses_the_created_role() {
        for created in [false, true] {
            let (mut session, mut commands) = connected(created, false, "");
            session.leave();
            let commands = commands();
            assert_eq!(commands.iter().any(|m| m["t"] == "end"), created);
            assert_eq!(commands.last(), Some(&json!({ "t": "bye" })));
        }
    }

    #[test]
    fn leaving_an_inactive_session_does_not_send_more_commands() {
        let (mut session, mut commands) = connected(true, true, "me");
        session.leave();
        assert!(!commands().is_empty());
        session.leave();
        assert!(commands().is_empty());
        Session::default().leave();
    }

    #[test]
    fn chat_is_deduped_capped_and_only_sent_when_welcomed() {
        use crate::jam::{CHAT_KEPT, ChatMessage};
        let line = |id: &str, text: &str| ChatMessage { id: id.into(), from: "a".into(), name: "Sam".into(), text: text.into(), ts: 0 };
        let mut session = Session::default();
        session.push_chat(line("1", "hi"));
        session.push_chat(line("1", "hi again"));
        assert_eq!(session.chat.len(), 1);
        assert_eq!(session.chat[0].text, "hi");
        // Out of order across a rejoin lands in the relay's time order.
        let stamped = |id: &str, ts: i64| ChatMessage { ts, ..line(id, id) };
        let mut session = Session::default();
        session.push_chat(stamped("late", 30));
        session.push_chat(stamped("early", 10));
        session.push_chat(stamped("mid", 20));
        assert_eq!(session.chat.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), ["early", "mid", "late"]);
        let mut session = Session::default();
        for i in 0..CHAT_KEPT {
            session.push_chat(line(&format!("id{i}"), "x"));
        }
        assert_eq!(session.chat.len(), CHAT_KEPT);
        assert_eq!(session.chat[0].id, "id0");
        // Nothing before the welcome; the draft stays typed.
        let (conn, mut commands) = Jam::test_connection();
        let mut session = Session { conn: Some(conn), chat_draft: "hello".into(), ..Default::default() };
        session.send_draft();
        assert_eq!(session.chat_draft, "hello");
        assert!(commands().is_empty());
        session.welcomed = true;
        session.send_draft();
        assert_eq!(session.chat_draft, "");
        let sent = commands();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["t"], "chat");
        assert_eq!(sent[0]["text"], "hello");
    }

    #[test]
    fn dropping_a_connection_does_not_end_the_room() {
        let (session, mut commands) = connected(true, true, "me");
        drop(session);
        assert_eq!(commands(), vec![json!({ "t": "bye" })]);
    }
}

#[cfg(test)]
mod responsive_tests {
    use super::ellipsize;

    #[test]
    fn names_fit_or_end_with_an_ellipsis() {
        // Ten pixels a character, say.
        let measure = |s: &str| s.chars().count() as f32 * 10.0;
        assert_eq!(ellipsize("Sam", 100.0, &measure), "Sam");
        assert_eq!(ellipsize("AlexandriaLongname", 100.0, &measure), "Alexandri\u{2026}");
        assert_eq!(ellipsize("AlexandriaLongname", 100.0, &measure).chars().count(), 10);
        assert!(ellipsize("AlexandriaLongname", 100.0, &measure).ends_with('\u{2026}'));
        // Even a sliver of room leaves a stub, never a panic.
        assert_eq!(ellipsize("Sam", 5.0, &measure), "S\u{2026}");
    }

    #[test]
    fn slices_extend_the_window_only_when_they_agree() {
        use super::{Entry, QueueEntry, Track, assemble_entries};
        use std::collections::HashMap;
        let song = |id: &str| Track { id: id.into(), ..Default::default() };
        let window: Vec<Entry> = ["b", "c"].iter().map(|id| Entry::from(song(id))).collect();
        let slices: HashMap<usize, Track> = [(0, song("a")), (1, song("b")), (2, song("c")), (3, song("d"))].into_iter().collect();
        let slice_entries: HashMap<usize, Option<QueueEntry>> = slices
            .keys()
            .map(|&i| (i, Some(QueueEntry::new("owner".into(), Some("Sam".into())))))
            .collect();
        let out = assemble_entries(&window, 1, &slices, &slice_entries).expect("slices extend");
        assert_eq!(out.iter().map(|e| e.track.id.as_str()).collect::<Vec<_>>(), ["a", "b", "c", "d"]);
        // Window entries win where they overlap (their jam metadata is live).
        assert!(out[1].jam.is_none());
        assert!(out[0].jam.is_some() && out[3].jam.is_some());
        // A disagreeing slice is stale: no assembly.
        let mut stale = slices.clone();
        stale.insert(1, song("x"));
        assert!(assemble_entries(&window, 1, &stale, &slice_entries).is_none());
        // No extension past the window: nothing to gain.
        let within: HashMap<usize, Track> = [(1, song("b")), (2, song("c"))].into_iter().collect();
        assert!(assemble_entries(&window, 1, &within, &slice_entries).is_none());
    }

    #[test]
    fn vibe_colors_fall_back_to_text() {
        for vibe in ["chill", "hype", "karaoke", "study", "workout"] {
            assert_ne!(super::vibe_color(vibe), super::theme::text(), "{vibe}");
        }
        assert_eq!(super::vibe_color(""), super::theme::text());
        assert_eq!(super::vibe_color("bogus"), super::theme::text());
    }
}
