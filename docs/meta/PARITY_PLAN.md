# KD Music — Desktop ↔ Android feature parity plan

Status: **Phase 1 (vibe) + fast wins shipped in Android v0.6.1; Phase 2
share/A–B loop/related/charts done + pushed (post-0.6.1 main). Remaining:
podcasts, queue drag-reorder, playlist export, Settings — then the Phase 3
sign-in decision.**
Repos: desktop `~/Project/kdmusic` (github.com/sudu-mahaththaya/kdmusic),
Android `~/Project/kdmusic-android` (github.com/sudu-mahaththaya/kdmusic-android).

Goal: **every desktop KD Music feature that makes sense on a phone must exist
in the Android app, with the same UI/UX vibe** (dark plum-charcoal glass,
muted text, rounded cards, huge synced lyrics, cover-driven accents).

## Verified baseline (2026-12-14)

Desktop (`src/` in `kdmusic/` is byte-identical to `yt-music/upstream/src/`):

- `cargo test --locked` — **1190 passed, 0 failed, 49 ignored**
- `cargo clippy --locked --all-targets -- -D warnings` — **clean**
- `cargo build --release --locked` — **succeeds** (52 MB binary)
- `jam-server` tests 6/6, `server` (Worker) tests 6/6
- `kdcore` (Android Rust core) tests 11/11

Android on device (Galaxy A16, `R94Y30EZ4HD`, v0.6.0 + unreleased player fixes):

- ✅ Home renders (Jump back in, Moods & moments, Genres, Quick picks)
- ✅ Player plays (seekbar advancing, 0:14/3:44), crisp pause bars, mini-player
- ✅ Lyrics panel opens (plain/Untimed lyrics show uniform dim — highlight
  only applies to time-synced lines, see code `activeLyric` in `PlayerScreen`)
- ✅ Seekbar drag verified on device: dropped at ~58% → landed 3:35/6:07,
  filled track starts flush at the left edge (no overshoot)
- ✅ Play/pause tap verified (crisp full-size triangle ⇄ pause bars)
- ✅ Shuffle tap verified (icon turns pink/active); repeat tap verified
  (icon turns pink/active)
- ✅ Queue auto-advance verified across screen-off/lock (track advanced
  while the phone sat locked during the audit)
- ⚠️ Lyrics/chips row slides under the status bar when scrolled (no window-
  inset padding on the player `LazyColumn`) — fix in Phase 1
- ✅ Phase 1 on-device verification (later 2026-12-14, after USB re-auth):
  Home/Player/Jam render in plum tokens; timed-lyrics active line is
  white/bold (dim/faint for the rest); speed chip cycles with toast; sleep
  dialog opens; queue remove works (20→19). Artist-name tap on Player is
  **not implemented** (`Track.artists` = names only, no browse IDs — Phase 2).

## Parity matrix

Legend: ✅ full · 🟡 partial/adapted · ❌ missing · 🚫 desktop-only (N/A on phone)

| Feature | Desktop | Android | Notes / gap |
|---|---|---|---|
| Home shelves (quick picks, moods, genres) | ✅ | ✅ | Android tree-walk parser vs desktop shelf parser |
| Search + filters (songs/albums/playlists/artists) | ✅ | ✅ | Podcasts filter missing on Android |
| Album / playlist / artist pages | ✅ | ✅ | Header artist/cover backfill exists on Android |
| **Sign-in, library, liked songs** | ✅ (WebKitGTK + keyring `vault.rs`) | ❌ | Biggest gap — Android is anonymous-only; blocks library sync |
| Your uploads (list/play) | ✅ | ❌ | Needs sign-in |
| Playback (stream resolve, seek, queue) | ✅ Opus 251 preferred | 🟡 AAC 140/139 only via `MediaPlayer` | Opus needs ExoPlayer/Media3 migration (Phase 4) |
| Gapless / crossfade, EQ, tempo/pitch | ✅ (`audio.rs`, eq/tempo) | 🟡 speed only (0.75–2×) | No EQ, no pitch-preserved tempo control beyond speed, no crossfade |
| Shuffle / repeat (off/all/one), radio | ✅ | ✅ | `RDAMVM<videoId>` watch-next radio ported |
| Queue ops (play next, add, remove, jump) | ✅ (+ drag reorder) | 🟡 | No drag-reorder on Android |
| Lyrics (synced, karaoke mode, prefs) | ✅ (LRCLib-style synced, karaoke, fonts) | 🟡 | Timed lines highlight Sky/bold; plain lines uniform; no karaoke mode, no lyric prefs |
| Downloads / offline playlists | ✅ | ✅ downloads | No offline-playlists sync (needs sign-in) |
| Jam / Listen Together (host/join, 16 max) | ✅ | ✅ | Byte-compatible protocol, same relay |
| Room chat (500 chars, history 50, unread badge) | ✅ | ✅ | — |
| King 👑 / Queen 💗 roles | ✅ | ✅ | Synced badges |
| Background playback + media notification | ✅ (OS media controls) | ✅ foreground service + MediaSession | Android arguably better here |
| Mini-player | ✅ | ✅ | — |
| Themes / presets / glass / animated backgrounds | ✅ 9+ presets (`preset.rs`, `theme.rs`) | 🟡 single plum palette (`Theme.kt`, Phase 1 done) | Presets themselves are Phase 5 |
| Discord Rich Presence | ✅ | ❌ | No mobile equivalent API — likely 🚫 or share-intent substitute |
| Scrobbling (Last.fm, ListenBrainz) | ✅ | ❌ | Portable — Phase 5, needs API keys per user |
| Chromecast / AirPlay | ✅ | ❌ | Cast SDK possible; AirPlay 🚫 |
| Videos | ✅ (`video.rs`, openh264) | ❌ | Possible via ExoPlayer later; low priority |
| Deep links (single-instance, `music.youtube.com` links) | ✅ | ✅ watch/youtu.be (+ playlist/channel/browse intents) | Done early (fast-win bundle); playlist album (OLAK) resolution still TODO |
| Hotkeys, tray, dock icon, autostart, fullscreen window | ✅ | 🚫 | Desktop-only by nature |
| Self-updater | ✅ | ❌ (side-load APK) | GitHub-release APK is the updater story |
| Spotify transfer / playlist export | ✅ | ❌ | Export is easy; import needs OAuth — Phase 5 |
| Song recognition (SongRec fingerprint) | ✅ (`recognize/`) | ❌ | Possible with mic permission; optional |
| SponsorBlock, comments, ratings, A-B loop | ✅ | ❌ | A-B loop is cheap in PlayerEngine; others niche |
| i18n (22 locales) | ✅ | ❌ English only | Strings extraction — Phase 5 |
| HLS / M4A / node / yt-dlp fallbacks | ✅ | 🚫/🟡 | Android core resolves directly; fallback chain unnecessary |
| Podcasts | ✅ | ❌ | Needs parser + player support — Phase 2/3 |

## UI/UX vibe → Android design tokens (Phase 1)

Desktop defaults (`kdmusic/src/theme.rs:10-20`): bg `#0C0A0E`, surface
`#1C1820`, raised `#26222A`, text `#F2F0F5`, dim `#B2ACBA`, faint `#827C8C`,
default accent `#FF3048`, accent usually derived from the playing cover.
Android today (`Theme.kt`): navy `#0B1220/#121C33/#1E2B4D`, blue `#2563EB`,
sky `#38BDF8`, pink `#FF5C8A`.

Planned hybrid (keeps KD brand, adopts desktop feel):

- Surfaces/text → exact desktop tokens above (plum-charcoal glass)
- Primary stays KD Blue `#2563EB` (logo/play CTA identity), Pink `#FF5C8A`
  stays tertiary (Queen 💗), Sky stays for active/synced states
- Lyrics: timed lines = white bold larger (desktop hero style), untimed =
  dim/faint like desktop plain mode; auto-scroll already lands on active line
- Player: subtle cover-glow gradient behind artwork (top-lit CardLight →
  transparent) instead of flat navy
- Status-bar inset already handled at app root (`statusBarsPadding()` on the
  root `Column`); the half-cut chips in screenshots are normal scroll
  clipping of the tall first list item, not an inset bug
- Shapes already match the vibe (16–28dp rounding) — keep

## Phased implementation plan

### Phase 1 — Vibe + polish (small, no new deps) — ✅ done + device-verified 2026-12-14
1. ✅ `Theme.kt`: swapped `KdColors` to hybrid tokens above + new `Faint`.
2. ✅ Lyrics active-line styling: white bold 19sp; timed lines dim, untimed faint.
3. ✅ No inset change needed (app root already pads status bar). Device-verified:
   seekbar drag, play/pause, shuffle, repeat, auto-advance, lyrics opens.
4. ✅ Cover-glow gradient behind the player list (`Brush.verticalGradient`).
5. ✅ APK rebuilt (`BUILD SUCCESSFUL`), installed on Galaxy A16, verified:
   Home/Player/Jam screenshots in plum tokens, lyrics highlight live,
   speed/sleep/queue-remove taps pass.

**Perf + fast wins (done right after Phase 1, device-verified):** artwork
downsampling (≤640px) + 48MB byte-capped LRU; per-ABI APKs (13MB arm64);
artist IDs end-to-end (Player artist tap → artist page ✔); deep links
(watch via core `song_by_id` ✔, playlist/channel/browse intents routed).

### Phase 2 — Content parity (medium, core.rs additions)
1. ~~Related shelf + Charts~~ done ✔ (Detail related via radio; Home Charts
   via core `charts()`). ~~Artist browse IDs~~ done (fast-win bundle ✔).
2. Podcast search filter + episode rows (parser; playback reuses AAC path).
3. ~~Deep links~~ done ✔; share sheet on track rows done ✔; remaining:
   OLAK album-link resolution (`navigation/resolve_url`).
4. Queue drag-reorder (Compose reorderable list or up/down affordances).
5. ~~A-B loop~~ done ✔ (`PlayerEngine.loopA/loopB`, player chip).
6. Playlist export (JSON/text share) — no sign-in needed.

### Phase 3 — Account parity (large, unlocks the rest)
1. Sign-in flow: in-app WebView (or Custom Tab + cookie import) capturing
   `SAPISID`/session cookies → Rust core signed requests (mirror desktop
   `ytmapi.rs` session handling, minus WebKitGTK/keyring; store encrypted
   with Android Keystore).
2. Library, Liked songs, playlists (list/create/add), subscriptions,
   your uploads.
3. Settings screen (account, audio quality, theme) — Android has none today.

### Phase 4 — Audio parity (large, dependency change)
1. Migrate `PlayerEngine` from `MediaPlayer` to Media3/ExoPlayer:
   Opus 251 + AAC, gapless queue advance, crossfade option.
2. EQ (ExoPlayer audio effects / `Equalizer` session on MediaPlayer as a
   stopgap), pitch-preserved tempo, volume normalization to match desktop.
3. HLS stream support if/when core returns HLS URLs.

### Phase 5 — Extras (optional, pick by demand)
Scrobbling (Last.fm/ListenBrainz), theme presets (static token sets),
i18n extraction (22 desktop locales), Spotify import, Chromecast,
Android Auto (`MediaBrowserService`), home-screen widget, recognition.

Desktop-only forever: tray/hotkeys/dock/autostart, AirPlay, self-updater,
node/yt-dlp fallbacks, karaoke *window* chrome (karaoke lyrics mode itself
could still port in Phase 2).

## Open decisions (for planning)

1. Phase 1 palette: hybrid blue/pink (above) or exact desktop red accent?
2. Sign-in: WebView cookie capture vs manual cookie paste vs OAuth-style
   device flow (YouTube Music has none — cookies are the realistic path).
3. Media3 migration now (Phase 4) or `MediaPlayer` + audio-effects stopgap?
4. Release cadence: v0.6.1 = Phase 1 fixes only, or hold for Phase 2?

## GitHub publishing — deliberately deferred

No README/release/description changes until the plan above is approved.
When publishing resumes: detailed READMEs on both repos (this matrix as a
table), enriched release notes, desktop→Android feature checklist.
