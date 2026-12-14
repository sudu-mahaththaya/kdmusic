# KD Music design spec (for humans and coding agents)

Plain-text rules for the interface, so generated UI stays consistent.
Visual tokens live in `src/theme.rs`; this file says how to use them.

## Principles

1. **Legibility over glass.** Translucent cards (`settings_card`, `theme::glass`)
   are for framing. Text sits on them at the app's normal contrast; never put
   small text directly over the animated background or artwork.
2. **Responsive at every width.** The app must work from its minimum window
   (~760 px) to ultrawide. Test narrow: shrink the window, screenshot, look
   for overlaps. Rows that can't fit become **full-width blocks** (label,
   description, then a wrapping row of controls) — never squeezed side-by-side
   widgets that overlap.
3. **Assemble for the situation.** Show blocks only when they apply: approvals
   only with pending requests, the party card only to host/Mod, detach only to
   guests, Up Next only with queued songs. Empty sections are hidden, not
   apologized for.
4. **Motion is feedback.** Reactions rise and fade over ~3 s; hover states
   respond. Nothing animates for decoration, and nothing loops forever.
5. **Show your work, briefly.** State-changing actions get a one-line outcome
   (toast or the party activity line) in plain language. No logs, no spinners
   without a reason.
6. **Accessible by construction.** Real widgets (`pill`, `chip`, `toggle`,
   `icon_button`) over painter-drawn pseudo-buttons: they carry accessible
   names, hover text and keyboard focus for free. Painter-only chips must call
   `Response::widget_info` with a label that names the target ("Mute Sam",
   "Sam: Mod"), not just the verb. Icon-only buttons always get hover text.
   Meaning is never color alone — role badges pair icon + color + text label.
7. **Craft in the small text.** Empty states say the next step ("No messages
   yet. Say hello."). Errors say what happened and what to do. Microcopy is
   American English through `tr!` in `locales/en-US/`.

## Tokens

- Fonts: `theme::regular/semibold/bold(size)`; icons: Lucide glyphs from
  `theme::icon::*` via `icon_at` / `icon_button`. New glyphs must be added to
  the subset font first — reuse existing ones when in doubt.
- Color: `theme::text()`, `text_dim()`, `text_faint()`, `glass(alpha)`,
  `theme::RED` for errors, `app.accent` for the user's own presence.
- Role colors (People list, chat): King = accent + crown; Queen =
  egui pink heart; DJ = sky disc; Mod = teal list-checks;
  VIP = gold sparkles; Partner (self-set) = fuchsia heart. Keep the
  icon+color+label triple together everywhere a role appears.
- Vibe accents (party name): chill mint, hype orange, karaoke purple,
  study sky, workout lime. Unset vibe = normal text color.

## Components (reuse, don't reinvent)

`settings_card`, `setting_row` / `setting_row_wide`, `toggle`, `pill`,
`chip`, `icon_button`, `icon_at`, `dim`, `section_label` — all in
`src/ui/pages.rs` and `src/ui/widgets.rs`. Custom painter layouts are for
rows that mix text and chips (People list); measure text before drawing it
next to chips and ellipsize (`ellipsize` in `src/ui/jam.rs`) instead of
overdrawing.

## Jam/Party specifics

- Header answers at a glance: party name (vibe-colored), topic, vibe,
  host-migration banner, sync state, then the code. Chat first below it —
  it's what the room is for while a song plays.
- People rows are two lines: name (+presence dot) over a status summary
  (presence · Partner · Muted); role + moderation chips live right-aligned
  on their own lines so they never share space with the name.
- Everything a role governs is enforced by the relay and re-checked by the
  host app; the UI is never the only gate (see `server/README.md`).
- Approval parties assemble a "Join requests" card only while someone is
  waiting; a waiting guest sees one plain line ("Waiting for the host to
  let you in…"), not a spinner and an error. Queues assemble from the
  shared window plus fetched slices — a promoted host shows the same
  queue the room had, extended by whatever slices arrived in time.
