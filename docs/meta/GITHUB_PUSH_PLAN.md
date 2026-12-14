# GitHub push plan — yt-music / KD Music

Status: **ready to push, not pushed yet.** This repo has local commits on
`main` (see `git log`); creating the GitHub repo and pushing is a
one-command step whenever you're ready. `gh` is already authenticated
(`sudu-mahaththaya`, scopes: repo + workflow).

## 1. Target repo (decide name, everything else is done)

| Choice | Name | When |
|---|---|---|
| **A (recommended)** | `sudu-mahaththaya/kdmusic` | Product is KD Music; APK id is `com.kdmusic.ytmusic` |
| B | `sudu-mahaththaya/yt-music` | Matches this folder name |

Public vs private: public is fine — the code is GPL-3.0 (same as upstream
ytm-rs) and contains no secrets (verified: no tokens/keys in tracked files;
the APK debug keystore stays in gitignored `android/dist/`).

## 2. What's in this repo (and what is deliberately out)

Tracked:

- `README.md`, `assets/` — workspace/fork overview (Jam chat + perf)
- `.gitignore`, this plan
- `kdmusic-workflows-backup/` — saved desktop-workflow YAMLs (CI reference)

**Not** tracked, by design (see `.gitignore`):

- `upstream/` — nested clone of `grapedjuice/ytm-rs`; its Jam changes go
  through a fork + PR to that repo, never through this one
- `upstream-pr/` — the contribution worktree for that PR

Moved out as standalone sibling repos (no longer in this folder):

- `../kdmusic/` — KD Music desktop; its own public repo
  (`github.com/sudu-mahaththaya/kdmusic`, `main` default + `develop`, v0.4.7 released)
- `../kdmusic-android/` — KD Music for Android; its own public repo
  (`github.com/sudu-mahaththaya/kdmusic-android`, v0.6.0 released; its
  `target|dist/` holds built APKs + debug keystore — attach APKs to GitHub
  Releases instead of committing binaries)

## 3. Local commits already prepared

```
docs: project README, assets, gitignore and GitHub push plan
android: fully-Rust Android client (NativeActivity, APK build script) — superseded: moved to the kdmusic-android repo
docs: list saved workflows in push plan inventory
android: move KD Music for Android to its own repo
```

Adjust freely before pushing — nothing is published yet.

## 4. Push (when ready — pick A)

```sh
cd /home/kdx/Project/yt-music
gh repo create kdmusic --public --source=. --remote=origin --push
# …or, if the repo already exists on GitHub:
# git remote add origin git@github.com:sudu-mahaththaya/kdmusic.git
# git push -u origin main
```

## 5. First release (APK)

```sh
git tag -a android-v0.1.0 -m "KD Music for Android 0.1.0 (fully-Rust APK)"
git push origin android-v0.1.0
gh release create android-v0.1.0 android/dist/ytmusic-android.apk \
    --title "KD Music for Android 0.1.0" \
    --notes "Fully-Rust Android client: home cards, search, playlists, AAC playback. Debug-signed (side-load)."
```

The Android APK now releases from the kdmusic-android repo instead
(`cd /home/kdx/Project/kdmusic-android && ./build-apk.sh`, tag there, attach APK).

## 6. After the first push (checklist)

- [ ] Repo About/description + topics (`rust`, `android`, `youtube-music`, `egui`)
- [ ] CI: add a workflow that builds the APK on tag (reference workflows in
      `kdmusic-workflows-backup/` are for the desktop app, not this APK)
- [x] `kdmusic` has its own repo and standalone home (`~/Project/kdmusic`, `sudu-mahaththaya/kdmusic`); Android likewise (`~/Project/kdmusic-android`)
- [ ] Pin upstream attribution visibly (README already links ytm-rs; keep GPL-3.0 `LICENSE` — copy from `upstream/LICENSE` if you want it at root)
- [ ] Jam PR to `grapedjuice/ytm-rs` stays a separate flow (fork + PR from
      `upstream-pr/`), unaffected by this repo

## 7. Rollback safety

Nothing leaves this machine until step 4. To undo the prep entirely:
`git reset --soft` / delete `.git` — no remote exists yet.
