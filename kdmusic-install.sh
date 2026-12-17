#!/bin/sh
# Install KD Music for this user, the easy way (like ytm-rs's installer):
# the app and its Jam relay in ~/.local/lib/kdmusic, a `kdmusic` command in
# ~/.local/bin, the blue KD Music icon, and a "KD Music" entry in your app
# menu that opens as its own app, separate from any ytm-rs install.
# KD Music shares the ytm-rs profile (sign-ins, settings) — it does not
# touch it. Missing system libraries get installed with the package
# manager (that step asks for your password).
#
# Run it from inside the extracted KD Music pack:
#   ./install.sh
# `install.sh --uninstall` removes it again.
set -e

data=${XDG_DATA_HOME:-$HOME/.local/share}
lib=$HOME/.local/lib/kdmusic
bin=$HOME/.local/bin
desktop=$data/applications/kdmusic.desktop
icon512=$data/icons/hicolor/512x512/apps/kdmusic.png
icon256=$data/icons/hicolor/256x256/apps/kdmusic.png

refresh() {
    update-desktop-database -q "$data/applications" 2>/dev/null || true
    # A user icon theme needs an index.theme or gtk-update-icon-cache refuses
    # ("No theme index file"), leaving launchers with no icon. Borrow the
    # system's hicolor index when there is none; write a minimal one if the
    # system has none either.
    if [ ! -e "$data/icons/hicolor/index.theme" ]; then
        if [ -e /usr/share/icons/hicolor/index.theme ]; then
            ln -s /usr/share/icons/hicolor/index.theme "$data/icons/hicolor/index.theme" 2>/dev/null || true
        else
            cat > "$data/icons/hicolor/index.theme" <<'EOF'
[Icon Theme]
Name=hicolor
Comment=Hicolor Icon Theme
Directories=256x256/apps,512x512/apps
Inherits=hicolor

[256x256/apps]
Size=256
Type=Fixed

[512x512/apps]
Size=512
Type=Fixed
EOF
        fi
    fi
    gtk-update-icon-cache -f -q "$data/icons/hicolor" 2>/dev/null \
        || gtk-update-icon-cache -q -t "$data/icons/hicolor" 2>/dev/null || true
}

if [ "$1" = "--uninstall" ]; then
    rm -rf "$lib"
    rm -f "$desktop" "$icon512" "$icon256"
    [ -L "$bin/kdmusic" ] && rm -f "$bin/kdmusic"
    [ -L "$bin/kdmusic-jam" ] && rm -f "$bin/kdmusic-jam"
    refresh
    # Only the index.theme symlink refresh() may have created for us; after
    # refresh(), so it does not remake it.
    [ -L "$data/icons/hicolor/index.theme" ] && rm -f "$data/icons/hicolor/index.theme"
    echo "KD Music is uninstalled. Your profile (sign-ins and settings) is untouched."
    exit 0
fi

# The pack this script lives in: app, relay, launcher and icons beside it.
here=$(cd "$(dirname "$0")" 2>/dev/null && pwd || true)
if [ ! -f "$here/kdmusic" ] || [ ! -f "$here/kdmusic-jam" ]; then
    echo "Run ./install.sh from inside the extracted KD Music pack"
    echo "(kdmusic, kdmusic-jam and start.sh beside it)."
    exit 1
fi

mkdir -p "$lib" "$bin" "$data/applications" "$(dirname "$icon512")" "$(dirname "$icon256")"
# Put new binaries next to the old ones and rename them over, so a copy
# that's running keeps going.
for f in kdmusic kdmusic-jam; do
    cp "$here/$f" "$lib/$f.new"
    chmod 755 "$lib/$f.new"
    mv -f "$lib/$f.new" "$lib/$f"
done
echo "Installed by install.sh. This file lets KD Music update itself." > "$lib/install.txt"
cp "$here/start.sh" "$lib/start.sh"
chmod 755 "$lib/start.sh"
cp "$here/install.sh" "$lib/install.sh"
chmod 755 "$lib/install.sh"
ln -sf "$lib/start.sh" "$bin/kdmusic"
ln -sf "$lib/kdmusic-jam" "$bin/kdmusic-jam"
cp "$here/kdmusic.png" "$icon512"
cp "$here/kdmusic-256.png" "$icon256" 2>/dev/null || cp "$here/kdmusic.png" "$icon256"

cat > "$desktop" <<EOF
[Desktop Entry]
Type=Application
Name=KD Music
GenericName=Music Player
Comment=Native YouTube Music client with Listen together rooms and chat
Exec=$lib/start.sh
Icon=kdmusic
Terminal=false
Categories=AudioVideo;Audio;Player;
Keywords=youtube;music;player;kdmusic;
StartupWMClass=kdmusic
MimeType=x-scheme-handler/ytm-rs;x-scheme-handler/kdmusic;
EOF
refresh

# Libraries the app needs (same list ytm-rs's installer checks).
missing=$(ldd "$lib/kdmusic" 2>/dev/null | awk '/not found/ { print $1 }' | tr '\n' ' ')
command -v update-desktop-database >/dev/null || missing="${missing}desktop-file-utils "
ldconfig=$(command -v ldconfig || echo /sbin/ldconfig)
appindicator=$("$ldconfig" -p 2>/dev/null | grep -c 'libayatana-appindicator3\|libappindicator3' || true)
if [ "$appindicator" = 0 ]; then
    missing="${missing}libayatana-appindicator3.so.1 (the tray icon) "
fi
if ! "$ldconfig" -p 2>/dev/null | grep -q 'libxkbcommon-x11\.so\.0'; then
    missing="${missing}libxkbcommon-x11.so.0 (the window, on X11) "
fi
gst=$(ldd "$lib/kdmusic" 2>/dev/null | sed -n 's|^[[:space:]]*libgstreamer-1\.0\.so\.0 => \(/[^ ]*\).*|\1|p')
if [ -n "$gst" ] && [ ! -e "$(dirname "$gst")/gstreamer-1.0/libgstautodetect.so" ]; then
    nogst=1
    missing="${missing}GStreamer's good plugins (sign-in) "
fi
if [ -n "$missing" ]; then
    sudo=""
    [ "$(id -u)" = 0 ] || sudo=sudo
    echo "KD Music needs these, which aren't installed: $missing"
    installed=1
    if [ -e /run/ostree-booted ] && command -v rpm-ostree >/dev/null; then
        layer=""
        [ "$appindicator" != 0 ] || layer="$layer libayatana-appindicator-gtk3"
        [ -z "$nogst" ] || layer="$layer gstreamer1-plugins-good.$(uname -m)"
        echo "On this system they're added with rpm-ostree, then a restart:"
        echo "  rpm-ostree install$layer"
        echo "(The others come from webkit2gtk4.1, gtk3, alsa-lib and desktop-file-utils.)"
    elif command -v apt-get >/dev/null; then
        t64() { for p in "$@"; do if LC_ALL=C apt-cache policy "${p}t64" 2>/dev/null | grep -q 'Candidate: [^(]'; then echo "${p}t64"; else echo "$p"; fi; done; }
        $sudo apt-get install -y $(t64 libwebkit2gtk-4.1-0 libgtk-3-0 libayatana-appindicator3-1 libasound2 libxkbcommon-x11-0) gstreamer1.0-plugins-good desktop-file-utils || installed=0
    elif command -v dnf >/dev/null; then
        $sudo dnf install -y webkit2gtk4.1 gtk3 libayatana-appindicator-gtk3 alsa-lib libxkbcommon-x11 "gstreamer1-plugins-good.$(uname -m)" desktop-file-utils || installed=0
    elif command -v pacman >/dev/null; then
        $sudo pacman -S --needed --noconfirm webkit2gtk-4.1 gtk3 libayatana-appindicator alsa-lib libxkbcommon-x11 gst-plugins-good desktop-file-utils || installed=0
    elif command -v zypper >/dev/null; then
        $sudo zypper --non-interactive install libwebkit2gtk-4_1-0 libgtk-3-0 libayatana-appindicator3-1 alsa libxkbcommon-x11-0 gstreamer-plugins-good desktop-file-utils || installed=0
    else
        installed=0
    fi
    if [ "$installed" = 0 ]; then
        echo "Couldn't install them: install them with your package manager, then open KD Music."
    fi
    refresh
fi

echo "KD Music is installed. Open KD Music from your app menu, or run: kdmusic"
echo "To uninstall: $lib/install.sh --uninstall"
